// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster.Tools.Client;
using Akka.Configuration;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote;

/// <summary>
/// The CLI side of the remote tap (#27): the standalone bowire attaches to a
/// running cluster through ClusterClient and streams its taps, without being
/// hosted in it.
/// </summary>
/// <remarks>
/// <para>
/// The server URL is a contact point of the cluster:
/// <c>akka.tcp://Harbor@10.0.0.5:4053</c>. The host must run
/// <see cref="BowireRemoteTap.EnableBowireRemoteTap(ActorSystem)"/>; without it discovery
/// says so instead of showing an empty tab.
/// </para>
/// <para>
/// An Akka.Management endpoint works as well (<c>http://10.0.0.5:8558</c>,
/// #131): the CLI reads the receptionist from it and connects there, and
/// adds <c>Cluster/SeedNodes</c> from the bootstrap. Without the relay in the
/// host that method is all discovery offers.
/// </para>
/// <para>
/// The CLI runs a small actor system of its own for remoting. The relay
/// sends back to it, so its address must be reachable from the cluster:
/// <c>?clientHost=</c> in the URL sets the host name it binds and
/// advertises (default <c>localhost</c>, which only reaches a cluster on
/// the same machine).
/// </para>
/// </remarks>
public sealed class BowireAkkaRemoteProtocol : IBowireProtocol, IBowireManualEntry
{
    /// <inheritdoc />
    public BowireManualEntryForm DescribeManualEntry() => AkkaManualEntry.Remote;

    private static readonly ConcurrentDictionary<string, Lazy<Connection>> Connections = new(StringComparer.Ordinal);
    private static readonly TimeSpan PingTimeout = TimeSpan.FromSeconds(5);

    /// <inheritdoc />
    public string Name => "Akka.NET (remote)";

    /// <inheritdoc />
    public string Id => "akka-remote";

    /// <inheritdoc />
    public string IconSvg => new BowireAkkaProtocol().IconSvg;

    /// <inheritdoc />
    public void Initialize(IServiceProvider? serviceProvider)
    {
        // Nothing to pick up: the cluster is reached by URL, not from DI.
    }

    /// <inheritdoc />
    public async Task<List<BowireServiceInfo>> DiscoverAsync(
        string serverUrl, bool showInternalServices, CancellationToken ct = default)
    {
        if (AkkaManagementSource.TryParse(serverUrl) is { } management)
            return await DiscoverThroughManagementAsync(management, ct).ConfigureAwait(false);
        if (Contact.TryParse(serverUrl) is not { } contact) return [];
        return await DiscoverRelayAsync(contact, ct).ConfigureAwait(false);
    }

    // #131 — the relay found through Akka.Management, plus the bootstrap's
    // seed nodes; a host without the relay still offers those. Every http
    // URL the workbench opens reaches this plugin too: one that is not an
    // Akka.Management endpoint is not ours, and gets an empty list like a
    // URL of another scheme.
    private async Task<List<BowireServiceInfo>> DiscoverThroughManagementAsync(
        AkkaManagementSource management, CancellationToken ct)
    {
        List<BowireServiceInfo> services = [];
        try
        {
            if (Contact.TryParse(await management.ContactUrlAsync(ct).ConfigureAwait(false)) is { } contact)
                services = await DiscoverRelayAsync(contact, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (NotThere(ex, ct))
        {
            // No receptionist route, or no relay behind it.
        }
        try
        {
            await management.SeedNodesAsync(ct).ConfigureAwait(false);
            return AkkaManagementSource.WithSeedNodes(services, Id);
        }
        catch (Exception ex) when (NotThere(ex, ct))
        {
            return services;
        }
    }

    private static bool NotThere(Exception ex, CancellationToken ct) =>
        ex is InvalidOperationException or HttpRequestException or JsonException or KeyNotFoundException
        || (ex is TaskCanceledException && !ct.IsCancellationRequested);

    private async Task<List<BowireServiceInfo>> DiscoverRelayAsync(Contact contact, CancellationToken ct)
    {
        var connection = Connect(contact);
        // #148 — the ping's time starts once the host is reached: a fresh
        // client system and its first association can take longer than the
        // ping under load, and nothing about that says the relay is missing.
        await connection.ReachAsync(contact, ct).ConfigureAwait(false);
        try
        {
            await connection.Client.Ask<RemoteTapPong>(
                new ClusterClient.Send(BowireRemoteTap.RelayPath, new RemoteTapPing(contact.SystemName)),
                PingTimeout, ct).ConfigureAwait(false);
        }
        catch (AskTimeoutException)
        {
            throw new InvalidOperationException(
                $"No Bowire remote tap answered at {contact.Address} within {PingTimeout.TotalSeconds:0} s. " +
                "The host has to call EnableBowireRemoteTap(), run Akka.Cluster, and be able to reach " +
                $"this CLI at {connection.System.Name} (see ?clientHost=).");
        }

        // #117 — the host's plugin lists its services, as an embedded
        // workbench would see them: tree, lifecycle, log, mailboxes,
        // throughput, and what other packages add (the cluster views).
        var discovered = await connection.Client.Ask<RemoteDiscovered>(
            new ClusterClient.Send(BowireRemoteTap.RelayPath, new RemoteDiscover()), InvokeTimeout, ct).ConfigureAwait(false);
        var services = JsonSerializer.Deserialize<List<BowireServiceInfo>>(discovered.ServicesJson) ?? [];
        return [.. services.Select(s => s with { Package = Id, Methods = [.. s.Methods.Select(WithNodeFields)] })];
    }

    // #113 — over the remote tap the message stream spans every node with a
    // relay: the embedded method's nodes field means every relayed node here,
    // and nodeEvents is the remote tap's own.
    private static BowireMethodInfo WithNodeFields(BowireMethodInfo method)
    {
        if (method.Name != BowireAkkaProtocol.MonitorMethodName) return method;
        var fields = method.InputType.Fields.Where(f => f.Name != "nodes").ToList();
        var next = fields.Count == 0 ? 1 : fields.Max(f => f.Number) + 1;
        return method with
        {
            InputType = method.InputType with
            {
                Fields =
                [
                    .. fields,
                    new BowireFieldInfo("nodes", next, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                    { Description = "Only these nodes, by address (e.g. akka.tcp://Harbor@10.0.0.5:4053); none for every node that runs the relay." },
                    new BowireFieldInfo("nodeEvents", next + 1, "bool", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    { Description = "Also send a frame when a node's relay joins the stream and when one goes quiet for longer than the lease (default false)." },
                ],
            },
        };
    }

    /// <summary>How long a relayed call may take, the round trip included.</summary>
    private static readonly TimeSpan InvokeTimeout = TimeSpan.FromSeconds(30);

    /// <inheritdoc />
    public async Task<InvokeResult> InvokeAsync(
        string serverUrl, string service, string method,
        List<string> jsonMessages, bool showInternalServices,
        Dictionary<string, string>? metadata = null, CancellationToken ct = default)
    {
        if (AkkaManagementSource.TryParse(serverUrl) is { } management && AkkaManagementSource.IsSeedNodes(service, method))
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            var seeds = await management.SeedNodesAsync(ct).ConfigureAwait(false);
            return new InvokeResult(seeds, (long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds, "OK",
                new Dictionary<string, string>(StringComparer.Ordinal));
        }
        if (await ResolveAsync(serverUrl, ct).ConfigureAwait(false) is not { } contact)
            return new InvokeResult(null, 0, "InvalidArgument", new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = "Not a contact point: " + serverUrl });
        // #117 — run in the host by its plugin; only the result crosses.
        var answer = await Connect(contact).Client.Ask<RemoteInvoked>(
            new ClusterClient.Send(BowireRemoteTap.RelayPath, new RemoteInvoke(service, method, jsonMessages ?? [],
                Kuestenlogik.Bowire.Tracing.BowireTraceContext.Find(metadata))),
            InvokeTimeout, ct).ConfigureAwait(false);
        return new InvokeResult(answer.Response, answer.DurationMs, answer.Status,
            new Dictionary<string, string>(answer.Metadata, StringComparer.Ordinal));
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<string> InvokeStreamAsync(
        string serverUrl, string service, string method,
        List<string> jsonMessages, bool showInternalServices,
        Dictionary<string, string>? metadata = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        if (await ResolveAsync(serverUrl, ct).ConfigureAwait(false) is not { } contact) yield break;
        var connection = Connect(contact);

        // #117 — every stream but the message tap through the relay's
        // generic stream; the tap keeps its own, filtered in the host.
        if (!string.Equals(service, BowireAkkaProtocol.TapServiceName, StringComparison.Ordinal)
            || !string.Equals(method, BowireAkkaProtocol.MonitorMethodName, StringComparison.Ordinal))
        {
            await foreach (var frame in RelayedStreamAsync(connection, service, method, jsonMessages ?? [], ct).ConfigureAwait(false))
                yield return frame;
            yield break;
        }

        // #113 — the tap on every node that runs the relay: subscribed and
        // renewed with SendToAll, so a node that joins is picked up at the
        // next renewal and one that leaves drops out; every frame names its
        // node.
        var filter = BowireAkkaProtocol.ReadMonitorRequest(jsonMessages);
        var (nodes, nodeEvents) = ReadNodeOptions(jsonMessages);
        var subscribe = new RemoteClusterTapSubscribe(
            SubscriptionId: Guid.NewGuid().ToString("N"),
            Paths: filter?.Paths ?? [],
            MessageTypes: filter?.MessageTypes ?? [],
            IncludeDeadLetters: filter?.IncludeDeadLetters ?? true,
            PayloadFormat: (int)BowireAkkaProtocol.ReadPayloadFormat(jsonMessages),
            Nodes: nodes);

        var inbox = Channel.CreateBounded<object>(new BoundedChannelOptions(1024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
        });
        var receiver = connection.System.ActorOf(Props.Create(() => new ClusterReceiver(inbox.Writer)));
        var send = new ClusterClient.SendToAll(BowireRemoteTap.RelayPath, subscribe);
        connection.Client.Tell(send, receiver);

        using var renew = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _ = RenewAsync(connection.Client, send, receiver, renew.Token);
        var transits = new TransitPairing();
        try
        {
            await foreach (var item in inbox.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                switch (item)
                {
                    case RemoteNodeTapped t:
                        var m = t.Tapped;
                        var frame = JsonSerializer.SerializeToNode(new TappedMessage(
                            m.Recipient, m.Sender, m.MessageType, m.Payload, m.Timestamp, m.IsDeadLetter, Parse(m.PayloadJson))
                        {
                            Direction = m.Direction,
                            SenderNode = m.SenderNode,
                            TraceParent = m.TraceParent,
                        })!.AsObject();
                        frame["node"] = t.Node;
                        yield return frame.ToJsonString();
                        // #130 — the send on one node and the arrival on
                        // another, once both are in.
                        if (transits.Observe(t.Node, m) is { } transit) yield return transit.ToJsonString();
                        break;
                    case NodeStatus status when nodeEvents:
                        yield return new System.Text.Json.Nodes.JsonObject
                        {
                            ["kind"] = "node", ["node"] = status.Node, ["status"] = status.Status,
                        }.ToJsonString();
                        break;
                }
            }
        }
        finally
        {
            await renew.CancelAsync().ConfigureAwait(false);
            connection.Client.Tell(new ClusterClient.SendToAll(BowireRemoteTap.RelayPath, new RemoteTapUnsubscribe(subscribe.SubscriptionId)));
            connection.System.Stop(receiver);
        }
    }

    // #113 — which nodes to tap (none: all), and whether nodes subscribing
    // and going away come through as frames of their own.
    private static (IReadOnlyList<string> Nodes, bool NodeEvents) ReadNodeOptions(List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return ([], false);
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return ([], false);
            List<string> nodes = root.TryGetProperty("nodes", out var n) && n.ValueKind == JsonValueKind.Array
                ? [.. n.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!)]
                : [];
            var events = root.TryGetProperty("nodeEvents", out var e) && e.ValueKind == JsonValueKind.True;
            return (nodes, events);
        }
        catch (JsonException)
        {
            return ([], false);
        }
    }

    /// <summary>A node subscribing to a cluster-wide tap, or going quiet for longer than the lease.</summary>
    private sealed record NodeStatus(string Node, string Status);

    private static async IAsyncEnumerable<string> RelayedStreamAsync(
        Connection connection, string service, string method, List<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        var subscribe = new RemoteStreamSubscribe(Guid.NewGuid().ToString("N"), service, method, jsonMessages);
        var inbox = Channel.CreateBounded<string>(new BoundedChannelOptions(1024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
        });
        var receiver = connection.System.ActorOf(Props.Create(() => new StreamReceiver(inbox.Writer)));
        var send = new ClusterClient.Send(BowireRemoteTap.RelayPath, subscribe);
        connection.Client.Tell(send, receiver);

        using var renew = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _ = RenewAsync(connection.Client, send, receiver, renew.Token);
        try
        {
            await foreach (var frame in inbox.Reader.ReadAllAsync(ct).ConfigureAwait(false))
                yield return frame;
        }
        finally
        {
            await renew.CancelAsync().ConfigureAwait(false);
            connection.Client.Tell(new ClusterClient.Send(BowireRemoteTap.RelayPath, new RemoteTapUnsubscribe(subscribe.SubscriptionId)));
            connection.System.Stop(receiver);
        }
    }

    /// <inheritdoc />
    public Task<IBowireChannel?> OpenChannelAsync(
        string serverUrl, string service, string method,
        bool showInternalServices, Dictionary<string, string>? metadata = null,
        CancellationToken ct = default) =>
        // Read-only: the remote tap never sends into the cluster.
        Task.FromResult<IBowireChannel?>(null);

    private static async Task RenewAsync(IActorRef client, object subscribe, IActorRef receiver, CancellationToken ct)
    {
        using var timer = new PeriodicTimer(BowireRemoteTap.KeepAliveInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
                client.Tell(subscribe, receiver);
        }
        catch (OperationCanceledException) { /* the stream ended */ }
    }

    private static JsonElement? Parse(string? json)
    {
        if (string.IsNullOrEmpty(json)) return null;
        try
        {
            using var doc = JsonDocument.Parse(json);
            return doc.RootElement.Clone();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    // A contact point from the server URL: an akka.tcp:// address as it is,
    // an Akka.Management URL by the receptionist it names (#131).
    private static async Task<Contact?> ResolveAsync(string serverUrl, CancellationToken ct) =>
        AkkaManagementSource.TryParse(serverUrl) is { } management
            ? Contact.TryParse(await management.ContactUrlAsync(ct).ConfigureAwait(false))
            : Contact.TryParse(serverUrl);

    private static Connection Connect(Contact contact) =>
        Connections.GetOrAdd(contact.Key, _ => new Lazy<Connection>(() => Connection.Open(contact))).Value;

    /// <summary>
    /// Close the CLI's connection to the contact points of <paramref name="serverUrls"/>
    /// only: a caller that ends its own connections leaves the others' alone,
    /// which <see cref="ShutdownAllAsync"/> does not.
    /// </summary>
    internal static async Task ShutdownAsync(IEnumerable<string> serverUrls)
    {
        foreach (var url in serverUrls)
        {
            var contact = Contact.TryParse(url);
            if (contact is null) continue;
            foreach (var key in Connections.Keys.Where(k => k.StartsWith(contact.Address + "|", StringComparison.Ordinal)).ToList())
            {
                if (Connections.TryRemove(key, out var lazy) && lazy.IsValueCreated)
                    await lazy.Value.System.Terminate().ConfigureAwait(false);
            }
        }
    }

    /// <summary>Close every client actor system — for tests and orderly shutdown.</summary>
    internal static async Task ShutdownAllAsync()
    {
        foreach (var lazy in Connections.Values.Where(l => l.IsValueCreated))
            await lazy.Value.System.Terminate().ConfigureAwait(false);
        Connections.Clear();
    }

    /// <summary>A cluster contact point from a server URL.</summary>
    internal sealed record Contact(string Address, string SystemName, string ClientHost)
    {
        public string Key => $"{Address}|{ClientHost}";

        internal static Contact? TryParse(string? url)
        {
            if (string.IsNullOrWhiteSpace(url)) return null;
            var query = url.IndexOf('?', StringComparison.Ordinal);
            var address = (query < 0 ? url : url[..query]).TrimEnd('/');
            var clientHost = "localhost";
            if (query >= 0)
            {
                foreach (var pair in url[(query + 1)..].Split('&', StringSplitOptions.RemoveEmptyEntries))
                {
                    var kv = pair.Split('=', 2);
                    if (kv.Length == 2 && kv[0] == "clientHost" && !string.IsNullOrWhiteSpace(kv[1])) clientHost = Uri.UnescapeDataString(kv[1]);
                }
            }
            if (!address.StartsWith("akka.tcp://", StringComparison.Ordinal) && !address.StartsWith("akka://", StringComparison.Ordinal)) return null;
            try
            {
                var parsed = global::Akka.Actor.Address.Parse(address.Replace("akka://", "akka.tcp://", StringComparison.Ordinal));
                if (parsed.Host is null || parsed.Port is null) return null;
                return new Contact(parsed.ToString(), parsed.System, clientHost);
            }
            catch (Exception ex) when (ex is UriFormatException or FormatException or ArgumentException)
            {
                return null;
            }
        }
    }

    private sealed record Connection(ActorSystem System, IActorRef Client)
    {
        public static Connection Open(Contact contact)
        {
            var config = ConfigurationFactory.ParseString($$"""
                akka.actor.provider = remote
                akka.remote.dot-netty.tcp {
                  hostname = "{{contact.ClientHost}}"
                  port = 0
                }
                akka.loglevel = WARNING
                """).WithFallback(ClusterClientReceptionist.DefaultConfig());
            // Lives as long as the CLI: one per contact point, reused by every
            // stream, terminated by ShutdownAllAsync or with the process.
#pragma warning disable CA2000
            var system = ActorSystem.Create("bowire-cli", config);
#pragma warning restore CA2000
            var settings = ClusterClientSettings.Create(system)
                .WithInitialContacts(ImmutableHashSet.Create(ActorPath.Parse($"{contact.Address}/system/receptionist")));
            var client = system.ActorOf(ClusterClient.Props(settings), "bowire-cluster-client");
            return new Connection(system, client);
        }

        /// <summary>
        /// #148 — until the host's receptionist answers over remoting, or the
        /// transport says the host cannot be reached. The client asked the
        /// receptionist for its contacts first, over the same association,
        /// so by then the client has its answer too.
        /// </summary>
        public async Task ReachAsync(Contact contact, CancellationToken ct)
        {
            var reached = new TaskCompletionSource<ActorIdentity>(TaskCreationOptions.RunContinuationsAsynchronously);
            var probe = System.ActorOf(Props.Create(() => new Reach(contact, reached)));
            try
            {
                using var cancel = ct.Register(() => reached.TrySetCanceled(ct));
                var identity = await reached.Task.ConfigureAwait(false);
                if (identity.Subject is null)
                    throw new InvalidOperationException(
                        $"{contact.Address} runs no ClusterClient receptionist. The host has to run Akka.Cluster and call EnableBowireRemoteTap().");
            }
            finally
            {
                System.Stop(probe);
            }
        }
    }

    // Identifies the receptionist; an association error for its address is the refusal.
    private sealed class Reach : ReceiveActor
    {
        public Reach(Contact contact, TaskCompletionSource<ActorIdentity> reached)
        {
            var address = Address.Parse(contact.Address);
            Context.System.EventStream.Subscribe(Self, typeof(global::Akka.Remote.AssociationErrorEvent));
            Context.ActorSelection($"{contact.Address}/system/receptionist").Tell(new Identify(null));
            Receive<ActorIdentity>(reached.TrySetResult);
            Receive<global::Akka.Remote.AssociationErrorEvent>(e => e.RemoteAddress == address, e => reached.TrySetException(
                new InvalidOperationException($"{contact.Address} cannot be reached: {e.Cause?.Message}", e.Cause)));
        }
    }

#pragma warning disable CA1812 // instantiated by Akka via Props.Create
    private sealed class Receiver : ReceiveActor
    {
        private readonly ChannelWriter<RemoteTapped> _writer;

        public Receiver(ChannelWriter<RemoteTapped> writer)
        {
            _writer = writer;
            Receive<RemoteTapped>(m => _writer.TryWrite(m));
            Receive<RemoteTapAlive>(_ => { /* the relay is there; nothing to show */ });
        }

        protected override void PostStop() => _writer.TryComplete();
    }

    // #113 — the frames of every node's relay, and which nodes are in the
    // stream: a node's first word subscribes it, a node not heard of for
    // longer than the lease is gone.
    private sealed class ClusterReceiver : ReceiveActor, IWithTimers
    {
        private sealed record Check;

        private readonly ChannelWriter<object> _writer;
        private readonly Dictionary<string, DateTime> _lastHeard = new(StringComparer.Ordinal);

        public ITimerScheduler Timers { get; set; } = null!;

        public ClusterReceiver(ChannelWriter<object> writer)
        {
            _writer = writer;
            Receive<RemoteNodeTapped>(t =>
            {
                Heard(t.Node);
                _writer.TryWrite(t);
            });
            Receive<RemoteNodeAlive>(a => Heard(a.Node));
            Receive<Check>(_ =>
            {
                var now = DateTime.UtcNow;
                foreach (var (node, at) in _lastHeard.Where(kv => now - kv.Value > BowireRemoteTap.Lease).ToList())
                {
                    _lastHeard.Remove(node);
                    _writer.TryWrite(new NodeStatus(node, "gone"));
                }
            });
        }

        private void Heard(string node)
        {
            if (!_lastHeard.ContainsKey(node)) _writer.TryWrite(new NodeStatus(node, "subscribed"));
            _lastHeard[node] = DateTime.UtcNow;
        }

        protected override void PreStart() => Timers.StartPeriodicTimer("check", new Check(), BowireRemoteTap.KeepAliveInterval);

        protected override void PostStop() => _writer.TryComplete();
    }

    // A relayed stream's frames; its end completes the stream.
    private sealed class StreamReceiver : ReceiveActor
    {
        private readonly ChannelWriter<string> _writer;

        public StreamReceiver(ChannelWriter<string> writer)
        {
            _writer = writer;
            Receive<RemoteStreamFrame>(f => _writer.TryWrite(f.Frame));
            Receive<RemoteStreamEnded>(_ => _writer.TryComplete());
            Receive<RemoteTapAlive>(_ => { /* the relay is there */ });
        }

        protected override void PostStop() => _writer.TryComplete();
    }
#pragma warning restore CA1812
}
