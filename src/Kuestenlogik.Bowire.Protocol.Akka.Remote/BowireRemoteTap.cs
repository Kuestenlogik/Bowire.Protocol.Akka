// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster.Tools.Client;
using Akka.Event;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote;

/// <summary>
/// The host side of the remote tap (#27): a relay the standalone bowire CLI
/// reaches through ClusterClient.
/// </summary>
/// <remarks>
/// <para>
/// Off unless the host calls <see cref="EnableBowireRemoteTap(ActorSystem)"/>. It is
/// read-only — it relays taps, it never delivers a message into the system —
/// but what it relays is message content, over Akka remoting, which is not
/// authenticated unless the host configures TLS. Enable it where the network
/// is trusted, or with remoting secured.
/// </para>
/// <para>
/// ClusterClient replies travel through a response tunnel that closes after
/// a quiet spell (30 s by default). So the client renews its subscription
/// every <see cref="KeepAliveInterval"/> — the relay takes each renewal's
/// sender as the new way back — and the relay sends a heartbeat when it has
/// had nothing to send. A subscription not renewed for <see cref="Lease"/>
/// ends: a CLI that went away does not keep the relay tapping.
/// </para>
/// </remarks>
public static class BowireRemoteTap
{
    /// <summary>Path of the relay under <c>/user</c>, as ClusterClient addresses it.</summary>
    public const string RelayName = AkkaSecurityChecks.RemoteTapRelayName;

    /// <summary>The path ClusterClient sends to.</summary>
    public const string RelayPath = "/user/" + RelayName;

    /// <summary>
    /// How often the client renews, and — by default — how long the relay
    /// stays quiet before it sends a heartbeat
    /// (<c>bowire.akka.remote-tap.heartbeat</c>).
    /// </summary>
    public static readonly TimeSpan KeepAliveInterval = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a subscription lives without renewal, by default
    /// (<c>bowire.akka.remote-tap.lease</c>). Keep it well above
    /// <see cref="KeepAliveInterval"/>: a renewal lost on the way should not
    /// end a subscription.
    /// </summary>
    public static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);

    private static TimeSpan Setting(ActorSystem system, string key, TimeSpan fallback)
    {
        var config = system.Settings.Config;
        var path = "bowire.akka.remote-tap." + key;
        return config.HasPath(path) ? config.GetTimeSpan(path, fallback, allowInfinite: false) : fallback;
    }

    /// <summary>
    /// Start the relay and register it with the ClusterClient receptionist.
    /// The actor system has to run Akka.Cluster. Calling it twice returns the
    /// relay that is already there.
    /// </summary>
    public static IActorRef EnableBowireRemoteTap(this ActorSystem system) => Enable(system, services: null);

    /// <summary>
    /// #117 — the relay with the host's services: what other packages add to
    /// the akka protocol (the cluster views) reaches the CLI too. Sending
    /// (Tell, Ask, Publish) stays off unless
    /// <c>bowire.akka.remote-tap.allow-tell = on</c>; then the host's Tell
    /// policy decides, and the host logs every tell.
    /// </summary>
    public static IActorRef EnableBowireRemoteTap(this ActorSystem system, IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(services);
        return Enable(system, services);
    }

    private static IActorRef Enable(ActorSystem system, IServiceProvider? services)
    {
        ArgumentNullException.ThrowIfNull(system);
        if (system is not ExtendedActorSystem ext)
            throw new ArgumentException("The remote tap needs an ExtendedActorSystem.", nameof(system));

        lock (Relays)
        {
            if (Relays.TryGetValue(system, out var existing)) return existing;
            var relay = system.ActorOf(Props.Create(() => new RelayActor(ext, services)), RelayName);
            ClusterClientReceptionist.Get(system).RegisterService(relay);
            Relays.Add(system, relay);
            system.Log.Warning(
                "Bowire: remote tap enabled at {0} — message contents are relayed to ClusterClients over remoting.",
                relay.Path);
            return relay;
        }
    }

    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<ActorSystem, IActorRef> Relays = [];

    internal sealed class RelayActor : ReceiveActor
    {
        private readonly Dictionary<string, IActorRef> _subscriptions = new(StringComparer.Ordinal);
        private readonly TimeSpan _lease;
        private readonly TimeSpan _heartbeat;

        private readonly Dictionary<string, IActorRef> _streams = new(StringComparer.Ordinal);

        public RelayActor(ExtendedActorSystem system, IServiceProvider? services)
        {
            _lease = Setting(system, "lease", Lease);
            _heartbeat = Setting(system, "heartbeat", KeepAliveInterval);

            // #117 — the host's own plugin answers every relayed call, so the
            // CLI sees what an embedded workbench sees, computed here.
            var plugin = new BowireAkkaProtocol();
            plugin.Initialize(new RelayServices(system, services));
            var allowTell = system.Settings.Config.GetBoolean("bowire.akka.remote-tap.allow-tell", false);

            Receive<RemoteDiscover>(_ =>
            {
                var sender = Sender;
                plugin.DiscoverAsync("", false).ContinueWith(t => t.IsCompletedSuccessfully
                    ? (object)new RemoteDiscovered(JsonSerializer.Serialize(allowTell ? t.Result : WithoutSending(t.Result)))
                    : new Status.Failure(t.Exception?.GetBaseException() ?? new InvalidOperationException("discovery failed")),
                    TaskScheduler.Default).PipeTo(sender);
            });
            Receive<RemoteInvoke>(i =>
            {
                var sender = Sender;
                if (!allowTell && Sends(i.Service, i.Method))
                {
                    sender.Tell(new RemoteInvoked("PermissionDenied",
                        """{ "reason": "Sending over the remote tap is off: set bowire.akka.remote-tap.allow-tell = on in the host." }""",
                        0, new Dictionary<string, string>(StringComparer.Ordinal)));
                    return;
                }
                // #141 — the client's trace goes on into the host's plugin.
                var metadata = i.TraceParent is null ? null
                    : new Dictionary<string, string>(StringComparer.Ordinal) { [Kuestenlogik.Bowire.Tracing.BowireTraceContext.HeaderName] = i.TraceParent };
                plugin.InvokeAsync("", i.Service, i.Method, [.. i.Messages], false, metadata).ContinueWith(t => t.IsCompletedSuccessfully
                    ? new RemoteInvoked(t.Result.Status, t.Result.Response, t.Result.DurationMs, t.Result.Metadata)
                    : new RemoteInvoked("Error", JsonSerializer.Serialize(new { reason = t.Exception?.GetBaseException().Message }), 0,
                        new Dictionary<string, string>(StringComparer.Ordinal)),
                    TaskScheduler.Default).PipeTo(sender);
            });
            Receive<RemoteStreamSubscribe>(s =>
            {
                if (_streams.TryGetValue(s.SubscriptionId, out var existing))
                {
                    existing.Forward(s);
                    return;
                }
                var child = Context.ActorOf(Props.Create(() => new StreamActor(plugin, s, Sender, _lease, _heartbeat)));
                Context.Watch(child);
                _streams[s.SubscriptionId] = child;
            });
            Receive<RemoteTapPing>(_ => Sender.Tell(new RemoteTapPong(system.Name)));
            Receive<RemoteTapSubscribe>(s =>
            {
                if (_subscriptions.TryGetValue(s.SubscriptionId, out var existing))
                {
                    existing.Forward(s);
                    return;
                }
                var child = Context.ActorOf(Props.Create(() => new SubscriptionActor(system, s, Sender, _lease, _heartbeat, null)));
                Context.Watch(child);
                _subscriptions[s.SubscriptionId] = child;
            });
            // #113 — the same tap on every node, sent with SendToAll: each
            // node's relay answers with its own address on every frame.
            var self = global::Akka.Cluster.Cluster.Get(system).SelfAddress.ToString();
            Receive<RemoteClusterTapSubscribe>(s =>
            {
                if (s.Nodes.Count > 0 && !s.Nodes.Contains(self, StringComparer.Ordinal)) return;
                if (_subscriptions.TryGetValue(s.SubscriptionId, out var existing))
                {
                    existing.Forward(s);
                    return;
                }
                var request = new RemoteTapSubscribe(s.SubscriptionId, s.Paths, s.MessageTypes, s.IncludeDeadLetters, s.PayloadFormat);
                var child = Context.ActorOf(Props.Create(() => new SubscriptionActor(system, request, Sender, _lease, _heartbeat, self)));
                Context.Watch(child);
                _subscriptions[s.SubscriptionId] = child;
            });
            Receive<RemoteTapUnsubscribe>(u =>
            {
                if (_subscriptions.Remove(u.SubscriptionId, out var child)) Context.Stop(child);
                if (_streams.Remove(u.SubscriptionId, out var stream)) Context.Stop(stream);
            });
            Receive<Terminated>(t =>
            {
                foreach (var (id, child) in _subscriptions.Where(kv => kv.Value.Equals(t.ActorRef)).ToList())
                    _subscriptions.Remove(id);
                foreach (var (id, child) in _streams.Where(kv => kv.Value.Equals(t.ActorRef)).ToList())
                    _streams.Remove(id);
            });
        }
    }

    /// <summary>One CLI's subscription: pumps the tap to wherever it was last renewed from.</summary>
    // An actor's end is PostStop, which cancels and disposes the pump.
#pragma warning disable CA1001
    internal sealed class SubscriptionActor : ReceiveActor, IWithTimers
    {
        private sealed record Tapped(TappedMessage Message);
        private sealed record Tick;

        private readonly BowireAkkaExtension _extension;
        private readonly string _id;
        private IActorRef _client;
        private object? _token;
        private DateTime _lastRenewal = DateTime.UtcNow;
        private DateTime _lastSent = DateTime.UtcNow;
        private readonly CancellationTokenSource _pump = new();
        private readonly TimeSpan _lease;
        private readonly TimeSpan _heartbeat;

        public ITimerScheduler Timers { get; set; } = null!;

        // Set for a cluster-wide tap (#113): the node every frame names.
        private readonly string? _node;

        public SubscriptionActor(ExtendedActorSystem system, RemoteTapSubscribe request, IActorRef client, TimeSpan lease, TimeSpan heartbeat, string? node)
        {
            _node = node;
            _lease = lease;
            _heartbeat = heartbeat;
            _extension = BowireAkkaExtensionProvider.Instance.Apply(system);
            _id = request.SubscriptionId;
            _client = client;

            var filter = new TapFilter(request.Paths, request.MessageTypes, request.IncludeDeadLetters);
            var format = Enum.IsDefined((PayloadFormat)request.PayloadFormat) ? (PayloadFormat)request.PayloadFormat : PayloadFormat.None;
            var reader = _extension.Subscribe(filter.IsEmpty ? null : filter, format, out var token);
            _token = token;
            var self = Self;
            _ = Task.Run(async () =>
            {
                try
                {
                    await foreach (var m in reader.ReadAllAsync(_pump.Token).ConfigureAwait(false))
                        self.Tell(new Tapped(m));
                }
                catch (OperationCanceledException) { /* stopped */ }
                catch (ChannelClosedException) { /* unsubscribed */ }
            });

            Receive<Tapped>(t =>
            {
                var m = t.Message;
                var tapped = new RemoteTapped(_id, m.Recipient, m.Sender, m.MessageType, m.Payload, m.Timestamp,
                    m.IsDeadLetter, m.PayloadJson?.GetRawText(), m.Direction, m.SenderNode, m.TraceParent);
                _client.Tell(_node is null ? tapped : new RemoteNodeTapped(_node, tapped));
                _lastSent = DateTime.UtcNow;
            });
            Receive<RemoteTapSubscribe>(_ =>
            {
                // A renewal: its sender is the current way back to the client.
                _client = Sender;
                _lastRenewal = DateTime.UtcNow;
            });
            Receive<RemoteClusterTapSubscribe>(_ =>
            {
                _client = Sender;
                _lastRenewal = DateTime.UtcNow;
            });
            Receive<Tick>(_ =>
            {
                if (DateTime.UtcNow - _lastRenewal > _lease)
                {
                    Context.Stop(Self);
                    return;
                }
                if (DateTime.UtcNow - _lastSent >= _heartbeat)
                {
                    _client.Tell(Alive());
                    _lastSent = DateTime.UtcNow;
                }
            });
        }

        protected override void PreStart()
        {
            _client.Tell(Alive());
            var tick = TimeSpan.FromTicks(Math.Clamp(Math.Min(_lease.Ticks, _heartbeat.Ticks) / 4, TimeSpan.FromMilliseconds(100).Ticks, TimeSpan.FromSeconds(1).Ticks));
            Timers.StartPeriodicTimer("tick", new Tick(), tick);
        }

        private object Alive() => _node is null ? new RemoteTapAlive(_id) : new RemoteNodeAlive(_id, _node);

        protected override void PostStop()
        {
            _pump.Cancel();
            _pump.Dispose();
            if (_token is not null) _extension.Unsubscribe(_token);
            _token = null;
        }
    }
#pragma warning restore CA1001

    // Sending into the cluster: the typed Tell forms, Tell and Ask, and
    // whatever another package names so (Sharding/Tell, PubSub/Publish).
    internal static bool Sends(string service, string method) =>
        string.Equals(service, BowireAkkaProtocol.TellServiceName, StringComparison.Ordinal)
        || method is BowireAkkaProtocol.TellMethodName or BowireAkkaProtocol.AskMethodName or "Tell" or "Publish";

    // What the CLI is offered while sending is off: everything but that.
    internal static List<BowireServiceInfo> WithoutSending(List<BowireServiceInfo> services) =>
    [
        .. services
            .Where(s => !string.Equals(s.Name, BowireAkkaProtocol.TellServiceName, StringComparison.Ordinal))
            .Select(s => s with { Methods = [.. s.Methods.Where(m => !Sends(s.Name, m.Name))] })
            .Where(s => s.Methods.Count > 0),
    ];

    /// <summary>The host's services for the relay's plugin, with the actor system it runs in.</summary>
    private sealed class RelayServices(ActorSystem system, IServiceProvider? host) : IServiceProvider
    {
        public object? GetService(Type serviceType) =>
            serviceType == typeof(ActorSystem) ? system : host?.GetService(serviceType);
    }

    /// <summary>
    /// One relayed stream: the host's plugin produces the frames, the CLI
    /// renews within the lease, the relay keeps quiet streams alive with a
    /// heartbeat, as for the tap.
    /// </summary>
#pragma warning disable CA1001 // PostStop cancels and disposes the pump.
    internal sealed class StreamActor : ReceiveActor, IWithTimers
    {
        private sealed record Frame(string Text);
        private sealed record Ended;
        private sealed record Tick;

        private readonly string _id;
        private IActorRef _client;
        private DateTime _lastRenewal = DateTime.UtcNow;
        private DateTime _lastSent = DateTime.UtcNow;
        private readonly CancellationTokenSource _pump = new();
        private readonly TimeSpan _lease;
        private readonly TimeSpan _heartbeat;

        public ITimerScheduler Timers { get; set; } = null!;

        public StreamActor(BowireAkkaProtocol plugin, RemoteStreamSubscribe request, IActorRef client, TimeSpan lease, TimeSpan heartbeat)
        {
            _id = request.SubscriptionId;
            _client = client;
            _lease = lease;
            _heartbeat = heartbeat;
            var self = Self;
            var token = _pump.Token;
            _ = Task.Run(async () =>
            {
                try
                {
                    await foreach (var frame in plugin.InvokeStreamAsync("", request.Service, request.Method, [.. request.Messages], false, null, token).ConfigureAwait(false))
                        self.Tell(new Frame(frame));
                }
                catch (OperationCanceledException) { /* stopped */ }
                self.Tell(new Ended());
            });

            Receive<Frame>(f =>
            {
                _client.Tell(new RemoteStreamFrame(_id, f.Text));
                _lastSent = DateTime.UtcNow;
            });
            Receive<Ended>(_ =>
            {
                _client.Tell(new RemoteStreamEnded(_id));
                Context.Stop(Self);
            });
            Receive<RemoteStreamSubscribe>(_ =>
            {
                _client = Sender;
                _lastRenewal = DateTime.UtcNow;
            });
            Receive<Tick>(_ =>
            {
                if (DateTime.UtcNow - _lastRenewal > _lease)
                {
                    Context.Stop(Self);
                    return;
                }
                if (DateTime.UtcNow - _lastSent >= _heartbeat)
                {
                    _client.Tell(new RemoteTapAlive(_id));
                    _lastSent = DateTime.UtcNow;
                }
            });
        }

        protected override void PreStart()
        {
            _client.Tell(new RemoteTapAlive(_id));
            var tick = TimeSpan.FromTicks(Math.Clamp(Math.Min(_lease.Ticks, _heartbeat.Ticks) / 4, TimeSpan.FromMilliseconds(100).Ticks, TimeSpan.FromSeconds(1).Ticks));
            Timers.StartPeriodicTimer("tick", new Tick(), tick);
        }

        protected override void PostStop()
        {
            _pump.Cancel();
            _pump.Dispose();
        }
    }
#pragma warning restore CA1001
}
