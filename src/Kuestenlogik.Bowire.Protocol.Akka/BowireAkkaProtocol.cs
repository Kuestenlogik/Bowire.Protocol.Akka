// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Runtime.CompilerServices;
using System.Text.Json;
using Akka.Actor;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// Bowire protocol plugin for Akka.NET actor systems. Surfaces a single
/// "Tap" service whose only method, <c>MonitorMessages</c>, is a server-
/// streaming subscription to every message that lands in a tap-mailboxed
/// actor's mailbox (see <see cref="BowireTapMailbox"/>).
/// <para>
/// Embedded mode: the plugin grabs the host app's <see cref="ActorSystem"/>
/// from DI and reads from <see cref="BowireAkkaExtension"/>. The standalone
/// CLI attaches to a cluster through the separate
/// <c>Kuestenlogik.Bowire.Protocol.Akka.Remote</c> package instead (#27).
/// </para>
/// </summary>
public sealed class BowireAkkaProtocol : IBowireProtocol, IBowireManualEntry, Kuestenlogik.Bowire.Semantics.IBowireSchemaHints,
    Kuestenlogik.Bowire.Security.IBowireSecurityChecks, IBowireStreamSubscriber, IBowireFrameSend
{
    /// <inheritdoc />
    public BowireManualEntryForm DescribeManualEntry() => AkkaManualEntry.Embedded;

    /// <summary>Service name shown in the Bowire sidebar.</summary>
    public const string TapServiceName = "Tap";

    /// <summary>Method name for the streaming subscription.</summary>
    public const string MonitorMethodName = "MonitorMessages";

    /// <summary>Method name for the per-actor throughput stream (#29).</summary>
    public const string ThroughputMethodName = "Throughput";

    /// <summary>Method name for sending into the actor system (#32) — listed only when the host allows it.</summary>
    public const string TellMethodName = "Tell";

    /// <summary>Method name for asking an actor and waiting for its reply (#104) — listed only when the host allows Tell.</summary>
    public const string AskMethodName = "Ask";

    /// <summary>Method name for the mailbox view (#28).</summary>
    public const string MailboxesMethodName = "Mailboxes";

    /// <summary>Method name for the message types the tap has seen (#105).</summary>
    public const string TypesMethodName = "Types";

    /// <summary>
    /// Service of one form per allowed message type (#105): its methods are
    /// the types, each with the type's fields. Listed only when the host allows Tell.
    /// </summary>
    public const string TellServiceName = "Tell";

    private const int DefaultHead = 5;
    private const int MaxHead = 100;

    private const int DefaultIntervalMs = 1000;
    private const int DefaultTop = 50;

    private ActorSystem? _system;

    // #111 — services other packages add (the cluster views), from the host's
    // service collection.
    private IReadOnlyList<IBowireAkkaServices> _contributions = [];

    /// <inheritdoc />
    public string Name => "Akka.NET";

    /// <inheritdoc />
    public string Id => "akka";

    /// <inheritdoc />
    public string IconSvg =>
        // Akka.NET community mark — concentric arcs simplified to a single
        // glyph. Not the official logo; keeps the plugin icon-self-
        // contained without a brand-asset bundle.
        """<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="3"/><path d="M3 12a9 9 0 0 1 9-9"/><path d="M12 21a9 9 0 0 1-9-9"/><path d="M21 12a9 9 0 0 1-9 9"/></svg>""";

    /// <inheritdoc />
    public void Initialize(IServiceProvider? serviceProvider)
    {
        // Embedded mode — pick up the host app's ActorSystem. Without one
        // (the standalone CLI) the methods below return nothing; attaching
        // to a cluster is the Remote package's job (#27).
        _system = serviceProvider?.GetService(typeof(ActorSystem)) as ActorSystem;
        _contributions = serviceProvider?.GetService(typeof(IEnumerable<IBowireAkkaServices>)) is IEnumerable<IBowireAkkaServices> added
            ? [.. added]
            : [];
        // Restarts are counted from here on, so the first look at them is not empty (#101).
        if (_system is ExtendedActorSystem system)
            BowireAkkaExtensionProvider.Instance.Apply(system).Lifecycle.Start();
    }

    /// <summary>
    /// #110 — the host's actor system checked for what it exposes: remoting
    /// without TLS, an open receptionist, the remote tap on such a
    /// transport, a wide Tell policy. Runs for an <c>akka://</c> target (or
    /// none) when the plugin sits in a host with an actor system; reads only.
    /// </summary>
    public Task<IReadOnlyList<Kuestenlogik.Bowire.Security.BowireSecurityCheckResult>> RunSecurityChecksAsync(
        Kuestenlogik.Bowire.Security.BowireSecurityCheckContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);
        return _system is null || !AkkaSecurityChecks.Covers(context.Target)
            ? Task.FromResult<IReadOnlyList<Kuestenlogik.Bowire.Security.BowireSecurityCheckResult>>([])
            : AkkaSecurityChecks.RunAsync(_system, ct);
    }

    /// <inheritdoc />
    public IEnumerable<Kuestenlogik.Bowire.Semantics.Annotation> GetSchemaHints(string serviceId, string methodId) =>
        [
            .. TapSchemaHints.For(serviceId, methodId),
            .. TreeMethods.SchemaHints(serviceId, methodId),
            .. _contributions.Where(c => c.Offers(serviceId)).SelectMany(c => c.SchemaHints(serviceId, methodId)),
        ];

    /// <inheritdoc />
    public Task<List<BowireServiceInfo>> DiscoverAsync(
        string serverUrl, bool showInternalServices, CancellationToken ct = default)
    {
        // No live system — nothing to surface yet.
        if (_system is null)
        {
            return Task.FromResult(new List<BowireServiceInfo>());
        }

        var monitor = new BowireMethodInfo(
            Name: MonitorMethodName,
            FullName: $"{TapServiceName}/{MonitorMethodName}",
            ClientStreaming: false,
            ServerStreaming: true,
            InputType: new BowireMessageInfo("MonitorRequest", $"{TapServiceName}.MonitorRequest",
            [
                new BowireFieldInfo("paths", 1, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                {
                    Description = "Only messages to actors matching one of these; * for any characters, full path or from /user on (e.g. /user/dock-*).",
                },
                new BowireFieldInfo("messageTypes", 2, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                {
                    Description = "Only messages of a type matching one of these; full or simple type name, * for any characters (e.g. PortCall*).",
                },
                new BowireFieldInfo("includeDeadLetters", 3, "bool", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = "Whether dead letters come through (default true).",
                },
                new BowireFieldInfo("payloadFormat", 4, "enum", "optional", IsMap: false, IsRepeated: false, MessageType: null,
                    EnumValues: [.. Enum.GetValues<PayloadFormat>().Select(f => new BowireEnumValue(PayloadFormatName(f), (int)f))])
                {
                    Description = "Also send each message as a JSON object (PayloadJson): none (default), auto (most readable), properties (public properties), fields (instance fields, private too), akka (what the configured serializer puts on the wire).",
                },
                new BowireFieldInfo("timings", 5, "bool", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = "Also send a processed event per message once its actor has handled it, with WaitMs (in the mailbox) and ProcessingMs (handling it); default false.",
                },
                // #142 — a cluster topology node's "Tap its actors" names its node.
                new BowireFieldInfo("nodes", 6, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                {
                    Description = "Only these nodes, by address (e.g. akka.tcp://Harbor@10.0.0.5:4053). This tap shows this node's own actors; another node's are tapped over the remote tap.",
                },
            ]),
            OutputType: new BowireMessageInfo("TappedMessage", $"{TapServiceName}.TappedMessage", []),
            MethodType: "ServerStreaming");

        var throughput = new BowireMethodInfo(
            Name: ThroughputMethodName,
            FullName: $"{TapServiceName}/{ThroughputMethodName}",
            ClientStreaming: false,
            ServerStreaming: true,
            InputType: new BowireMessageInfo("ThroughputRequest", $"{TapServiceName}.ThroughputRequest",
            [
                new BowireFieldInfo("intervalMs", 1, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = $"How often a snapshot is sent, in milliseconds (100-60000, default {DefaultIntervalMs}).",
                },
                new BowireFieldInfo("top", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = $"Only the busiest this many actors per snapshot; 0 for all (default {DefaultTop}).",
                },
            ]),
            OutputType: new BowireMessageInfo("ThroughputSnapshot", $"{TapServiceName}.ThroughputSnapshot", []),
            MethodType: "ServerStreaming")
        {
            Summary = "Messages per second per actor, counted at the tap.",
        };

        var mailboxes = new BowireMethodInfo(
            Name: MailboxesMethodName,
            FullName: $"{TapServiceName}/{MailboxesMethodName}",
            ClientStreaming: false,
            ServerStreaming: false,
            InputType: new BowireMessageInfo("MailboxesRequest", $"{TapServiceName}.MailboxesRequest",
            [
                new BowireFieldInfo("path", 1, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = "Only actors whose path starts with this: from the root, e.g. /user/dock, or with the address, e.g. akka://Harbor/user/dock.",
                },
                new BowireFieldInfo("head", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = $"Queued messages to show per mailbox, oldest first (0-{MaxHead}, default {DefaultHead}).",
                },
                new BowireFieldInfo("nonEmptyOnly", 3, "bool", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = "Leave out mailboxes with nothing queued (default false).",
                },
            ]),
            OutputType: new BowireMessageInfo("MailboxSnapshot", $"{TapServiceName}.MailboxSnapshot", []),
            MethodType: "Unary")
        {
            Summary = "Depth and the next queued messages of each tap mailbox, without taking any off.",
        };

        List<BowireMethodInfo> methods = [monitor, throughput, mailboxes, TypesMethod()];
        var extension = _system is ExtendedActorSystem system ? BowireAkkaExtensionProvider.Instance.Apply(system) : null;
        var policy = extension?.TellPolicy;
        // #162 — the actors the host named that a tell may reach, offered as targets.
        IReadOnlyList<(string Name, string Path)> targets = policy is null || extension is null
            ? []
            : [.. extension.NamedActors().Where(n => policy.AllowsPath(n.Path))];
        if (policy is not null)
        {
            methods.Add(TellMethod(policy, targets));
            methods.Add(AskMethod(policy, targets));
        }
        List<BowireServiceInfo> services =
        [
            new BowireServiceInfo(Name: TapServiceName, Package: Id, Methods: methods),
            TreeMethods.Service(Id),
            LifecycleMethods.Service(Id),
            LogMethods.Service(Id, _system.EventStream.LogLevel),
            SerializationMethods.Service(Id),
            RouterMethods.Service(Id),
            DispatcherMethods.Service(Id),
            SchedulerMethods.Service(Id),
        ];
        if (policy is not null) services.Add(new BowireServiceInfo(Name: TellServiceName, Package: Id, Methods: TellFormMethods(policy, targets)));
        foreach (var contribution in _contributions) services.AddRange(contribution.Services(_system, Id));
        return Task.FromResult(services);
    }

    /// <inheritdoc />
    public async Task<InvokeResult> InvokeAsync(
        string serverUrl, string service, string method,
        List<string> jsonMessages, bool showInternalServices,
        Dictionary<string, string>? metadata = null, CancellationToken ct = default)
    {
        // #141 — a send runs inside the call's trace, where the host's
        // instrumentation and the tap read it. An async method, so the
        // activity never leaks into the caller's context.
        using var trace = AkkaTraceContext.Begin(metadata);
        return await InvokeCoreAsync(serverUrl, service, method, jsonMessages, metadata, ct).ConfigureAwait(false);
    }

    private Task<InvokeResult> InvokeCoreAsync(
        string serverUrl, string service, string method,
        List<string> jsonMessages, Dictionary<string, string>? metadata, CancellationToken ct)
    {
        if (string.Equals(service, TellServiceName, StringComparison.Ordinal))
            return TellTypedAsync(method, jsonMessages, ct);

        if (_system is not null && _contributions.FirstOrDefault(c => c.Offers(service)) is { } contributed)
            return contributed.InvokeAsync(_system, service, method, jsonMessages, ct);

        if (TreeMethods.IsTree(service)
            && string.Equals(method, TreeMethods.ChildrenMethodName, StringComparison.Ordinal)
            && _system is ExtendedActorSystem treed)
            return Task.FromResult(TreeMethods.Children(BowireAkkaExtensionProvider.Instance.Apply(treed).Tree, jsonMessages));

        if (RouterMethods.IsRouters(service)
            && string.Equals(method, RouterMethods.ListMethodName, StringComparison.Ordinal)
            && _system is ExtendedActorSystem routed)
            return Task.FromResult(RouterMethods.ListResult(routed, BowireAkkaExtensionProvider.Instance.Apply(routed).Tree, jsonMessages));

        if (SchedulerMethods.IsScheduler(service)
            && string.Equals(method, SchedulerMethods.ScheduledMethodName, StringComparison.Ordinal)
            && _system is not null)
            return Task.FromResult(SchedulerMethods.Scheduled(_system, jsonMessages));

        if (DispatcherMethods.IsDispatchers(service)
            && string.Equals(method, DispatcherMethods.ListMethodName, StringComparison.Ordinal)
            && _system is ExtendedActorSystem dispatched)
            return Task.FromResult(DispatcherMethods.ListResult(dispatched, jsonMessages));

        if (LifecycleMethods.IsLifecycle(service)
            && string.Equals(method, LifecycleMethods.RestartsMethodName, StringComparison.Ordinal)
            && _system is ExtendedActorSystem restarted)
            return Task.FromResult(LifecycleMethods.Restarts(BowireAkkaExtensionProvider.Instance.Apply(restarted).Lifecycle, jsonMessages));

        if (string.Equals(method, TellMethodName, StringComparison.Ordinal))
            return TellOnceAsync(jsonMessages, ct);

        if (string.Equals(method, AskMethodName, StringComparison.Ordinal))
            return AskOnceAsync(jsonMessages, ct);

        if (string.Equals(method, TypesMethodName, StringComparison.Ordinal) && _system is ExtendedActorSystem seen)
        {
            var extension = BowireAkkaExtensionProvider.Instance.Apply(seen);
            var allowed = extension.TellPolicy?.MessageTypes;
            var types = extension.ObservedTypes()
                .Select(t => new ObservedType(t.Name, t.Count, allowed?.ContainsKey(t.Name) == true))
                .ToList();
            return Task.FromResult(new InvokeResult(
                Response: JsonSerializer.Serialize(types, TellJson.Answers.ListObservedType),
                DurationMs: 0,
                Status: "OK",
                Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["types"] = types.Count.ToString(System.Globalization.CultureInfo.InvariantCulture),
                }));
        }

        if (string.Equals(method, MailboxesMethodName, StringComparison.Ordinal) && _system is ExtendedActorSystem ext)
        {
            var (path, head, nonEmptyOnly) = ReadMailboxesRequest(jsonMessages);
            var watch = System.Diagnostics.Stopwatch.StartNew();
            var snapshot = BowireAkkaExtensionProvider.Instance.Apply(ext).SnapshotMailboxes(path, head, nonEmptyOnly);
            return Task.FromResult(new InvokeResult(
                Response: JsonSerializer.Serialize(snapshot, TapJson.Default.IReadOnlyListMailboxSnapshot),
                DurationMs: watch.ElapsedMilliseconds,
                Status: "OK",
                Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["mailboxes"] = snapshot.Count.ToString(System.Globalization.CultureInfo.InvariantCulture),
                }));
        }

        // The rest of the Tap surface is streaming; there's no unary call to make.
        return Task.FromResult(new InvokeResult(
            Response: """{ "info": "Akka tap is server-streaming only — invoke MonitorMessages via the streaming pane." }""",
            DurationMs: 0,
            Status: "stream-only",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)));
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<string> InvokeStreamAsync(
        string serverUrl, string service, string method,
        List<string> jsonMessages, bool showInternalServices,
        Dictionary<string, string>? metadata = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_system is not ExtendedActorSystem ext)
        {
            // No live system — yield nothing. The UI shows an empty
            // stream which is correct: standalone mode without an
            // attached actor system has no taps to forward.
            yield break;
        }

        if (_contributions.FirstOrDefault(c => c.Offers(service)) is { } contributed)
        {
            await foreach (var frame in contributed.StreamAsync(ext, service, method, jsonMessages, ct).ConfigureAwait(false))
            {
                yield return frame;
            }
            yield break;
        }

        var extension = BowireAkkaExtensionProvider.Instance.Apply(ext);

        if (LogMethods.IsLog(service))
        {
            if (!string.Equals(method, LogMethods.EventsMethodName, StringComparison.Ordinal)) yield break;
            await foreach (var e in LogMethods.EventsAsync(extension.Log, jsonMessages, ct).ConfigureAwait(false))
            {
                yield return e;
            }
            yield break;
        }

        if (SerializationMethods.IsSerialization(service))
        {
            if (!string.Equals(method, SerializationMethods.ReportMethodName, StringComparison.Ordinal)) yield break;
            await foreach (var report in SerializationMethods.ReportAsync(ext, extension, jsonMessages, ct).ConfigureAwait(false))
            {
                yield return report;
            }
            yield break;
        }

        if (DispatcherMethods.IsDispatchers(service))
        {
            if (!string.Equals(method, DispatcherMethods.LoadMethodName, StringComparison.Ordinal)) yield break;
            await foreach (var sample in DispatcherMethods.LoadAsync(ext, jsonMessages, ct).ConfigureAwait(false))
            {
                yield return sample;
            }
            yield break;
        }

        if (RouterMethods.IsRouters(service))
        {
            if (!string.Equals(method, RouterMethods.RouteesMethodName, StringComparison.Ordinal)) yield break;
            await foreach (var report in RouterMethods.RouteesAsync(ext, extension, jsonMessages, ct).ConfigureAwait(false))
            {
                yield return report;
            }
            yield break;
        }

        if (LifecycleMethods.IsLifecycle(service))
        {
            if (!string.Equals(method, LifecycleMethods.EventsMethodName, StringComparison.Ordinal)) yield break;
            await foreach (var e in LifecycleMethods.EventsAsync(extension.Lifecycle, jsonMessages, ct).ConfigureAwait(false))
            {
                yield return e;
            }
            yield break;
        }

        if (string.Equals(method, ThroughputMethodName, StringComparison.Ordinal))
        {
            var (interval, top) = ReadThroughputRequest(jsonMessages);
            await foreach (var snapshot in StreamThroughputAsync(extension, interval, top, ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(snapshot, TapJson.Default.ThroughputSnapshot);
            }
            yield break;
        }

        if (OtherNodesOnly(ext, jsonMessages) is { } elsewhere)
        {
            yield return elsewhere;
            yield break;
        }

        var reader = extension.Subscribe(ReadMonitorRequest(jsonMessages), ReadPayloadFormat(jsonMessages), ReadTimings(jsonMessages), out var token);
        try
        {
            await foreach (var tap in reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(tap, TapJson.Default.TappedMessage);
            }
        }
        finally
        {
            extension.Unsubscribe(token);
        }
    }

    /// <summary>
    /// #140 — a recorded tap frame as the Tell (or Ask) that reproduces it,
    /// for a flow's Replay step; null for a frame that is not a message one
    /// of this system's actors received, or whose payload cannot be rebuilt.
    /// </summary>
    public BowireFrameSend? SendFor(string service, string method, string frameJson) =>
        AkkaFrameSend.For(service, method, frameJson);

    /// <summary>
    /// #139 — a stream as a subscription for a flow's stream expectation:
    /// for the actor tap, lifecycle events and the log the reader is
    /// registered with the actor system when this returns, so a message the
    /// flow's step causes is not missed. Other streams start at once.
    /// </summary>
    public Task<IBowireStreamSubscription> SubscribeAsync(
        string serverUrl, string service, string method, List<string> jsonMessages,
        Dictionary<string, string>? metadata = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        IAsyncEnumerable<string> Stream(CancellationToken life) =>
            InvokeStreamAsync(serverUrl, service, method, jsonMessages, false, metadata, life);
        if (_system is not ExtendedActorSystem ext || _contributions.Any(c => c.Offers(service)))
            return Task.FromResult(AkkaStreamSubscriptions.Pumped(Stream));
        return Task.FromResult(AkkaStreamSubscriptions.Open(
            ext, BowireAkkaExtensionProvider.Instance.Apply(ext), service, method, jsonMessages, Stream));
    }

    /// <summary>
    /// #142 — a tap request may name nodes, as the remote tap's does (a
    /// topology node's "Tap its actors" action). The embedded tap is this
    /// node's own: a request naming only other nodes gets one frame that says
    /// so, never this node's messages under another node's name. Null when
    /// the request names no node or names this one.
    /// </summary>
    internal static string? OtherNodesOnly(ExtendedActorSystem system, List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return null;
        List<string> nodes;
        try
        {
            using var doc = JsonDocument.Parse(body);
            if (doc.RootElement.ValueKind != JsonValueKind.Object) return null;
            nodes = RequestBody.Strings(doc.RootElement, "nodes");
        }
        catch (JsonException)
        {
            return null;
        }
        var self = system.Provider.DefaultAddress.ToString();
        if (nodes.Count == 0 || nodes.Contains(self, StringComparer.Ordinal)) return null;
        return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured,
            $"This tap shows {self}'s own actors; {string.Join(", ", nodes)} is another node. Tap it with the bowire CLI over the remote tap (Kuestenlogik.Bowire.Protocol.Akka.Remote).");
    }

    /// <summary>
    /// The filter a MonitorMessages request asks for, or null for everything
    /// (#31). A body that is not a JSON object asks for everything.
    /// </summary>
    internal static TapFilter? ReadMonitorRequest(List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return null;
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return null;
            var includeDead = !(root.TryGetProperty("includeDeadLetters", out var d) && d.ValueKind == JsonValueKind.False);
            var filter = new TapFilter(RequestBody.Strings(root, "paths"), RequestBody.Strings(root, "messageTypes"), includeDead);
            return filter.IsEmpty ? null : filter;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// One tell from the invoke pane (#32); with <c>replyTimeoutMs</c> it
    /// waits for the first reply, as an Ask.
    /// </summary>
    private async Task<InvokeResult> TellOnceAsync(List<string> jsonMessages, CancellationToken ct)
    {
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : "{}";
        if (_system is not ExtendedActorSystem ext)
            return Refused("No actor system is attached.");
        var extension = BowireAkkaExtensionProvider.Instance.Apply(ext);
        var (target, refusal) = TellGateway.Resolve(ext, extension.TellPolicy, body);
        if (target is null) return Refused(refusal!);

        var timeout = 0;
        try
        {
            using var doc = JsonDocument.Parse(body);
            if (doc.RootElement.TryGetProperty("replyTimeoutMs", out var t) && t.TryGetInt32(out var tv))
                timeout = Math.Clamp(tv, 0, 30_000);
        }
        catch (JsonException) { /* Resolve accepted it; nothing more to read */ }

        if (timeout == 0)
        {
            extension.AuditTell(target);
            target.Selection.Tell(target.Message, ActorRefs.NoSender);
            return Result(JsonSerializer.Serialize(new TellSent(true, target.Path), TellJson.Answers.TellSent), "OK");
        }

        // Waiting for the reply is an ask, paired in the tap like Tap/Ask's (#104).
        var asked = await AskGateway.AskAsync(ext, extension, target, timeout, ct).ConfigureAwait(false);
        return Result(JsonSerializer.Serialize(
            new TellAnswered(true, target.Path, asked.Reply, asked.TimedOut ? $"No reply within {timeout} ms." : null),
            TellJson.Answers.TellAnswered), "OK");

        InvokeResult Refused(string reason) => Result(JsonSerializer.Serialize(new TellRefusal(reason), TellJson.Answers.TellRefusal), "refused");

        InvokeResult Result(string response, string status) => new(
            Response: response,
            DurationMs: watch.ElapsedMilliseconds,
            Status: status,
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
    }

    /// <summary>
    /// One ask (#104): the message goes out under the Tell policy, and the
    /// answer is the reply or the timeout, with the round trip and the
    /// correlation the tap shows on both sides.
    /// </summary>
    private async Task<InvokeResult> AskOnceAsync(List<string> jsonMessages, CancellationToken ct)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : "{}";
        if (_system is not ExtendedActorSystem ext)
            return Answer(JsonSerializer.Serialize(new TellRefusal("No actor system is attached."), TellJson.Answers.TellRefusal), "refused", 0);
        var extension = BowireAkkaExtensionProvider.Instance.Apply(ext);
        var (target, refusal) = TellGateway.Resolve(ext, extension.TellPolicy, body);
        if (target is null)
            return Answer(JsonSerializer.Serialize(new TellRefusal(refusal!), TellJson.Answers.TellRefusal), "refused", 0);

        int timeout;
        using (var doc = JsonDocument.Parse(body)) timeout = AskGateway.Timeout(doc.RootElement, "timeoutMs");
        var answer = await AskGateway.AskAsync(ext, extension, target, timeout, ct).ConfigureAwait(false);
        return Answer(JsonSerializer.Serialize(answer, TellJson.Answers.AskAnswer), answer.TimedOut ? "Timeout" : "OK", (long)answer.RoundTripMs);

        static InvokeResult Answer(string response, string status, long ms) => new(
            Response: response,
            DurationMs: ms,
            Status: status,
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
    }

    /// <summary>Tap/Ask as the host's policy allows it: the same fields as Tell, a timeout instead of a channel.</summary>
    private static BowireMethodInfo AskMethod(TellPolicy policy, IReadOnlyList<(string Name, string Path)> targets) => new(
        Name: AskMethodName,
        FullName: $"{TapServiceName}/{AskMethodName}",
        ClientStreaming: false,
        ServerStreaming: false,
        InputType: new BowireMessageInfo("AskRequest", $"{TapServiceName}.AskRequest",
        [
            PathField(policy, targets),
            new BowireFieldInfo("messageType", 2, "enum", "required", IsMap: false, IsRepeated: false, MessageType: null,
                EnumValues: [.. policy.MessageTypes.Keys.Order(StringComparer.Ordinal).Select((name, i) => new BowireEnumValue(name, i))])
            {
                Required = true,
                Description = "The message type; the host lists which ones may be sent.",
            },
            new BowireFieldInfo("message", 3, "object", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
            {
                Description = "The message as JSON, deserialized into the chosen type.",
            },
            new BowireFieldInfo("timeoutMs", 4, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
            {
                Description = $"How long to wait for the reply (1-{AskGateway.MaxTimeoutMs}, default {AskGateway.DefaultTimeoutMs}).",
            },
        ]),
        OutputType: new BowireMessageInfo("AskAnswer", $"{TapServiceName}.AskAnswer", []),
        MethodType: "Unary")
    {
        Summary = "Send a message to an actor and wait for its reply: the reply or the timeout, the round trip, and the pair marked in the message stream.",
    };

    /// <summary>
    /// One tell from a type's own form (#105): the form's body is the path,
    /// the message and the reply timeout; the type is the method.
    /// </summary>
    private Task<InvokeResult> TellTypedAsync(string method, List<string> jsonMessages, CancellationToken ct)
    {
        var policy = _system is ExtendedActorSystem ext ? BowireAkkaExtensionProvider.Instance.Apply(ext).TellPolicy : null;
        var typeName = policy is null ? null : FormNames(policy).FirstOrDefault(n => n.Method == method).Type;
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : "{}";
        // The gateway decides as for any tell; an unknown method is an unknown type there.
        return TellOnceAsync([TellRequest(body, typeName ?? method)], ct);
    }

    /// <summary>A form's body as a Tap/Tell request: the same fields, and the type the form is for.</summary>
    internal static string TellRequest(string formBody, string messageType)
    {
        using var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteString("messageType", messageType);
            try
            {
                using var doc = JsonDocument.Parse(formBody);
                if (doc.RootElement.ValueKind == JsonValueKind.Object)
                {
                    foreach (var property in doc.RootElement.EnumerateObject())
                    {
                        if (property.NameEquals("messageType")) continue;
                        property.WriteTo(writer);
                    }
                }
            }
            catch (JsonException)
            {
                // Nothing to carry over: the gateway refuses a request without a path.
            }
            writer.WriteEndObject();
        }
        return System.Text.Encoding.UTF8.GetString(buffer.ToArray());
    }

    /// <summary>
    /// The method name of each allowed type in the Tell service: its own name,
    /// or its full name where two allowed types share one.
    /// </summary>
    internal static List<(string Method, string Type)> FormNames(TellPolicy policy) =>
        [.. policy.MessageTypes
            .GroupBy(t => MessageForm.TypeName(t.Value), StringComparer.Ordinal)
            .SelectMany(g => g.Count() == 1
                ? [(g.Key, g.Single().Key)]
                : g.Select(t => (t.Key, t.Key)))
            .OrderBy(t => t.Item1, StringComparer.Ordinal)];

    /// <summary>The Tell service's methods: one unary method per allowed type, its form built from the type's JSON type info.</summary>
    private static List<BowireMethodInfo> TellFormMethods(TellPolicy policy, IReadOnlyList<(string Name, string Path)> targets) =>
        [.. FormNames(policy).Select(n => TypedTellMethod(policy, targets, n.Method, n.Type))];

    /// <summary>
    /// The path field of the Tell forms: the policy's patterns, and the actors
    /// the host named (#162, Akka.Hosting's <c>ActorRegistry</c>) that the
    /// policy lets a tell reach, the first of them as the example.
    /// </summary>
    internal static BowireFieldInfo PathField(TellPolicy policy, IReadOnlyList<(string Name, string Path)> targets) =>
        new("path", 1, "string", "required", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
        {
            Required = true,
            Description = targets.Count == 0
                ? $"A concrete actor path, e.g. /user/dock-1. Allowed: {string.Join(", ", policy.Paths)}."
                : $"A concrete actor path, e.g. /user/dock-1. Allowed: {string.Join(", ", policy.Paths)}. Named by the host: {string.Join(", ", targets.Select(t => $"{t.Name} = {t.Path}"))}.",
            Example = targets.Count == 0 ? null : targets[0].Path,
        };

    private static BowireMethodInfo TypedTellMethod(TellPolicy policy, IReadOnlyList<(string Name, string Path)> targets, string method, string type) => new(
        Name: method,
        FullName: $"{TellServiceName}/{method}",
        ClientStreaming: false,
        ServerStreaming: false,
        InputType: new BowireMessageInfo($"Tell{MessageForm.TypeName(policy.MessageTypes[type])}", $"{TellServiceName}.{method}",
        [
            PathField(policy, targets),
            new BowireFieldInfo("message", 2, "message", "optional", IsMap: false, IsRepeated: false,
                MessageType: MessageForm.Of(policy.TypeInfo(type)), EnumValues: null)
            {
                Description = $"The {type} to send.",
            },
            new BowireFieldInfo("replyTimeoutMs", 3, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
            {
                Description = "Wait this long for a reply (0-30000, default 0 = don't wait).",
            },
        ]),
        OutputType: new BowireMessageInfo("TellReply", $"{TapServiceName}.TellReply", []),
        MethodType: "Unary")
    {
        Summary = $"Send a {type} to an actor the host allows; with replyTimeoutMs, wait for its reply.",
    };

    /// <summary>The message types the tap has seen, read-only (#105).</summary>
    private static BowireMethodInfo TypesMethod() => new(
        Name: TypesMethodName,
        FullName: $"{TapServiceName}/{TypesMethodName}",
        ClientStreaming: false,
        ServerStreaming: false,
        InputType: new BowireMessageInfo("TypesRequest", $"{TapServiceName}.TypesRequest", []),
        OutputType: new BowireMessageInfo("ObservedType", $"{TapServiceName}.ObservedType", []),
        MethodType: "Unary")
    {
        Summary = "The message types the tap has seen while someone watched, how often, and whether Tell allows each.",
    };

    /// <summary>
    /// The Tell method as the host's policy allows it: the message types to
    /// choose from, the path patterns in the description.
    /// </summary>
    private static BowireMethodInfo TellMethod(TellPolicy policy, IReadOnlyList<(string Name, string Path)> targets) => new(
        Name: TellMethodName,
        FullName: $"{TapServiceName}/{TellMethodName}",
        ClientStreaming: true,
        ServerStreaming: true,
        InputType: new BowireMessageInfo("TellRequest", $"{TapServiceName}.TellRequest",
        [
            PathField(policy, targets),
            new BowireFieldInfo("messageType", 2, "enum", "required", IsMap: false, IsRepeated: false, MessageType: null,
                EnumValues: [.. policy.MessageTypes.Keys.Order(StringComparer.Ordinal).Select((name, i) => new BowireEnumValue(name, i))])
            {
                Required = true,
                Description = "The message type; the host lists which ones may be sent.",
            },
            new BowireFieldInfo("message", 3, "object", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
            {
                Description = "The message as JSON, deserialized into the chosen type.",
            },
            new BowireFieldInfo("replyTimeoutMs", 4, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
            {
                Description = "Invoke pane only: wait this long for a reply (0-30000, default 0 = don't wait).",
            },
        ]),
        OutputType: new BowireMessageInfo("TellReply", $"{TapServiceName}.TellReply", []),
        MethodType: "Duplex")
    {
        Summary = "Send a message to an actor; replies come back here. Allowed actors and types are set by the host.",
    };

    /// <summary>The name a payload format goes by in a request.</summary>
    internal static string PayloadFormatName(PayloadFormat format) => format switch
    {
        PayloadFormat.Auto => "auto",
        PayloadFormat.Properties => "properties",
        PayloadFormat.Fields => "fields",
        PayloadFormat.Akka => "akka",
        _ => "none",
    };

    /// <summary>
    /// The structured payload a MonitorMessages request asks for (#30), by
    /// name or number; anything not understood means none.
    /// </summary>
    internal static PayloadFormat ReadPayloadFormat(List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return PayloadFormat.None;
        try
        {
            using var doc = JsonDocument.Parse(body);
            if (doc.RootElement.ValueKind != JsonValueKind.Object
                || !doc.RootElement.TryGetProperty("payloadFormat", out var f)) return PayloadFormat.None;
            if (f.ValueKind == JsonValueKind.String
                && Enum.TryParse<PayloadFormat>(f.GetString(), ignoreCase: true, out var named)
                && Enum.IsDefined(named)
                && !int.TryParse(f.GetString(), out _))
                return named;
            if (f.ValueKind == JsonValueKind.Number && f.TryGetInt32(out var n) && Enum.IsDefined((PayloadFormat)n))
                return (PayloadFormat)n;
            return PayloadFormat.None;
        }
        catch (JsonException)
        {
            return PayloadFormat.None;
        }
    }

    /// <summary>Whether a MonitorMessages request asks for a processed event per message (#103).</summary>
    internal static bool ReadTimings(List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return false;
        try
        {
            using var doc = JsonDocument.Parse(body);
            return doc.RootElement.ValueKind == JsonValueKind.Object
                && doc.RootElement.TryGetProperty("timings", out var t)
                && t.ValueKind == JsonValueKind.True;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <summary>Path prefix, head size and filter from the request body; bad values fall back to the defaults.</summary>
    internal static (string? Path, int Head, bool NonEmptyOnly) ReadMailboxesRequest(List<string> jsonMessages)
    {
        string? path = null;
        var head = DefaultHead;
        var nonEmptyOnly = false;
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (!string.IsNullOrWhiteSpace(body))
        {
            try
            {
                using var doc = JsonDocument.Parse(body);
                var root = doc.RootElement;
                if (root.ValueKind == JsonValueKind.Object)
                {
                    if (root.TryGetProperty("path", out var p) && p.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(p.GetString()))
                        path = p.GetString();
                    if (root.TryGetProperty("head", out var h) && h.TryGetInt32(out var hv))
                        head = Math.Clamp(hv, 0, MaxHead);
                    if (root.TryGetProperty("nonEmptyOnly", out var n) && n.ValueKind is JsonValueKind.True or JsonValueKind.False)
                        nonEmptyOnly = n.GetBoolean();
                }
            }
            catch (JsonException)
            {
                // A body that is not JSON asks for nothing in particular.
            }
        }
        return (path, head, nonEmptyOnly);
    }

    /// <summary>
    /// Interval and top-N from the request body; out-of-range or missing
    /// values fall back to the defaults rather than failing the stream.
    /// </summary>
    internal static (TimeSpan Interval, int Top) ReadThroughputRequest(List<string> jsonMessages)
    {
        var intervalMs = DefaultIntervalMs;
        var top = DefaultTop;
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (!string.IsNullOrWhiteSpace(body))
        {
            try
            {
                using var doc = JsonDocument.Parse(body);
                if (doc.RootElement.ValueKind == JsonValueKind.Object)
                {
                    if (doc.RootElement.TryGetProperty("intervalMs", out var i) && i.TryGetInt32(out var iv))
                        intervalMs = Math.Clamp(iv, 100, 60_000);
                    if (doc.RootElement.TryGetProperty("top", out var t) && t.TryGetInt32(out var tv) && tv >= 0)
                        top = tv;
                }
            }
            catch (JsonException)
            {
                // A body that is not JSON asks for nothing in particular.
            }
        }
        return (TimeSpan.FromMilliseconds(intervalMs), top);
    }

    /// <summary>
    /// One <see cref="ThroughputSnapshot"/> per interval until cancelled —
    /// also when nothing happened, so a quiet system still shows a live
    /// stream rather than one that looks stuck.
    /// </summary>
    internal static async IAsyncEnumerable<ThroughputSnapshot> StreamThroughputAsync(
        BowireAkkaExtension extension, TimeSpan interval, int top,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var counter = extension.StartCounting();
        try
        {
            var clock = System.Diagnostics.Stopwatch.StartNew();
            using var timer = new PeriodicTimer(interval);
            while (true)
            {
                try
                {
                    if (!await timer.WaitForNextTickAsync(ct).ConfigureAwait(false)) yield break;
                }
                catch (OperationCanceledException) { yield break; }

                // Measured, not assumed: a timer tick is late under load, and
                // per-second figures from the nominal interval would be off by
                // exactly that.
                var seconds = clock.Elapsed.TotalSeconds;
                clock.Restart();
                var actors = counter.DrainWithTimings(seconds)
                    .OrderByDescending(a => a.Messages)
                    .ThenByDescending(a => a.Handled ?? 0)
                    .ThenBy(a => a.Path, StringComparer.Ordinal);
                yield return new ThroughputSnapshot(
                    DateTime.UtcNow, seconds,
                    [.. top > 0 ? actors.Take(top) : actors]);
            }
        }
        finally
        {
            extension.StopCounting(counter);
        }
    }

    /// <inheritdoc />
    public Task<IBowireChannel?> OpenChannelAsync(
        string serverUrl, string service, string method,
        bool showInternalServices, Dictionary<string, string>? metadata = null,
        CancellationToken ct = default)
    {
        // Only Tell is a channel, and only where the host allows it (#32).
        if (!string.Equals(method, TellMethodName, StringComparison.Ordinal)
            || _system is not ExtendedActorSystem ext
            || BowireAkkaExtensionProvider.Instance.Apply(ext).TellPolicy is null)
        {
            return Task.FromResult<IBowireChannel?>(null);
        }
        return Task.FromResult<IBowireChannel?>(new BowireTellChannel(ext, BowireAkkaExtensionProvider.Instance.Apply(ext), metadata));
    }
}
