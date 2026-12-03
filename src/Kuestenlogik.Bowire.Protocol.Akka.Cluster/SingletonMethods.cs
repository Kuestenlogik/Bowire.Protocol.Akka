// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// The <c>Singletons</c> service (#116): <c>Where</c>, the singleton managers
/// this node runs and the node each singleton runs on right now, asked of
/// every member with Identify; <c>Events</c>, a singleton starting and
/// stopping on this node — a handover seen from here — from the actor
/// telemetry.
/// </summary>
internal static class SingletonMethods
{
    internal const string ServiceName = "Singletons";
    internal const string WhereMethodName = "Where";
    internal const string EventsMethodName = "Events";

    private const string ManagerType = "Akka.Cluster.Tools.Singleton.ClusterSingletonManager";
    private static readonly TimeSpan IdentifyTimeout = TimeSpan.FromSeconds(3);

    internal static bool IsSingletons(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: WhereMethodName,
                FullName: $"{ServiceName}/{WhereMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("WhereRequest", $"{ServiceName}.WhereRequest", []),
                OutputType: new BowireMessageInfo("Singletons", $"{ServiceName}.Singletons", []),
                MethodType: "Unary")
            {
                Summary = "The cluster singleton managers this node runs, and on which node each singleton runs right now, asked of every member.",
            },
            new BowireMethodInfo(
                Name: EventsMethodName,
                FullName: $"{ServiceName}/{EventsMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("SingletonEventsRequest", $"{ServiceName}.SingletonEventsRequest", []),
                OutputType: new BowireMessageInfo("SingletonEvent", $"{ServiceName}.SingletonEvent", []),
                MethodType: "ServerStreaming")
            {
                Summary = "A singleton starting or stopping on this node, as a handover takes it over or away. Needs akka.actor.telemetry.enabled = on.",
            },
        ]);

    /// <summary>The paths of the singleton managers in this node's /user tree, a few levels deep.</summary>
    internal static List<string> Managers(ExtendedActorSystem system)
    {
        var tree = BowireAkkaExtensionProvider.Instance.Apply(system).Tree;
        var found = new List<string>();
        var queue = new Queue<(string Path, int Depth)>([("/user", 0)]);
        while (queue.Count > 0)
        {
            var (path, depth) = queue.Dequeue();
            string? token = null;
            do
            {
                var page = tree.Children(path, ActorTree.MaxPageSize, token);
                foreach (var node in page.Nodes)
                {
                    if (string.Equals(node.ActorType, ManagerType, StringComparison.Ordinal)) found.Add(node.Path);
                    else if (node.Children > 0 && depth < 3) queue.Enqueue((node.Path, depth + 1));
                }
                token = page.NextPageToken;
            }
            while (token is not null);
        }
        return found;
    }

    internal static async Task<InvokeResult> WhereAsync(ActorSystem system, CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system) || system is not ExtendedActorSystem ext)
            return Answer(BowireStreamErrorKinds.NotConfigured, new JsonObject { ["reason"] = ClusterMethods.UnavailableReason });
        var members = global::Akka.Cluster.Cluster.Get(system).State.Members
            .Where(m => m.Status == MemberStatus.Up || m.Status == MemberStatus.Leaving)
            .Select(m => m.Address)
            .ToList();
        var answer = new JsonArray();
        foreach (var manager in Managers(ext).Order(StringComparer.Ordinal))
        {
            // Every member is asked whether its manager has the singleton
            // child: an answer per member, not a guess from member age.
            var asks = members.Select(async address =>
            {
                var selection = system.ActorSelection($"{address}{manager}/singleton");
                var identity = await selection.Ask<ActorIdentity>(new Identify(manager), IdentifyTimeout, ct).ConfigureAwait(false);
                return identity.Subject is null ? null : address.ToString();
            });
            var running = (await Task.WhenAll(asks).ConfigureAwait(false)).Where(a => a is not null).ToList();
            answer.Add(new JsonObject
            {
                ["manager"] = manager,
                ["runsOn"] = running.Count == 1 ? running[0] : null,
                // More than one would be the split brain the resolver exists for.
                ["runsOnAll"] = new JsonArray([.. running.Select(a => (JsonNode)JsonValue.Create(a!)!)]),
            });
        }
        return Answer("OK", answer, new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["managers"] = answer.Count.ToString(CultureInfo.InvariantCulture),
        });
    }

    internal static async IAsyncEnumerable<string> EventsAsync(ActorSystem system, [EnumeratorCancellation] CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system) || system is not ExtendedActorSystem ext)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
            yield break;
        }
        var tracker = BowireAkkaExtensionProvider.Instance.Apply(ext).Lifecycle;
        var reader = tracker.Subscribe(new LifecycleFilter(paths: ["*/singleton"]), out var token);
        if (reader is null)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, LifecycleTracker.UnavailableReason);
            yield break;
        }
        var self = global::Akka.Cluster.Cluster.Get(system).SelfAddress.ToString();
        try
        {
            await foreach (var e in reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                var kind = e.Kind switch
                {
                    LifecycleKinds.Started => "singleton-started",
                    LifecycleKinds.Stopped => "singleton-stopped",
                    LifecycleKinds.Restarted => "singleton-restarted",
                    _ => null,
                };
                if (kind is null) continue;
                // The manager is the singleton's parent; only a manager's
                // child counts, not any actor named "singleton".
                var manager = ManagerPathOf(e.Path);
                if (manager is null || !Managers(ext).Contains(manager)) continue;
                yield return new JsonObject
                {
                    ["kind"] = kind,
                    ["manager"] = manager,
                    ["node"] = self,
                    ["at"] = e.Timestamp.ToString("O", CultureInfo.InvariantCulture),
                }.ToJsonString();
            }
        }
        finally
        {
            tracker.Unsubscribe(token);
        }
    }

    // akka://Sys/user/harbor-master/singleton -> /user/harbor-master
    private static string? ManagerPathOf(string fullPath)
    {
        var at = fullPath.IndexOf("/user/", StringComparison.Ordinal);
        if (at < 0 || !fullPath.EndsWith("/singleton", StringComparison.Ordinal)) return null;
        return fullPath[at..^"/singleton".Length];
    }

    private static InvokeResult Answer(string status, JsonNode body, Dictionary<string, string>? metadata = null) => new(
        Response: body.ToJsonString(),
        DurationMs: 0,
        Status: status,
        Metadata: metadata ?? new Dictionary<string, string>(StringComparer.Ordinal));
}

/// <summary>
/// The <c>SplitBrain</c> service (#116): <c>Strategy</c>, how the downing
/// provider is configured; <c>Events</c>, members becoming unreachable,
/// downed and removed, with the resolver's own decisions from its log.
/// </summary>
internal static class SplitBrainMethods
{
    internal const string ServiceName = "SplitBrain";
    internal const string StrategyMethodName = "Strategy";
    internal const string EventsMethodName = "Events";

    internal static bool IsSplitBrain(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: StrategyMethodName,
                FullName: $"{ServiceName}/{StrategyMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("StrategyRequest", $"{ServiceName}.StrategyRequest", []),
                OutputType: new BowireMessageInfo("DowningStrategy", $"{ServiceName}.DowningStrategy", []),
                MethodType: "Unary")
            {
                Summary = "The downing provider and, for the Split Brain Resolver, its active strategy, stable-after and the strategy's settings.",
            },
            new BowireMethodInfo(
                Name: EventsMethodName,
                FullName: $"{ServiceName}/{EventsMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("SplitBrainEventsRequest", $"{ServiceName}.SplitBrainEventsRequest", []),
                OutputType: new BowireMessageInfo("SplitBrainEvent", $"{ServiceName}.SplitBrainEvent", []),
                MethodType: "ServerStreaming")
            {
                Summary = "Members becoming unreachable and reachable, being downed and removed, and the resolver's decisions as it logs them (which side it keeps, whom it downs, why) on the node that takes them, the leader among the reachable nodes.",
            },
        ]);

    internal static InvokeResult Strategy(ActorSystem system)
    {
        var config = system.Settings.Config;
        var provider = config.GetString("akka.cluster.downing-provider-class", "");
        var answer = new JsonObject { ["downingProvider"] = string.IsNullOrEmpty(provider) ? null : provider };
        if (provider.Contains("SplitBrainResolver", StringComparison.Ordinal) && config.HasPath("akka.cluster.split-brain-resolver"))
        {
            var sbr = config.GetConfig("akka.cluster.split-brain-resolver");
            var active = sbr.GetString("active-strategy", "");
            answer["activeStrategy"] = active;
            answer["stableAfter"] = sbr.GetTimeSpan("stable-after", null, allowInfinite: false).ToString("c", CultureInfo.InvariantCulture);
            answer["downAllWhenUnstable"] = sbr.GetString("down-all-when-unstable", "");
            if (!string.IsNullOrEmpty(active) && sbr.HasPath(active))
            {
                var settings = new JsonObject();
                foreach (var (key, value) in sbr.GetConfig(active).AsEnumerable())
                    settings[key] = value.GetString();
                answer["settings"] = settings;
            }
        }
        return new InvokeResult(Response: answer.ToJsonString(), DurationMs: 0, Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
    }

    internal static async IAsyncEnumerable<string> EventsAsync(ActorSystem system, [EnumeratorCancellation] CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system) || system is not ExtendedActorSystem ext)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
            yield break;
        }
        var channel = Channel.CreateUnbounded<string>(new UnboundedChannelOptions { SingleReader = true });

        // The facts: membership and reachability changes, from now on.
        var memberEvents = Channel.CreateUnbounded<ClusterEventFrame>(new UnboundedChannelOptions { SingleReader = true });
        var cluster = global::Akka.Cluster.Cluster.Get(system);
        var forwarder = system.ActorOf(Props.Create(() => new ClusterEventForwarder(memberEvents.Writer, new HashSet<string>(StringComparer.Ordinal))));
        cluster.Subscribe(forwarder, ClusterEvent.SubscriptionInitialStateMode.InitialStateAsSnapshot,
            typeof(ClusterEvent.IMemberEvent), typeof(ClusterEvent.IReachabilityEvent));

        // The reasons: the resolver's log lines.
        var log = BowireAkkaExtensionProvider.Instance.Apply(ext).Log;
        var logReader = log.Subscribe(new LogFilter(global::Akka.Event.LogLevel.InfoLevel), out var logToken);

        using var pumps = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var memberPump = Task.Run(async () =>
        {
            await foreach (var e in memberEvents.Reader.ReadAllAsync(pumps.Token).ConfigureAwait(false))
            {
                if (e.Kind is "unreachable" or "reachable" or "downed" or "removed" or "exited")
                    channel.Writer.TryWrite(new JsonObject
                    {
                        ["source"] = "cluster", ["kind"] = e.Kind, ["member"] = e.Member?.Address, ["at"] = e.At,
                    }.ToJsonString());
            }
        }, pumps.Token);
        var logPump = Task.Run(async () =>
        {
            await foreach (var entry in logReader.ReadAllAsync(pumps.Token).ConfigureAwait(false))
            {
                if (!IsResolver(entry)) continue;
                channel.Writer.TryWrite(new JsonObject
                {
                    ["source"] = "resolver", ["kind"] = "decision", ["level"] = entry.Level, ["message"] = entry.Message,
                    ["at"] = entry.Timestamp.ToString("O", CultureInfo.InvariantCulture),
                }.ToJsonString());
            }
        }, pumps.Token);

        try
        {
            await foreach (var frame in channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                yield return frame;
            }
        }
        finally
        {
            await pumps.CancelAsync().ConfigureAwait(false);
            try { await Task.WhenAll(memberPump, logPump).ConfigureAwait(false); } catch (OperationCanceledException) { }
            log.Unsubscribe(logToken);
            cluster.Unsubscribe(forwarder);
            system.Stop(forwarder);
        }
    }

    // The resolver logs from the downing provider's actor; its class names it.
    private static bool IsResolver(LogEntry entry) =>
        (entry.LogClass?.Contains("SplitBrainResolver", StringComparison.Ordinal) ?? false)
        || entry.Source.Contains("downingProvider", StringComparison.Ordinal)
        || entry.Message.StartsWith("SBR ", StringComparison.Ordinal);
}
