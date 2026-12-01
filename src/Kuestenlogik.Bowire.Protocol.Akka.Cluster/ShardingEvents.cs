// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster.Tools.PublishSubscribe;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// <c>Sharding/Events</c> (#128): shards being allocated, rebalanced and
/// handed off, from two sources. The coordinator's decisions, where the host
/// wrapped its allocation strategy with <see cref="BowireShardAllocation.Observe"/>,
/// reach every node over PubSub. Without the wrapper, this node's shards
/// starting and stopping, from the actor telemetry the lifecycle view already
/// uses.
/// </summary>
internal static class ShardingEvents
{
    internal const string MethodName = "Events";

    internal const string WrapHint =
        "Only this node's shards starting and stopping: for the coordinator's allocations and rebalances on every node, start sharding with BowireShardAllocation.Observe(system, typeName, strategy).";

    internal const string UnavailableReason =
        "No source for sharding events: start sharding with BowireShardAllocation.Observe(system, typeName, strategy), or set akka.actor.telemetry.enabled = on for this node's shards starting and stopping.";

    private const string ShardingPath = "/system/sharding/";

    internal static BowireMethodInfo Method() => new(
        Name: MethodName,
        FullName: $"{ShardingMethods.ServiceName}/{MethodName}",
        ClientStreaming: false,
        ServerStreaming: true,
        InputType: new BowireMessageInfo("ShardingEventsRequest", $"{ShardingMethods.ServiceName}.ShardingEventsRequest",
        [
            new BowireFieldInfo("typeNames", 1, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
            {
                Description = "Only these entity types; none for all.",
            },
        ]),
        OutputType: new BowireMessageInfo("ShardingEvent", $"{ShardingMethods.ServiceName}.ShardingEvent", []),
        MethodType: "ServerStreaming")
    {
        Summary = "Shards allocated, rebalanced and handed off as the coordinator decides (with BowireShardAllocation.Observe), and this node's shards starting and stopping (with actor telemetry).",
    };

    internal static async IAsyncEnumerable<string> StreamAsync(
        ActorSystem system, IReadOnlyList<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system) || system is not ExtendedActorSystem ext)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
            yield break;
        }
        var typeNames = ReadTypeNames(jsonMessages);
        bool Wanted(string type) => typeNames.Count == 0 || typeNames.Contains(type);
        var self = global::Akka.Cluster.Cluster.Get(system).SelfAddress.ToString();
        var channel = Channel.CreateUnbounded<ShardingEventFrame>(new UnboundedChannelOptions { SingleReader = true });
        var observed = BowireShardAllocation.ObservedTypes(system).Count > 0;

        // Source B: this node's shard actors, from the actor telemetry.
        var tracker = BowireAkkaExtensionProvider.Instance.Apply(ext).Lifecycle;
        var lifecycle = tracker.Subscribe(new LifecycleFilter(paths: ["*" + ShardingPath + "*"]), out var token);

        if (!observed && lifecycle is null)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, UnavailableReason);
            yield break;
        }

        // Source A: the coordinator's decisions, over PubSub.
        IActorRef? subscriber = null;
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var mediator = DistributedPubSub.Get(system).Mediator;
        if (observed)
        {
            subscriber = system.ActorOf(Props.Create(() => new CoordinatorEventsSubscriber(channel.Writer, subscribed)));
            mediator.Tell(new Subscribe(BowireShardAllocation.Topic, subscriber), subscriber);
        }
        else
        {
            subscribed.TrySetResult();
            channel.Writer.TryWrite(new ShardingEventFrame("node", "notice", null, null, null, null, self, WrapHint, Now()));
        }

        using var pumpCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var pump = lifecycle is null ? Task.CompletedTask : PumpLifecycleAsync(system, lifecycle, channel.Writer, self, pumpCts.Token);
        try
        {
            await subscribed.Task.WaitAsync(TimeSpan.FromSeconds(10), ct).ConfigureAwait(false);
            await foreach (var frame in channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                if (frame.TypeName is { } type && !Wanted(type)) continue;
                yield return JsonSerializer.Serialize(frame, ShardingEventsJson.Default.ShardingEventFrame);
            }
        }
        finally
        {
            await pumpCts.CancelAsync().ConfigureAwait(false);
            try { await pump.ConfigureAwait(false); } catch (OperationCanceledException) { }
            if (lifecycle is not null) tracker.Unsubscribe(token);
            if (subscriber is not null)
            {
                mediator.Tell(new Unsubscribe(BowireShardAllocation.Topic, subscriber));
                system.Stop(subscriber);
            }
        }
    }

    // A shard actor is /system/sharding/<type>/<shard>; its entities are a
    // level below and are not shards. The coordinator's singleton has the
    // same shape (/system/sharding/<type>Coordinator/singleton): only the
    // entity types this node runs sharding for count.
    private static async Task PumpLifecycleAsync(ActorSystem system, ChannelReader<LifecycleEvent> reader, ChannelWriter<ShardingEventFrame> writer, string self, CancellationToken ct)
    {
        var sharding = global::Akka.Cluster.Sharding.ClusterSharding.Get(system);
        await foreach (var e in reader.ReadAllAsync(ct).ConfigureAwait(false))
        {
            var at = e.Path.IndexOf(ShardingPath, StringComparison.Ordinal);
            if (at < 0) continue;
            var parts = e.Path[(at + ShardingPath.Length)..].Split('/');
            if (parts.Length != 2 || !sharding.ShardTypeNames.Contains(Uri.UnescapeDataString(parts[0]))) continue;
            var kind = e.Kind switch
            {
                LifecycleKinds.Started => "shard-started",
                LifecycleKinds.Stopped => "shard-stopped",
                LifecycleKinds.Restarted => "shard-restarted",
                _ => null,
            };
            if (kind is null) continue;
            writer.TryWrite(new ShardingEventFrame("node", kind, Uri.UnescapeDataString(parts[0]), Uri.UnescapeDataString(parts[1]),
                null, null, self, null, e.Timestamp.ToString("O", CultureInfo.InvariantCulture)));
        }
    }

    private static HashSet<string> ReadTypeNames(IReadOnlyList<string> jsonMessages)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        try
        {
            using var doc = JsonDocument.Parse(jsonMessages is { Count: > 0 } && !string.IsNullOrWhiteSpace(jsonMessages[0]) ? jsonMessages[0] : "{}");
            if (doc.RootElement.ValueKind == JsonValueKind.Object)
                foreach (var n in RequestBody.Strings(doc.RootElement, "typeNames")) names.Add(n);
        }
        catch (JsonException)
        {
            // A body that is not JSON asks for everything.
        }
        return names;
    }

    private static string Now() => DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture);
}

/// <summary>The coordinator's events from the PubSub topic, into one stream.</summary>
internal sealed class CoordinatorEventsSubscriber : ReceiveActor
{
    public CoordinatorEventsSubscriber(ChannelWriter<ShardingEventFrame> writer, TaskCompletionSource subscribed)
    {
        Receive<SubscribeAck>(_ => subscribed.TrySetResult());
        Receive<UnsubscribeAck>(_ => { });
        Receive<BowireShardingEvent>(e => writer.TryWrite(new ShardingEventFrame(
            "coordinator", e.Kind, e.TypeName, e.ShardId, e.From, e.To, e.Coordinator, null, e.At)));
    }
}

/// <summary>One frame of <c>Sharding/Events</c>.</summary>
/// <param name="Source"><c>coordinator</c> for its decisions, <c>node</c> for this node's shards.</param>
/// <param name="Kind">allocated, rebalance-started, handed-off; shard-started, shard-stopped, shard-restarted; notice.</param>
/// <param name="TypeName">The entity type.</param>
/// <param name="ShardId">The shard.</param>
/// <param name="From">The node a rebalanced shard leaves.</param>
/// <param name="To">The node a shard is allocated to.</param>
/// <param name="Node">The coordinator's node for its decisions, this node for its shards.</param>
/// <param name="Message">A notice's text.</param>
/// <param name="At">When, ISO 8601 UTC.</param>
internal sealed record ShardingEventFrame(string Source, string Kind, string? TypeName, string? ShardId, string? From, string? To, string Node, string? Message, string At);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(ShardingEventFrame))]
internal sealed partial class ShardingEventsJson : JsonSerializerContext;
