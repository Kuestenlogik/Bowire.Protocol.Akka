// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Cluster.Tools.PublishSubscribe;
using Akka.Configuration;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>
/// #128 — Sharding/Events from both sources: the coordinator's allocations
/// and rebalances through the observed allocation strategy, and this node's
/// shards starting and stopping through actor telemetry. Every wait is an
/// event arriving on the stream, or an answer of the actor it depends on.
/// </summary>
public sealed class ShardingEventsTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _nodes = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes) await node.Terminate();
    }

    private async Task<ActorSystem> Node(bool observe, bool telemetry, ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            akka.actor.telemetry.enabled = {{(telemetry ? "on" : "off")}}
            akka.cluster.sharding {
              rebalance-interval = 500ms
              least-shard-allocation-strategy { rebalance-absolute-limit = 20, rebalance-relative-limit = 1.0 }
            }
            """).WithFallback(ClusterSharding.DefaultConfig()).WithFallback(DistributedPubSub.DefaultConfig());
        var system = ActorSystem.Create("Moves", config);
        _nodes.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        var sharding = ClusterSharding.Get(system);
        var settings = ClusterShardingSettings.Create(system);
        var strategy = sharding.DefaultShardAllocationStrategy(settings);
        if (observe) strategy = BowireShardAllocation.Observe(system, "orders", strategy);
        await sharding.StartAsync("orders", entityId => Props.Create(() => new OrderEntity(entityId)),
            settings, new EnvelopeExtractor(), strategy, PoisonPill.Instance);
        return system;
    }

    private static async Task CreateEntities(ActorSystem system, int count)
    {
        var region = ClusterSharding.Get(system).ShardRegion("orders");
        for (var i = 0; i < count; i++)
            await region.Ask<string>(new ShardingEnvelope($"o-{i}", new Ping("hello")), TimeSpan.FromSeconds(20), Ct);
    }

    private readonly List<string> _seen = [];

    private async Task<JsonElement> Until(IAsyncEnumerator<string> frames, Func<JsonElement, bool> match)
    {
        while (true)
        {
            bool moved;
            try { moved = await frames.MoveNextAsync(); }
            catch (OperationCanceledException) { Assert.Fail("cancelled; frames so far: " + string.Join(" | ", _seen)); throw; }
            Assert.True(moved, "the stream ended");
            _seen.Add(frames.Current);
            var frame = JsonDocument.Parse(frames.Current).RootElement;
            if (match(frame)) return frame;
        }
    }

    private static bool Is(JsonElement f, string kind) => f.GetProperty("kind").GetString() == kind;

    [Fact]
    public async Task The_Coordinators_Allocations_And_A_Rebalance_To_A_New_Node_Are_Events()
    {
        var a = await Node(observe: true, telemetry: false);
        var self = AkkaCluster.Get(a).SelfAddress.ToString();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(90));
        await using var frames = ShardingEvents.StreamAsync(a, ["""{ "typeNames": ["orders"] }"""], cts.Token).GetAsyncEnumerator(cts.Token);
        var first = frames.MoveNextAsync().AsTask();
        // The stream told the mediator to subscribe before MoveNextAsync
        // returned; the mediator answers in order, so after this answer the
        // subscription is in.
        await DistributedPubSub.Get(a).Mediator.Ask<CurrentTopics>(GetTopics.Instance, TimeSpan.FromSeconds(10), Ct);

        await CreateEntities(a, 20);
        Assert.True(await first);
        var allocated = JsonDocument.Parse(frames.Current).RootElement;
        Assert.Equal("coordinator", allocated.GetProperty("source").GetString());
        Assert.Equal("allocated", allocated.GetProperty("kind").GetString());
        Assert.Equal(self, allocated.GetProperty("to").GetString());

        var b = await Node(observe: true, telemetry: false, seed: a);
        var bAddress = AkkaCluster.Get(b).SelfAddress.ToString();

        var started = await Until(frames, f => Is(f, "rebalance-started"));
        Assert.Equal(self, started.GetProperty("from").GetString());
        var shard = started.GetProperty("shardId").GetString();
        // The handoff ends, then the shard is allocated again: on the new node.
        await Until(frames, f => Is(f, "handed-off") && f.GetProperty("shardId").GetString() == shard);
        var moved = await Until(frames, f => Is(f, "allocated") && f.GetProperty("shardId").GetString() == shard);
        Assert.Equal(self, moved.GetProperty("from").GetString());
        Assert.Equal(bAddress, moved.GetProperty("to").GetString());
    }

    [Fact]
    public async Task Without_The_Wrapper_The_Nodes_Own_Shards_Starting_Are_Events_After_A_Notice()
    {
        var a = await Node(observe: false, telemetry: true);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(60));
        await using var frames = ShardingEvents.StreamAsync(a, [], cts.Token).GetAsyncEnumerator(cts.Token);

        var notice = await Until(frames, _ => true);
        Assert.Equal("notice", notice.GetProperty("kind").GetString());
        Assert.Contains("BowireShardAllocation.Observe", notice.GetProperty("message").GetString(), StringComparison.Ordinal);

        await CreateEntities(a, 1);
        var started = await Until(frames, f => Is(f, "shard-started"));
        Assert.Equal("node", started.GetProperty("source").GetString());
        Assert.Equal("orders", started.GetProperty("typeName").GetString());
        Assert.Equal(AkkaCluster.Get(a).SelfAddress.ToString(), started.GetProperty("node").GetString());
    }

    [Fact]
    public async Task Without_Either_Source_The_Stream_Says_What_To_Turn_On()
    {
        var a = await Node(observe: false, telemetry: false);

        var frame = Assert.Single(await ShardingEvents.StreamAsync(a, [], Ct).ToListAsync(Ct));

        Assert.Contains("BowireShardAllocation.Observe", frame, StringComparison.Ordinal);
        Assert.Contains("akka.actor.telemetry.enabled = on", frame, StringComparison.Ordinal);
    }
}
