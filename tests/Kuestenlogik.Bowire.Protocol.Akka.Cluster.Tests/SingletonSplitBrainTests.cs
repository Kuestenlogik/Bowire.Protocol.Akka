// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Cluster.Tools.Singleton;
using Akka.Configuration;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>
/// #116 — where a cluster singleton runs and how it moves when its node
/// leaves; the Split Brain Resolver's strategy and its decisions when a node
/// is lost. Waits are the cluster's own: member up, identify answers, the
/// events arriving.
/// </summary>
public sealed class SingletonSplitBrainTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _nodes = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes) await node.Terminate();
    }

    private async Task<ActorSystem> Node(string name, ActorSystem? seed = null, string extra = "")
    {
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = INFO
            akka.actor.telemetry.enabled = on
            {{extra}}
            """).WithFallback(ClusterSingleton.DefaultConfig());
        var system = ActorSystem.Create(name, config);
        _nodes.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        return system;
    }

    private static void HarborMaster(ActorSystem system) =>
        system.ActorOf(ClusterSingletonManager.Props(Props.Create(() => new Idle()), PoisonPill.Instance,
            ClusterSingletonManagerSettings.Create(system)), "harbor-master");

    [Fact]
    public async Task Where_Names_The_Node_The_Singleton_Runs_On_And_A_Handover_Shows_On_The_Taking_Node()
    {
        var a = await Node("Tower");
        var b = await Node("Tower", seed: a);
        var aAddress = AkkaCluster.Get(a).SelfAddress.ToString();
        var bAddress = AkkaCluster.Get(b).SelfAddress.ToString();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(90));

        // Both streams subscribe in their first MoveNextAsync, before any
        // manager exists, so no start is missed.
        await using var events = SingletonMethods.EventsAsync(b, cts.Token).GetAsyncEnumerator(cts.Token);
        var bFirst = events.MoveNextAsync().AsTask();
        await using var aEvents = SingletonMethods.EventsAsync(a, cts.Token).GetAsyncEnumerator(cts.Token);
        var aFirst = aEvents.MoveNextAsync().AsTask();
        HarborMaster(a);
        HarborMaster(b);

        // A is the oldest: its manager starts the singleton.
        Assert.True(await aFirst);
        Assert.Equal("singleton-started", JsonDocument.Parse(aEvents.Current).RootElement.GetProperty("kind").GetString());
        var where = JsonDocument.Parse((await SingletonMethods.WhereAsync(b, Ct)).Response!).RootElement;
        var harbor = Assert.Single(where.EnumerateArray());
        Assert.Equal("/user/harbor-master", harbor.GetProperty("manager").GetString());
        Assert.Equal(aAddress, harbor.GetProperty("runsOn").GetString());

        await AkkaCluster.Get(a).LeaveAsync(cts.Token);
        Assert.True(await bFirst);
        var taken = JsonDocument.Parse(events.Current).RootElement;
        if (taken.GetProperty("kind").GetString() != "singleton-started") taken = await Next(events, "singleton-started");
        Assert.Equal(bAddress, taken.GetProperty("node").GetString());
        Assert.Equal("/user/harbor-master", taken.GetProperty("manager").GetString());

        var after = JsonDocument.Parse((await SingletonMethods.WhereAsync(b, Ct)).Response!).RootElement;
        Assert.Equal(bAddress, Assert.Single(after.EnumerateArray()).GetProperty("runsOn").GetString());
    }

    private const string Resolver = """
        akka.cluster.downing-provider-class = "Akka.Cluster.SBR.SplitBrainResolverProvider, Akka.Cluster"
        akka.cluster.split-brain-resolver { active-strategy = keep-majority, stable-after = 2s }
        akka.cluster.failure-detector { heartbeat-interval = 200ms, acceptable-heartbeat-pause = 1s, threshold = 8 }
        """;

    // A node that goes away without leaving: no coordinated shutdown, so the
    // others see it unreachable and the resolver has to decide.
    private const string Abrupt = """
        akka.coordinated-shutdown.run-by-actor-system-terminate = off
        akka.cluster.run-coordinated-shutdown-when-down = off
        """;

    [Fact]
    public async Task The_Resolvers_Strategy_Is_Shown_And_A_Lost_Node_Is_Downed_With_Its_Reason()
    {
        var a = await Node("Fleet", extra: Resolver);
        var b = await Node("Fleet", seed: a, extra: Resolver);
        var c = await Node("Fleet", seed: a, extra: Resolver + Abrupt);
        var cAddress = AkkaCluster.Get(c).SelfAddress.ToString();

        var strategy = JsonDocument.Parse(SplitBrainMethods.Strategy(a).Response!).RootElement;
        Assert.Equal("keep-majority", strategy.GetProperty("activeStrategy").GetString());
        Assert.Contains("SplitBrainResolver", strategy.GetProperty("downingProvider").GetString(), StringComparison.Ordinal);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(90));
        // Only the leader among the reachable nodes decides, and only its log
        // carries the reasons. The leader is the node with the lowest address,
        // which the free ports make A or B: watch both. Each stream subscribes
        // in its first MoveNextAsync, before C goes away.
        await using var aEvents = SplitBrainMethods.EventsAsync(a, cts.Token).GetAsyncEnumerator(cts.Token);
        await using var bEvents = SplitBrainMethods.EventsAsync(b, cts.Token).GetAsyncEnumerator(cts.Token);
        var aNext = aEvents.MoveNextAsync().AsTask();
        var bNext = bEvents.MoveNextAsync().AsTask();
        _nodes.Remove(c);
        await c.Terminate();

        var seen = new List<JsonElement>();
        bool Downed(JsonElement f) => f.GetProperty("kind").GetString() is "downed" or "removed"
            && f.GetProperty("member").GetString() == cAddress;
        // The decision that names C, not the resolver's earlier "waiting for stable-after".
        bool Decided(JsonElement f) => f.GetProperty("source").GetString() == "resolver"
            && f.GetProperty("message").GetString()!.Contains(cAddress, StringComparison.Ordinal);
        // The facts and the resolver's reasons come from two sources, in no
        // fixed order between them: read until both are in.
        while (!seen.Any(Downed) || !seen.Any(Decided))
        {
            var done = await Task.WhenAny(aNext, bNext);
            Assert.True(await done, "a stream ended");
            if (done == aNext)
            {
                seen.Add(JsonDocument.Parse(aEvents.Current).RootElement);
                aNext = aEvents.MoveNextAsync().AsTask();
            }
            else
            {
                seen.Add(JsonDocument.Parse(bEvents.Current).RootElement);
                bNext = bEvents.MoveNextAsync().AsTask();
            }
        }

        Assert.Contains(seen, f => f.GetProperty("kind").GetString() == "unreachable" && f.GetProperty("member").GetString() == cAddress);

        // Each stream still has a read pending; it ends before the stream is
        // disposed, with a late frame or with the cancellation.
        await cts.CancelAsync();
        await Settled(aNext);
        await Settled(bNext);
    }

    private static async Task Settled(Task<bool> read)
    {
        try
        {
            await read;
        }
        catch (OperationCanceledException)
        {
            // cancelled before another frame came: the expected end
        }
    }

    private static async Task<JsonElement> Next(IAsyncEnumerator<string> frames, string kind)
    {
        while (true)
        {
            Assert.True(await frames.MoveNextAsync(), "the stream ended");
            var frame = JsonDocument.Parse(frames.Current).RootElement;
            if (frame.GetProperty("kind").GetString() == kind) return frame;
        }
    }

    private sealed class Idle : ReceiveActor
    {
        public Idle() => ReceiveAny(_ => { });
    }
}
