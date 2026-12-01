// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Akka.DistributedData;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>
/// #115 — Distributed Data across two in-process nodes, read-only: the keys,
/// a value with its CRDT type rendered readably, read locally or with a
/// majority from the other node, and a key's changes as a stream. The waits
/// are the replicator's own answers and the changes arriving.
/// </summary>
public sealed class DistributedDataTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private readonly List<ActorSystem> _nodes = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes) await node.Terminate();
    }

    private async Task<ActorSystem> Node(ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString("""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            """).WithFallback(DistributedData.DefaultConfig());
        var system = ActorSystem.Create("Replicas", config);
        _nodes.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        return system;
    }

    private static async Task Update<T>(ActorSystem system, IKey<T> key, T initial, Func<T, T> modify) where T : IReplicatedData<T>
    {
        var answer = await DistributedData.Get(system).Replicator
            .Ask<IUpdateResponse>(Dsl.Update(key, initial, WriteLocal.Instance, modify), Timeout, Ct);
        Assert.True(answer.IsSuccessful, answer.GetType().Name);
    }

    private static JsonElement Body(Kuestenlogik.Bowire.InvokeResult r) => JsonDocument.Parse(r.Response!).RootElement;

    [Fact]
    public async Task Keys_And_Values_Of_Every_Kind_Read_From_This_Nodes_Replica()
    {
        var a = await Node();
        var self = AkkaCluster.Get(a).SelfUniqueAddress;
        await Update(a, new GCounterKey("visits"), GCounter.Empty, g => g.Increment(self, 3));
        await Update(a, new ORSetKey<string>("harbors"), ORSet<string>.Empty, s => s.Add(self, "Kiel").Add(self, "Bremen"));
        await Update(a, new LWWRegisterKey<string>("status"), new LWWRegister<string>(self, "closed"), r => r.WithValue(self, "open"));
        await Update(a, new FlagKey("ready"), Flag.False, f => f.SwitchOn());
        await Update(a, new PNCounterDictionaryKey<string>("berths"), PNCounterDictionary<string>.Empty, d => d.Increment(self, "north", 2));

        var keys = Body(await DistributedDataMethods.KeysAsync(a, Ct)).EnumerateArray().Select(k => k.GetString()).ToList();
        Assert.Equal(["berths", "harbors", "ready", "status", "visits"], keys);

        var visits = Body(await DistributedDataMethods.GetAsync(a, ["""{ "key": "visits" }"""], Ct));
        Assert.Equal("GCounter", visits.GetProperty("crdtType").GetString());
        Assert.Equal("3", visits.GetProperty("value").GetString());
        Assert.Equal("local", visits.GetProperty("consistency").GetString());

        var harbors = Body(await DistributedDataMethods.GetAsync(a, ["""{ "key": "harbors" }"""], Ct));
        Assert.Equal("ORSet<String>", harbors.GetProperty("crdtType").GetString());
        Assert.Equal(["Bremen", "Kiel"], harbors.GetProperty("value").EnumerateArray().Select(e => e.GetString()).ToList());

        var status = Body(await DistributedDataMethods.GetAsync(a, ["""{ "key": "status" }"""], Ct)).GetProperty("value");
        Assert.Equal("open", status.GetProperty("value").GetString());
        Assert.Contains(AkkaCluster.Get(a).SelfAddress.ToString(), status.GetProperty("updatedBy").GetString(), StringComparison.Ordinal);

        Assert.True(Body(await DistributedDataMethods.GetAsync(a, ["""{ "key": "ready" }"""], Ct)).GetProperty("value").GetBoolean());
        Assert.Equal("2", Body(await DistributedDataMethods.GetAsync(a, ["""{ "key": "berths" }"""], Ct)).GetProperty("value").GetProperty("north").GetString());
    }

    [Fact]
    public async Task A_Majority_Read_On_Another_Node_Sees_What_Was_Written_Here()
    {
        var a = await Node();
        var b = await Node(seed: a);
        // Handshake: B's replicator has heard of A once A's write reaches it
        // by gossip; before that it would count a majority of itself alone.
        var seen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var watcher = b.ActorOf(Props.Create(() => new ChangeWatcher(seen)));
        DistributedData.Get(b).Replicator.Tell(Dsl.Subscribe(new GCounterKey("visits"), watcher));
        await Update(a, new GCounterKey("visits"), GCounter.Empty, g => g.Increment(AkkaCluster.Get(a).SelfUniqueAddress, 5));
        await seen.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);

        // A majority of two is both: the read asks A's replica too.
        var result = await DistributedDataMethods.GetAsync(b, ["""{ "key": "visits", "consistency": "majority" }"""], Ct);

        Assert.Equal("OK", result.Status);
        Assert.Equal("5", Body(result).GetProperty("value").GetString());
        Assert.Equal("majority", Body(result).GetProperty("consistency").GetString());
    }

    [Fact]
    public async Task Changes_Start_With_The_Current_Value_And_Follow_Each_Update()
    {
        var a = await Node();
        var self = AkkaCluster.Get(a).SelfUniqueAddress;
        await Update(a, new GCounterKey("visits"), GCounter.Empty, g => g.Increment(self, 1));
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(30));
        await using var frames = DistributedDataMethods.ChangesAsync(a, ["""{ "key": "visits" }"""], cts.Token).GetAsyncEnumerator(cts.Token);

        Assert.True(await frames.MoveNextAsync());
        Assert.Equal("1", JsonDocument.Parse(frames.Current).RootElement.GetProperty("value").GetString());

        await Update(a, new GCounterKey("visits"), GCounter.Empty, g => g.Increment(self, 4));
        Assert.True(await frames.MoveNextAsync());
        Assert.Equal("5", JsonDocument.Parse(frames.Current).RootElement.GetProperty("value").GetString());
    }

    [Fact]
    public async Task A_Key_Without_A_Value_Is_Not_Found()
    {
        var a = await Node();

        var result = await DistributedDataMethods.GetAsync(a, ["""{ "key": "nothing-here" }"""], Ct);

        Assert.Equal("NotFound", result.Status);
    }

    private sealed class ChangeWatcher : ReceiveActor
    {
        public ChangeWatcher(TaskCompletionSource seen) => Receive<Changed>(_ => seen.TrySetResult());
    }
}
