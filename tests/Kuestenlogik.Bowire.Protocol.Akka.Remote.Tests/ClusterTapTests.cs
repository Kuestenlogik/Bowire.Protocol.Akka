// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Cluster.Tools.Client;
using Akka.Configuration;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// #113 — one tap across every node that runs the relay, reached through one
/// contact point: each frame names its node, a node filter narrows it, and a
/// node's relay joining the stream is announced. Waits are the stream's own
/// frames.
/// </summary>
public sealed class ClusterTapTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private const string TapMailbox = """
        akka.actor.bowire-tap = {
          mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        }
        """;

    private readonly List<ActorSystem> _hosts = [];
    private readonly List<string> _urls = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await BowireAkkaRemoteProtocol.ShutdownAsync(_urls);
        foreach (var host in _hosts) await host.Terminate();
    }

    private async Task<(ActorSystem System, string Address)> Node(ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            {{TapMailbox}}
            """).WithFallback(ClusterClientReceptionist.DefaultConfig());
        var system = ActorSystem.Create("Quay", config);
        _hosts.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        system.EnableBowireRemoteTap();
        var address = cluster.SelfAddress.ToString();
        _urls.Add(address);
        return (system, address);
    }

    private static IActorRef Tapped(ActorSystem system, string name) =>
        system.ActorOf(Props.Create(() => new Sink()).WithMailbox("akka.actor.bowire-tap"), name);

    private static async Task<JsonElement> Until(IAsyncEnumerator<string> frames, Func<JsonElement, bool> match)
    {
        while (true)
        {
            Assert.True(await frames.MoveNextAsync(), "the stream ended");
            var frame = JsonDocument.Parse(frames.Current).RootElement;
            if (match(frame)) return frame;
        }
    }

    private static bool NodeSubscribed(JsonElement f, string node) =>
        f.TryGetProperty("kind", out var k) && k.GetString() == "node"
        && f.GetProperty("node").GetString() == node && f.GetProperty("status").GetString() == "subscribed";

    [Fact]
    public async Task One_Stream_Carries_Every_Nodes_Messages_Each_Named_By_Its_Node()
    {
        var (a, aAddress) = await Node();
        var (b, bAddress) = await Node(seed: a);
        var dockA = Tapped(a, "dock");
        var dockB = Tapped(b, "dock");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(90));

        // One contact point: A's.
        await using var frames = new BowireAkkaRemoteProtocol().InvokeStreamAsync(aAddress,
            BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName,
            ["""{ "paths": ["/user/dock"], "nodeEvents": true }"""], false, ct: cts.Token).GetAsyncEnumerator(cts.Token);

        // Both relays in the stream (B's at the latest with a renewal).
        var subscribed = new HashSet<string>(StringComparer.Ordinal);
        await Until(frames, f =>
        {
            if (NodeSubscribed(f, aAddress)) subscribed.Add(aAddress);
            if (NodeSubscribed(f, bAddress)) subscribed.Add(bAddress);
            return subscribed.Count == 2;
        });

        dockA.Tell("on A");
        dockB.Tell("on B");
        var seen = new Dictionary<string, string>(StringComparer.Ordinal);
        await Until(frames, f =>
        {
            if (f.TryGetProperty("Recipient", out _) || f.TryGetProperty("recipient", out _))
                seen[f.GetProperty("node").GetString()!] = frames.Current;
            return seen.Count == 2;
        });
        Assert.Contains("on A", seen[aAddress], StringComparison.Ordinal);
        Assert.Contains("on B", seen[bAddress], StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Node_Filter_Keeps_The_Others_Out()
    {
        var (a, aAddress) = await Node();
        var (b, bAddress) = await Node(seed: a);
        var dockA = Tapped(a, "dock");
        var dockB = Tapped(b, "dock");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(90));

        await using var frames = new BowireAkkaRemoteProtocol().InvokeStreamAsync(aAddress,
            BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName,
            [$$"""{ "paths": ["/user/dock"], "nodes": ["{{bAddress}}"], "nodeEvents": true }"""], false, ct: cts.Token).GetAsyncEnumerator(cts.Token);
        await Until(frames, f => NodeSubscribed(f, bAddress));

        // A's message first: if A were in the stream, it would come before B's.
        dockA.Tell("on A");
        dockB.Tell("on B");
        var first = await Until(frames, f => f.TryGetProperty("node", out _) && !f.TryGetProperty("kind", out _));
        Assert.Equal(bAddress, first.GetProperty("node").GetString());
        Assert.Contains("on B", frames.Current, StringComparison.Ordinal);
    }

    private sealed class Sink : ReceiveActor
    {
        public Sink() => ReceiveAny(_ => { });
    }
}
