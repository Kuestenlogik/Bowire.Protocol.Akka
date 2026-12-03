// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Kuestenlogik.Bowire.Topology;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>
/// #142 — the members as Bowire's topology: in the <c>Cluster/Members</c>
/// answer and in every <c>Cluster/Events</c> frame, under the top-level
/// <c>topology</c> field Bowire's detector and view read.
/// </summary>
public sealed class ClusterTopologyTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _nodes = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes) await node.Terminate();
    }

    private async Task<ActorSystem> Node(string role, ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.cluster.roles = ["{{role}}"]
            akka.cluster.min-nr-of-members = 1
            akka.loglevel = WARNING
            """);
        var system = ActorSystem.Create("Quay", config);
        _nodes.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        return system;
    }

    /// <summary>Until <paramref name="node"/> has seen <paramref name="members"/> members up: the cluster's own events.</summary>
    private static async Task Converged(ActorSystem node, int members)
    {
        var up = new HashSet<string>(StringComparer.Ordinal);
        await foreach (var json in ClusterMethods.EventsAsync(node, [], Ct))
        {
            var frame = JsonDocument.Parse(json).RootElement;
            if (frame.GetProperty("kind").GetString() == "up") up.Add(frame.GetProperty("member").GetProperty("address").GetString()!);
            if (up.Count >= members) return;
        }
    }

    private static string Address(ActorSystem node) => AkkaCluster.Get(node).SelfAddress.ToString();

    [Fact]
    public async Task The_Members_Answer_Carries_The_Members_As_A_Topology_Seen_From_This_Node()
    {
        var a = await Node("dock");
        var b = await Node("office", seed: a);
        await Converged(a, members: 2);

        var body = JsonDocument.Parse(ClusterMethods.Members(a, []).Response!).RootElement;
        var topology = body.GetProperty(BowireTopology.FieldName);
        var leader = body.GetProperty("leader").GetString();

        var nodes = topology.GetProperty("nodes").EnumerateArray().ToDictionary(n => n.GetProperty("id").GetString()!);
        Assert.Equal(new[] { Address(a), Address(b) }.Order(StringComparer.Ordinal), nodes.Keys.Order(StringComparer.Ordinal));
        Assert.All(nodes.Values, n => Assert.Equal(BowireTopologyStatus.Up, n.GetProperty("status").GetString()));
        var roles = (string id) => nodes[id].GetProperty("roles").EnumerateArray().Select(r => r.GetString()).ToList();
        Assert.Contains("this node", roles(Address(a)));
        Assert.DoesNotContain("this node", roles(Address(b)));
        Assert.Contains("leader", roles(leader!));
        Assert.Contains("office", roles(Address(b)));
        Assert.Contains("leader of office", roles(Address(b)));
        Assert.StartsWith("127.0.0.1:", nodes[Address(b)].GetProperty("label").GetString(), StringComparison.Ordinal);

        var edge = Assert.Single(topology.GetProperty("edges").EnumerateArray());
        Assert.Equal(Address(a), edge.GetProperty("from").GetString());
        Assert.Equal(Address(b), edge.GetProperty("to").GetString());
        Assert.Equal(BowireTopologyStatus.Up, edge.GetProperty("status").GetString());

        // The host does not allow downing: watch and tap only.
        var actions = nodes[Address(b)].GetProperty("actions").EnumerateArray().ToDictionary(x => x.GetProperty("label").GetString()!);
        Assert.Equal(["Tap its actors", "Watch its events"], actions.Keys.Order(StringComparer.Ordinal));
        Assert.Equal("Tap", actions["Tap its actors"].GetProperty("service").GetString());
        Assert.Equal("MonitorMessages", actions["Tap its actors"].GetProperty("method").GetString());
        Assert.Equal("Cluster", actions["Watch its events"].GetProperty("service").GetString());
        Assert.Equal("Events", actions["Watch its events"].GetProperty("method").GetString());
        Assert.All(actions.Values, x =>
            Assert.Equal(Address(b), JsonDocument.Parse(x.GetProperty("body").GetString()!).RootElement.GetProperty("nodes")[0].GetString()));
    }

    [Fact]
    public async Task Every_Event_Frame_Carries_The_Members_After_The_Change()
    {
        var a = await Node("dock");
        await using var frames = ClusterMethods.EventsAsync(a, [], Ct).GetAsyncEnumerator(Ct);
        Assert.True(await frames.MoveNextAsync());

        var topology = JsonDocument.Parse(frames.Current).RootElement.GetProperty(BowireTopology.FieldName);
        var node = Assert.Single(topology.GetProperty("nodes").EnumerateArray());
        Assert.Equal(Address(a), node.GetProperty("id").GetString());
        Assert.Empty(topology.GetProperty("edges").EnumerateArray());
    }

    [Fact]
    public void A_Member_This_Node_Cannot_Reach_Is_Unreachable_And_So_Is_Its_Edge()
    {
        const string self = "akka.tcp://Quay@10.0.0.1:4053";
        const string lost = "akka.tcp://Quay@10.0.0.2:4053";
        const string leaving = "akka.tcp://Quay@10.0.0.3:4053";
        var topology = ClusterTopology.Of(self, self, new Dictionary<string, string?>(),
        [
            new ClusterMember(self, [], "up", true, "1.4.0"),
            new ClusterMember(lost, ["office"], "up", false, null),
            new ClusterMember(leaving, [], "leaving", true, null),
        ], allowDown: false);

        var nodes = topology.Nodes.ToDictionary(n => n.Id);
        Assert.Equal(BowireTopologyStatus.Unreachable, nodes[lost].Status);
        Assert.Contains("unreachable from this node", nodes[lost].Detail, StringComparison.Ordinal);
        Assert.Equal(BowireTopologyStatus.Leaving, nodes[leaving].Status);
        Assert.Equal("up · app version 1.4.0", nodes[self].Detail);
        Assert.Equal(BowireTopologyStatus.Unreachable, Assert.Single(topology.Edges!, e => e.To == lost).Status);
        Assert.Equal(BowireTopologyStatus.Up, Assert.Single(topology.Edges!, e => e.To == leaving).Status);
        Assert.DoesNotContain(topology.Edges!, e => e.To == self);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Down_Is_Offered_On_The_Other_Nodes_Only_Where_The_Host_Allows_It(bool allowDown)
    {
        const string self = "akka.tcp://Quay@10.0.0.1:4053";
        const string other = "akka.tcp://Quay@10.0.0.2:4053";
        var topology = ClusterTopology.Of(self, self, new Dictionary<string, string?>(),
            [new ClusterMember(self, [], "up", true, null), new ClusterMember(other, [], "up", false, null)], allowDown);

        var nodes = topology.Nodes.ToDictionary(n => n.Id);
        Assert.DoesNotContain(nodes[self].Actions!, a => a.Method == ClusterDown.MethodName);
        var down = nodes[other].Actions!.SingleOrDefault(a => a.Method == ClusterDown.MethodName);
        if (!allowDown)
        {
            Assert.Null(down);
            return;
        }
        Assert.NotNull(down);
        Assert.Equal("Down it", down.Label);
        Assert.Equal("Cluster", down.Service);
        Assert.Equal(other, JsonDocument.Parse(down.Body!).RootElement.GetProperty("address").GetString());
    }

    [Fact]
    public async Task Events_And_Members_Narrowed_To_A_Node_Show_That_Node_Only()
    {
        var a = await Node("dock");
        var b = await Node("office", seed: a);
        var c = await Node("office", seed: a);
        await Converged(a, members: 3);
        var only = $$"""{ "nodes": [{{JsonSerializer.Serialize(Address(b))}}] }""";

        var members = JsonDocument.Parse(ClusterMethods.Members(a, [only]).Response!).RootElement.GetProperty("members");
        Assert.Equal(Address(b), Assert.Single(members.EnumerateArray()).GetProperty("address").GetString());

        // The current members come first as events, then B leaving: once B is
        // removed, every frame about A and C would have come before it.
        var seen = new List<JsonElement>();
        await using var frames = ClusterMethods.EventsAsync(a, [only], Ct).GetAsyncEnumerator(Ct);
        Assert.True(await frames.MoveNextAsync());
        seen.Add(JsonDocument.Parse(frames.Current).RootElement);
        await AkkaCluster.Get(b).LeaveAsync(Ct);
        while (!seen.Any(f => f.GetProperty("kind").GetString() == "removed"))
        {
            Assert.True(await frames.MoveNextAsync());
            seen.Add(JsonDocument.Parse(frames.Current).RootElement);
        }

        var about = seen.Where(f => f.TryGetProperty("member", out _)).Select(f => f.GetProperty("member").GetProperty("address").GetString()).ToList();
        Assert.All(about, address => Assert.Equal(Address(b), address));
        Assert.Contains(seen, f => f.GetProperty("kind").GetString() == "up");
        Assert.All(seen.Where(f => f.GetProperty("kind").GetString() == "leader-changed"),
            f => Assert.Equal(Address(b), f.GetProperty("leader").GetString()));
        _ = c;
    }

    [Theory]
    [InlineData("joining", BowireTopologyStatus.Joining)]
    [InlineData("weakly-up", BowireTopologyStatus.Up)]
    [InlineData("exiting", BowireTopologyStatus.Leaving)]
    [InlineData("removed", BowireTopologyStatus.Down)]
    [InlineData("Something", BowireTopologyStatus.Unknown)]
    public void A_Member_Status_Maps_To_The_Topology_Status(string status, string expected) =>
        Assert.Equal(expected, ClusterTopology.StatusOf(status));
}
