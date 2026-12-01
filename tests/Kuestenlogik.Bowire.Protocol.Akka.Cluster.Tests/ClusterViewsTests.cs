// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Kuestenlogik.Bowire.Models;
using Microsoft.Extensions.DependencyInjection;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>
/// #111 — the cluster views against a real cluster of in-process nodes on
/// loopback: who is in it, with roles, status, reachability and the leaders,
/// and its events as members join and leave. Every wait is on the cluster's
/// own signal (member up, an event arriving), never a pause.
/// </summary>
public sealed class ClusterViewsTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _nodes = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes) await node.Terminate();
    }

    /// <summary>A node on a free loopback port, joined to <paramref name="seed"/> (itself when null), up.</summary>
    private async Task<ActorSystem> Node(string name, string role, ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.cluster.roles = ["{{role}}"]
            akka.cluster.min-nr-of-members = 1
            akka.loglevel = WARNING
            """);
        var system = ActorSystem.Create(name, config);
        _nodes.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        var target = seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress;
        await cluster.JoinAsync(target, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        return system;
    }

    private static JsonElement Body(InvokeResult result) => JsonDocument.Parse(result.Response!).RootElement;

    [Fact]
    public async Task Members_Lists_Every_Node_With_Roles_Status_Reachability_And_The_Leaders()
    {
        // All nodes share a system name: Akka.Cluster joins only systems of the same name.
        var a = await Node("Harbor", "dock");
        var b = await Node("Harbor", "office", seed: a);
        // Handshake: A has seen B come up.
        await Converged(a, members: 2);

        var result = ClusterMethods.Members(a, []);

        Assert.Equal("OK", result.Status);
        var body = Body(result);
        Assert.Equal(AkkaCluster.Get(a).SelfAddress.ToString(), body.GetProperty("self").GetString());
        Assert.False(string.IsNullOrEmpty(body.GetProperty("leader").GetString()));
        var members = body.GetProperty("members").EnumerateArray().ToList();
        Assert.Equal(2, members.Count);
        Assert.All(members, m =>
        {
            Assert.Equal("up", m.GetProperty("status").GetString());
            Assert.True(m.GetProperty("reachable").GetBoolean());
        });
        Assert.Contains(members, m => m.GetProperty("roles")[0].GetString() == "office"
            && m.GetProperty("address").GetString() == AkkaCluster.Get(b).SelfAddress.ToString());
        var roleLeaders = body.GetProperty("roleLeaders");
        Assert.Equal(AkkaCluster.Get(a).SelfAddress.ToString(), roleLeaders.GetProperty("dock").GetString());
        Assert.Equal(AkkaCluster.Get(b).SelfAddress.ToString(), roleLeaders.GetProperty("office").GetString());
        Assert.Equal("2", result.Metadata["members"]);
    }

    [Fact]
    public async Task Members_Can_Be_Narrowed_To_Roles()
    {
        var a = await Node("Harbor", "dock");
        await Node("Harbor", "office", seed: a);
        await Converged(a, members: 2);

        var members = Body(ClusterMethods.Members(a, ["""{ "roles": ["office"] }"""])).GetProperty("members").EnumerateArray().ToList();

        var only = Assert.Single(members);
        Assert.Equal("office", only.GetProperty("roles")[0].GetString());
    }

    [Fact]
    public async Task Events_Start_With_The_Members_And_Follow_A_Node_Joining_And_Leaving()
    {
        var a = await Node("Harbor", "dock");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(60));
        await using var frames = ClusterMethods.EventsAsync(a, [], cts.Token).GetAsyncEnumerator(cts.Token);

        // The current state first: A itself, up.
        var first = await Next(frames);
        Assert.Equal("up", first.GetProperty("kind").GetString());

        var c = await Node("Harbor", "office", seed: a);
        var cAddress = AkkaCluster.Get(c).SelfAddress.ToString();
        await NextFor(frames, cAddress, "up");

        await AkkaCluster.Get(c).LeaveAsync(cts.Token);
        await NextFor(frames, cAddress, "removed");
    }

    [Fact]
    public async Task A_System_Without_A_Cluster_Says_So()
    {
        var plain = ActorSystem.Create("Plain", "akka.loglevel = WARNING");
        _nodes.Add(plain);

        var members = ClusterMethods.Members(plain, []);
        Assert.Equal(BowireStreamErrorKinds.NotConfigured, members.Status);
        Assert.Contains("akka.actor.provider = cluster", Body(members).GetProperty("reason").GetString(), StringComparison.Ordinal);

        var frame = Assert.Single(await ClusterMethods.EventsAsync(plain, [], Ct).ToListAsync(Ct));
        Assert.Contains(BowireStreamErrorKinds.NotConfigured, frame, StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_Akka_Protocol_Offers_The_Cluster_Service_Once_The_Host_Adds_It()
    {
        var a = await Node("Harbor", "dock");

        var withCluster = Protocol(a, addCluster: true);
        var services = await withCluster.DiscoverAsync("", false, Ct);
        Assert.Contains(services, s => s.Name == "Cluster" && s.Methods.Any(m => m.Name == "Members") && s.Methods.Any(m => m.Name == "Events"));
        var result = await withCluster.InvokeAsync("", "Cluster", "Members", [], false, null, Ct);
        Assert.Equal("OK", result.Status);

        var without = Protocol(a, addCluster: false);
        Assert.DoesNotContain(await without.DiscoverAsync("", false, Ct), s => s.Name == "Cluster");
    }

    private static BowireAkkaProtocol Protocol(ActorSystem system, bool addCluster)
    {
        var services = new ServiceCollection().AddSingleton(system);
        if (addCluster) services.AddBowireAkkaCluster();
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(services.BuildServiceProvider());
        return protocol;
    }

    // Wait for the node's own view to hold this many members up, through the
    // cluster's events rather than a poll.
    private static async Task Converged(ActorSystem node, int members)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(30));
        var up = new HashSet<string>(StringComparer.Ordinal);
        await foreach (var json in ClusterMethods.EventsAsync(node, [], cts.Token))
        {
            var frame = JsonDocument.Parse(json).RootElement;
            if (frame.GetProperty("kind").GetString() == "up") up.Add(frame.GetProperty("member").GetProperty("address").GetString()!);
            if (up.Count >= members) return;
        }
    }

    private static async Task<JsonElement> Next(IAsyncEnumerator<string> frames)
    {
        Assert.True(await frames.MoveNextAsync(), "the stream ended");
        return JsonDocument.Parse(frames.Current).RootElement;
    }

    private static async Task NextFor(IAsyncEnumerator<string> frames, string address, string kind)
    {
        while (true)
        {
            var frame = await Next(frames);
            if (frame.GetProperty("kind").GetString() == kind
                && frame.TryGetProperty("member", out var m) && m.GetProperty("address").GetString() == address)
                return;
        }
    }
}
