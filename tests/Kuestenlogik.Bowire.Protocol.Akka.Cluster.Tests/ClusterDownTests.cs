// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Cluster;
using Akka.Configuration;
using Akka.Event;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>
/// #149 — <c>Cluster/Down</c>: off unless the host allows it, never the node
/// answering, a member by address, and a warning in the host's log for every
/// downing. Every wait is on the cluster's own events.
/// </summary>
public sealed class ClusterDownTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _nodes = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes) await node.Terminate();
    }

    private async Task<ActorSystem> Node(bool allowDown, ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.cluster.min-nr-of-members = 1
            akka.loglevel = WARNING
            bowire.akka.cluster.allow-down = {{(allowDown ? "on" : "off")}}
            """);
        var system = ActorSystem.Create("Berth", config);
        _nodes.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        return system;
    }

    // What a downed member's first event can be, as the leader moves it on.
    private static readonly string[] DownKinds = ["downed", "removed", "unreachable"];

    private static string Address(ActorSystem node) => AkkaCluster.Get(node).SelfAddress.ToString();

    private static string Request(string address) => $$"""{ "address": {{JsonSerializer.Serialize(address)}} }""";

    /// <summary>Until <paramref name="node"/> has seen <paramref name="members"/> members up.</summary>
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

    [Fact]
    public async Task Down_Is_Refused_Unless_The_Host_Allows_It()
    {
        var a = await Node(allowDown: false);
        var b = await Node(allowDown: false, seed: a);
        await Converged(a, members: 2);

        var result = ClusterDown.Down(a, [Request(Address(b))]);

        Assert.Equal("PermissionDenied", result.Status);
        Assert.Contains(ClusterDown.AllowKey, result.Response, StringComparison.Ordinal);
        Assert.Contains(AkkaCluster.Get(a).State.Members, m => m.Address.ToString() == Address(b));
    }

    [Fact]
    public async Task An_Allowed_Down_Downs_The_Member_And_Leaves_A_Warning_In_The_Hosts_Log()
    {
        var a = await Node(allowDown: true);
        var b = await Node(allowDown: true, seed: a);
        await Converged(a, members: 2);

        var warning = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var listener = a.ActorOf(Props.Create(() => new WarningListener(warning)));
        a.EventStream.Subscribe(listener, typeof(Warning)); // synchronous: subscribed from here on

        // The cluster's own events confirm it: B downed, or already removed.
        await using var frames = ClusterMethods.EventsAsync(a, [$$"""{ "initialState": false, "nodes": [{{JsonSerializer.Serialize(Address(b))}}] }"""], Ct)
            .GetAsyncEnumerator(Ct);
        var next = frames.MoveNextAsync().AsTask();
        var result = ClusterDown.Down(a, [Request(Address(b))]);

        Assert.Equal("OK", result.Status);
        var answer = JsonDocument.Parse(result.Response!).RootElement;
        Assert.Equal(Address(b), answer.GetProperty("downed").GetString());
        Assert.Equal("up", answer.GetProperty("was").GetString());
        Assert.True(await next);
        Assert.Contains(JsonDocument.Parse(frames.Current).RootElement.GetProperty("kind").GetString(), DownKinds);

        Assert.Contains(Address(b), await warning.Task.WaitAsync(Ct), StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_Node_Answering_An_Unknown_Address_And_No_Address_Are_Refused()
    {
        var a = await Node(allowDown: true);

        var self = ClusterDown.Down(a, [Request(Address(a))]);
        var unknown = ClusterDown.Down(a, [Request("akka.tcp://Berth@10.0.0.9:4053")]);
        var none = ClusterDown.Down(a, ["{}"]);

        Assert.Equal("PermissionDenied", self.Status);
        Assert.Contains("does not down itself", self.Response, StringComparison.Ordinal);
        Assert.Equal("NotFound", unknown.Status);
        Assert.Equal("InvalidArgument", none.Status);
        // From the publisher, not SelfMember: that reads a view another
        // subscriber updates, which can trail the OnMemberUp callback (#169).
        var member = (await Snapshot(a)).Members.Single(m => m.Address == AkkaCluster.Get(a).SelfAddress);
        Assert.Equal(global::Akka.Cluster.MemberStatus.Up, member.Status);
    }

    private static async Task<ClusterEvent.CurrentClusterState> Snapshot(ActorSystem system)
    {
        var state = new TaskCompletionSource<ClusterEvent.CurrentClusterState>(TaskCreationOptions.RunContinuationsAsynchronously);
        var listener = system.ActorOf(Props.Create(() => new SnapshotListener(state)));
        try
        {
            return await state.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        }
        finally
        {
            system.Stop(listener);
        }
    }

    private sealed class SnapshotListener : ReceiveActor
    {
        public SnapshotListener(TaskCompletionSource<ClusterEvent.CurrentClusterState> state)
            => Receive<ClusterEvent.CurrentClusterState>(s => state.TrySetResult(s));

        protected override void PreStart() => AkkaCluster.Get(Context.System)
            .Subscribe(Self, ClusterEvent.SubscriptionInitialStateMode.InitialStateAsSnapshot, typeof(ClusterEvent.IMemberEvent));

        protected override void PostStop() => AkkaCluster.Get(Context.System).Unsubscribe(Self);
    }

    [Fact]
    public async Task The_Cluster_Service_Offers_Down()
    {
        var a = await Node(allowDown: false);
        var service = ClusterMethods.Service("akka");

        var down = Assert.Single(service.Methods, m => m.Name == ClusterDown.MethodName);
        Assert.Equal("Unary", down.MethodType);
        Assert.Contains(down.InputType.Fields, f => f.Name == "address");
        var result = await new BowireAkkaClusterServices().InvokeAsync(a, "Cluster", ClusterDown.MethodName, [Request(Address(a))], Ct);
        Assert.Equal("PermissionDenied", result.Status);
    }

    private sealed class WarningListener : ReceiveActor
    {
        public WarningListener(TaskCompletionSource<string> seen) =>
            Receive<Warning>(w =>
            {
                var text = w.Message?.ToString() ?? "";
                if (text.StartsWith("Bowire: the workbench downed", StringComparison.Ordinal)) seen.TrySetResult(text);
            });
    }
}
