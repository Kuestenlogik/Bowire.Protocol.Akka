// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Cluster.Tools.Client;
using Akka.Configuration;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// #130 — a message that crosses nodes. The node it arrives on names the node
/// it came from; with the remoting dispatcher on the tap mailbox (HOCON only)
/// the sending node shows it leaving, and the cluster-wide tap ties the two
/// together with the time across. Waits are the streams' own frames.
/// </summary>
public sealed class CrossNodeTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private const string TapMailbox = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka";

    private readonly List<ActorSystem> _hosts = [];
    private readonly List<string> _urls = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await BowireAkkaRemoteProtocol.ShutdownAsync(_urls);
        foreach (var host in _hosts) await host.Terminate();
    }

    private async Task<(ActorSystem System, string Address)> Node(bool tapSends, ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            akka.actor.bowire-tap { mailbox-type = "{{TapMailbox}}" }
            {{(tapSends ? $"akka.remote.default-remote-dispatcher.mailbox-type = \"{TapMailbox}\"" : "")}}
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

    private static IActorRef Dock(ActorSystem system) =>
        system.ActorOf(Props.Create(() => new Sink()).WithMailbox("akka.actor.bowire-tap"), "dock");

    private static string? Text(JsonElement frame, string name) =>
        frame.EnumerateObject().FirstOrDefault(p => string.Equals(p.Name, name, StringComparison.OrdinalIgnoreCase)) is { Value.ValueKind: JsonValueKind.String } p
            ? p.Value.GetString() : null;

    private static async Task<JsonElement> Until(IAsyncEnumerator<string> frames, Func<JsonElement, bool> match)
    {
        while (true)
        {
            Assert.True(await frames.MoveNextAsync(), "the stream ended");
            var frame = JsonDocument.Parse(frames.Current).RootElement;
            if (match(frame)) return frame;
        }
    }

    private static IAsyncEnumerator<string> Tap(ActorSystem system, string body, CancellationToken ct)
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SystemOnly(system));
        return plugin.InvokeStreamAsync("", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName, [body], false, ct: ct)
            .GetAsyncEnumerator(ct);
    }

    [Fact]
    public async Task The_Node_A_Message_Arrives_On_Names_The_Node_It_Came_From()
    {
        var (a, aAddress) = await Node(tapSends: false);
        var (b, _) = await Node(tapSends: false, seed: a);
        var dock = Dock(b);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(60));
        await using var frames = Tap(b, """{ "paths": ["/user/dock"] }""", cts.Token);
        var first = frames.MoveNextAsync().AsTask();

        // From an actor on A; the tap on B subscribed with its first MoveNext,
        // so the local message below is seen first and is the handshake.
        dock.Tell("local");
        var pilot = a.ActorOf(Props.Create(() => new Sink()), "pilot");
        Assert.True(await first);
        a.ActorSelection(dock.Path.ToStringWithAddress(AkkaCluster.Get(b).SelfAddress)).Tell("from A", pilot);

        var arrived = await Until(frames, f => Text(f, "payload") == "from A");
        Assert.Equal(aAddress, Text(arrived, "senderNode"));
        Assert.Null(Text(arrived, "direction"));
    }

    [Fact]
    public async Task With_The_Remoting_Dispatcher_On_The_Tap_The_Sending_Node_Shows_The_Message_Leaving()
    {
        var (a, aAddress) = await Node(tapSends: true);
        var (b, bAddress) = await Node(tapSends: false, seed: a);
        var dock = Dock(b);
        var pilot = a.ActorOf(Props.Create(() => new Sink()).WithMailbox("akka.actor.bowire-tap"), "pilot");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(60));
        await using var frames = Tap(a, """{ "paths": ["/user/dock", "/user/pilot"] }""", cts.Token);
        var first = frames.MoveNextAsync().AsTask();
        pilot.Tell("handshake");
        Assert.True(await first);

        a.ActorSelection(dock.Path.ToStringWithAddress(AkkaCluster.Get(b).SelfAddress)).Tell("to B", pilot);

        var sent = await Until(frames, f => Text(f, "payload") == "to B");
        Assert.Equal(TapDirections.Sent, Text(sent, "direction"));
        Assert.Equal(bAddress + "/user/dock", Text(sent, "recipient"));
        Assert.Equal(aAddress + "/user/pilot", Text(sent, "sender"));
        Assert.Equal(typeof(string).FullName, Text(sent, "messageType"));
    }

    [Fact]
    public async Task The_Cluster_Wide_Tap_Ties_The_Send_To_The_Arrival_With_The_Time_Across()
    {
        var (a, aAddress) = await Node(tapSends: true);
        var (b, bAddress) = await Node(tapSends: true, seed: a);
        var dock = Dock(b);
        var pilot = a.ActorOf(Props.Create(() => new Sink()), "pilot");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(90));

        await using var frames = new BowireAkkaRemoteProtocol().InvokeStreamAsync(aAddress,
            BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName,
            ["""{ "paths": ["/user/dock"], "nodeEvents": true }"""], false, ct: cts.Token).GetAsyncEnumerator(cts.Token);
        var subscribed = new HashSet<string>(StringComparer.Ordinal);
        await Until(frames, f =>
        {
            if (Text(f, "kind") == "node" && Text(f, "status") == "subscribed") subscribed.Add(Text(f, "node")!);
            return subscribed.Contains(aAddress) && subscribed.Contains(bAddress);
        });

        a.ActorSelection(dock.Path.ToStringWithAddress(AkkaCluster.Get(b).SelfAddress)).Tell("across", pilot);

        var transit = await Until(frames, f => Text(f, "kind") == "transit");
        Assert.Equal(aAddress, Text(transit, "fromNode"));
        Assert.Equal(bAddress, Text(transit, "toNode"));
        Assert.Equal(aAddress + "/user/pilot", Text(transit, "sender"));
        Assert.Equal(bAddress + "/user/dock", Text(transit, "recipient"));
        Assert.True(transit.GetProperty("transitMs").GetDouble() >= 0, frames.Current);
    }

    private sealed class SystemOnly(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }

    private sealed class Sink : ReceiveActor
    {
        public Sink() => ReceiveAny(_ => { });
    }
}
