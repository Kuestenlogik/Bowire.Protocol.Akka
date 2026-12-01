// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// The relay's actors on their own, with a TestKit probe as the CLI side:
/// what reaches the client, the heartbeat while nothing happens, the switch
/// to a renewal's sender, and the end of a subscription whose lease runs out
/// or whose stream ends. The end-to-end tests over ClusterClient cannot
/// reach these paths in reasonable time.
/// </summary>
public sealed class RelayActorTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Long = TimeSpan.FromHours(1);

    private readonly ActorSystem _system = ActorSystem.Create("relay-actors", ConfigurationFactory.ParseString("""
        akka.loglevel = WARNING
        akka.actor.bowire-tap = {
          mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        }
        """));
    private readonly XunitTestKit _kit;

    public RelayActorTests() => _kit = new XunitTestKit(_system);

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await _system.Terminate();
        _system.Dispose();
    }

    private ExtendedActorSystem Ext => (ExtendedActorSystem)_system;

    private IActorRef Subscription(IActorRef client, TimeSpan lease, TimeSpan heartbeat, string? node = null)
    {
        var ext = Ext;
        var request = new RemoteTapSubscribe("s1", ["/user/deck"], [], false, 0);
        return _system.ActorOf(Props.Create(() => new BowireRemoteTap.SubscriptionActor(ext, request, client, lease, heartbeat, node)));
    }

    private IActorRef Stream(IActorRef client, string service, string method, string body, TimeSpan lease, TimeSpan heartbeat)
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SystemOnly(_system));
        var request = new RemoteStreamSubscribe("r1", service, method, [body]);
        return _system.ActorOf(Props.Create(() => new BowireRemoteTap.StreamActor(plugin, request, client, lease, heartbeat)));
    }

    [Fact]
    public async Task A_Tapped_Message_Reaches_The_Client_After_The_First_Alive()
    {
        var client = _kit.CreateTestProbe();
        Subscription(client, Long, Long);
        // The first Alive says the subscription stands: from here on the tap sees.
        await client.ExpectMsgAsync<RemoteTapAlive>(a => a.SubscriptionId == "s1", Bound, cancellationToken: Ct);

        _system.ActorOf(Props.Create(() => new Sink()).WithMailbox("akka.actor.bowire-tap"), "deck").Tell("all hands");

        var tapped = await client.ExpectMsgAsync<RemoteTapped>(Bound, cancellationToken: Ct);
        Assert.Equal("s1", tapped.SubscriptionId);
        Assert.EndsWith("/user/deck", tapped.Recipient, StringComparison.Ordinal);
        Assert.Contains("all hands", tapped.Payload, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Cluster_Wide_Subscription_Names_Its_Node_On_Every_Message()
    {
        var client = _kit.CreateTestProbe();
        Subscription(client, Long, Long, node: "akka.tcp://Quay@10.0.0.6:4053");
        await client.ExpectMsgAsync<RemoteNodeAlive>(a => a.Node == "akka.tcp://Quay@10.0.0.6:4053", Bound, cancellationToken: Ct);

        _system.ActorOf(Props.Create(() => new Sink()).WithMailbox("akka.actor.bowire-tap"), "deck").Tell("aft");

        var tapped = await client.ExpectMsgAsync<RemoteNodeTapped>(Bound, cancellationToken: Ct);
        Assert.Equal("akka.tcp://Quay@10.0.0.6:4053", tapped.Node);
        Assert.Contains("aft", tapped.Tapped.Payload, StringComparison.Ordinal);
    }

    [Fact]
    public async Task While_Nothing_Is_Tapped_The_Relay_Sends_A_Heartbeat()
    {
        var client = _kit.CreateTestProbe();
        Subscription(client, Long, TimeSpan.FromMilliseconds(200));

        await client.ExpectMsgAsync<RemoteTapAlive>(Bound, cancellationToken: Ct); // on start
        await client.ExpectMsgAsync<RemoteTapAlive>(Bound, cancellationToken: Ct); // the heartbeat
    }

    [Fact]
    public async Task A_Renewal_Moves_The_Stream_To_The_Renewals_Sender()
    {
        var before = _kit.CreateTestProbe();
        var after = _kit.CreateTestProbe();
        var subscription = Subscription(before, Long, TimeSpan.FromMilliseconds(200));
        await before.ExpectMsgAsync<RemoteTapAlive>(Bound, cancellationToken: Ct);

        subscription.Tell(new RemoteTapSubscribe("s1", ["/user/deck"], [], false, 0), after);

        await after.ExpectMsgAsync<RemoteTapAlive>(Bound, cancellationToken: Ct);
    }

    [Fact]
    public async Task Without_Renewal_The_Subscription_Ends_With_Its_Lease()
    {
        var client = _kit.CreateTestProbe();
        var watcher = _kit.CreateTestProbe();
        var subscription = Subscription(client, TimeSpan.FromMilliseconds(300), Long);
        await watcher.WatchAsync(subscription);

        await watcher.ExpectTerminatedAsync(subscription, Bound, cancellationToken: Ct);
    }

    [Fact]
    public async Task A_Relayed_Stream_Crosses_Frame_By_Frame()
    {
        var client = _kit.CreateTestProbe();
        Stream(client, BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.ThroughputMethodName, """{ "intervalMs": 100 }""", Long, Long);

        var frame = (RemoteStreamFrame)await client.FishForMessageAsync(m => m is RemoteStreamFrame, Bound, cancellationToken: Ct);
        Assert.Equal("r1", frame.SubscriptionId);
        Assert.StartsWith("{", frame.Frame, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Stream_That_Ends_Tells_The_Client_And_Stops()
    {
        var client = _kit.CreateTestProbe();
        var watcher = _kit.CreateTestProbe();
        // An unknown Log method: the plugin's stream ends at once.
        var stream = Stream(client, "Log", "Nothing", "{}", Long, Long);
        await watcher.WatchAsync(stream);

        await client.FishForMessageAsync(m => m is RemoteStreamEnded { SubscriptionId: "r1" }, Bound, cancellationToken: Ct);
        await watcher.ExpectTerminatedAsync(stream, Bound, cancellationToken: Ct);
    }

    [Fact]
    public async Task Without_Renewal_A_Relayed_Stream_Ends_With_Its_Lease()
    {
        var client = _kit.CreateTestProbe();
        var watcher = _kit.CreateTestProbe();
        var stream = Stream(client, BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.ThroughputMethodName, """{ "intervalMs": 60000 }""",
            TimeSpan.FromMilliseconds(300), Long);
        await watcher.WatchAsync(stream);

        await watcher.ExpectTerminatedAsync(stream, Bound, cancellationToken: Ct);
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
