// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Configuration;
using Akka.Event;
using Kuestenlogik.Bowire.Flows;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #139 — the tap as a subscription for a flow's stream expectation: the
/// reader is registered when the subscribe returns, so a message the step
/// causes right after is in the frames. The flow side is Bowire's own
/// <see cref="FlowStreamWatch"/>, which <c>bowire test</c> runs.
/// </summary>
public sealed class StreamSubscriptionTests
{
    private const string TapHocon = """
        akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        akka.actor.telemetry.enabled = on
        """;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static (ActorSystem System, BowireAkkaProtocol Protocol) Start(string name)
    {
        var system = ActorSystem.Create(name, ConfigurationFactory.ParseString(TapHocon));
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
            .EnableTell(TellPolicy.FromTypeInfos(["/user/dock"], [TellPolicy.ReflectionTypeInfo(typeof(string))]));
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));
        return (system, protocol);
    }

    private static readonly JsonSerializerOptions FlowJson = new(JsonSerializerDefaults.Web)
    {
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.KebabCaseLower) },
    };

    [Fact]
    public async Task A_Flow_Step_Tells_One_Actor_And_Its_Expectation_Sees_The_Message_Another_Actor_Receives()
    {
        var (system, protocol) = Start("sub-flow");
        await using var owned = system.TerminatesOnDispose();
        var crane = system.ActorOf(Props.Create(() => new Sink()), "crane");
        system.ActorOf(Props.Create(() => new Forwarder(crane)), "dock");

        await using var watch = new FlowStreamWatch(protocol);
        await watch.StartAsync("akka://embedded", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName,
            """{ "paths": ["/user/crane"] }""", null, Ct);
        Assert.True(watch.Confirmed);

        // The step: one tell through the plugin's typed form, right after the subscribe.
        var sent = await protocol.InvokeAsync("akka://embedded", BowireAkkaProtocol.TellServiceName, "String",
            ["""{ "path": "/user/dock", "message": "berth 4" }"""], false, ct: Ct);
        Assert.Equal("OK", sent.Status);

        // The step's stream block as the README shows it, read as a flow file is.
        var expectation = JsonSerializer.Deserialize<FlowStreamExpectation>("""
            {
              "service": "Tap", "method": "MonitorMessages",
              "body": "{ \"paths\": [\"/user/crane\"] }",
              "match": [
                { "kind": "body-path", "target": "Recipient", "operator": "contains", "expected": "/user/crane" },
                { "kind": "body-path", "target": "Sender", "operator": "contains", "expected": "/user/dock" },
                { "kind": "body-path", "target": "Payload", "operator": "contains", "expected": "berth 4" }
              ],
              "timeoutMs": 5000
            }
            """, FlowJson)!;
        Assert.Equal(3, expectation.Match.Count);
        var result = await watch.AwaitAsync(expectation, TimeSpan.FromSeconds(30), Ct);

        Assert.True(result.Passed, result.Message);
    }

    [Theory]
    [InlineData("Lifecycle", "Events")]
    [InlineData("Log", "Events")]
    public async Task Lifecycle_And_Log_Events_Are_Registered_When_The_Subscribe_Returns(string service, string method)
    {
        var (system, protocol) = Start("sub-" + service);
        await using var owned = system.TerminatesOnDispose();
        await using var subscription = await protocol.SubscribeAsync("akka://embedded", service, method, [], null, Ct);

        if (service == "Log") system.Log.Warning("quay {0} closed", 7);
        else system.ActorOf(Props.Create(() => new Sink()), "pilot").Tell(PoisonPill.Instance);

        await using var frames = subscription.ReadFramesAsync(Ct).GetAsyncEnumerator(Ct);
        while (true)
        {
            Assert.True(await frames.MoveNextAsync(), "the stream ended");
            if (frames.Current.Contains(service == "Log" ? "quay 7 closed" : "/user/pilot", StringComparison.Ordinal)) break;
        }
    }

    [Fact]
    public async Task Disposing_The_Subscription_Ends_Its_Frames()
    {
        var (system, protocol) = Start("sub-dispose");
        await using var owned = system.TerminatesOnDispose();
        var subscription = await protocol.SubscribeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MonitorMethodName, [], null, Ct);
        await using var frames = subscription.ReadFramesAsync(Ct).GetAsyncEnumerator(Ct);

        await subscription.DisposeAsync();

        // What arrived before the dispose is still read; then the frames end.
        while (await frames.MoveNextAsync()) { }
    }

    [Fact]
    public async Task A_Sampled_Stream_Is_Read_Through_The_Ordinary_Stream()
    {
        var (system, protocol) = Start("sub-sampled");
        await using var owned = system.TerminatesOnDispose();
        await using var subscription = await protocol.SubscribeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.ThroughputMethodName, ["""{ "intervalMs": 100 }"""], null, Ct);

        await using var frames = subscription.ReadFramesAsync(Ct).GetAsyncEnumerator(Ct);
        Assert.True(await frames.MoveNextAsync(), "no throughput sample");
    }

    [Fact]
    public async Task A_Tap_Asked_For_Another_Node_Says_So_Instead_Of_Showing_This_Ones_Actors()
    {
        var (system, protocol) = Start("sub-nodes");
        await using var owned = system.TerminatesOnDispose();
        const string request = """{ "nodes": ["akka.tcp://Quay@10.0.0.2:4053"] }""";

        var frames = await protocol.InvokeStreamAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MonitorMethodName, [request], false, ct: Ct).ToListAsync(Ct);
        await using var subscription = await protocol.SubscribeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MonitorMethodName, [request], null, Ct);
        var subscribed = await subscription.ReadFramesAsync(Ct).ToListAsync(Ct);

        foreach (var frame in new[] { Assert.Single(frames), Assert.Single(subscribed) })
        {
            Assert.Contains("akka.tcp://Quay@10.0.0.2:4053 is another node", frame, StringComparison.Ordinal);
            Assert.Contains("remote tap", frame, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task The_Tap_Declares_Its_Nodes_Field_So_A_Filled_In_Request_Keeps_It()
    {
        var (system, protocol) = Start("sub-schema");
        await using var owned = system.TerminatesOnDispose();
        var method = (await protocol.DiscoverAsync("akka://embedded", false, Ct))
            .Single(s => s.Name == BowireAkkaProtocol.TapServiceName).Methods
            .Single(m => m.Name == BowireAkkaProtocol.MonitorMethodName);

        var nodes = Assert.Single(method.InputType.Fields, f => f.Name == "nodes");
        Assert.True(nodes.IsRepeated);
        Assert.Equal("string", nodes.Type);
    }

    [Fact]
    public async Task A_Tap_Asked_For_This_Node_Taps_As_Usual()
    {
        var (system, protocol) = Start("sub-self");
        await using var owned = system.TerminatesOnDispose();
        var self = ((ExtendedActorSystem)system).Provider.DefaultAddress.ToString();
        var dock = system.ActorOf(Props.Create(() => new Sink()), "dock");
        await dock.Ask<ActorIdentity>(new Identify(null), cancellationToken: Ct);

        await using var subscription = await protocol.SubscribeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MonitorMethodName, [$$"""{ "nodes": ["{{self}}"], "paths": ["/user/dock"] }"""], null, Ct);
        dock.Tell("berth 3");

        await using var frames = subscription.ReadFramesAsync(Ct).GetAsyncEnumerator(Ct);
        Assert.True(await frames.MoveNextAsync());
        Assert.Contains("berth 3", frames.Current, StringComparison.Ordinal);
    }

    private sealed class Forwarder : ReceiveActor
    {
        public Forwarder(IActorRef next) => ReceiveAny(m => next.Tell(m, Self));
    }

    private sealed class Sink : ReceiveActor
    {
        public Sink() => ReceiveAny(_ => { });
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }
}
