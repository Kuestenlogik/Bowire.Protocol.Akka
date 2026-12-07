// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Kuestenlogik.Bowire.Flows;
using Kuestenlogik.Bowire.Mocking;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #140 — a recorded tap played back into an actor system through Bowire's
/// own <see cref="FlowReplay"/>, as a flow's Replay step runs it: each
/// message is told again to its recipient, through the host's Tell policy.
/// </summary>
public sealed class TapReplayTests
{
    private const string TapHocon = """
        akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        """;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static (ActorSystem System, BowireAkkaProtocol Protocol) Start(string name, params string[] tellPaths)
    {
        var system = ActorSystem.Create(name, ConfigurationFactory.ParseString(TapHocon));
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).EnableTell(TellPolicy.FromTypeInfos(tellPaths,
            [TellPolicy.ReflectionTypeInfo(typeof(string)), TellPolicy.ReflectionTypeInfo(typeof(Berth))]));
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));
        return (system, protocol);
    }

    /// <summary>Record what the dock actors receive: the tap with structured payloads, as a recording's stream step.</summary>
    private static async Task<BowireRecording> RecordAsync()
    {
        var (system, protocol) = Start("replay-source", "/user/dock-*");
        await using var owned = system.TerminatesOnDispose();
        var arrivals = new ConcurrentQueue<object>();
        var dock1 = system.ActorOf(Props.Create(() => new Collector(arrivals)), "dock-1");
        var dock2 = system.ActorOf(Props.Create(() => new Collector(arrivals)), "dock-2");
        // An actor still starting buffers its messages and moves them into its
        // mailbox once started, which is when the tap sees them: wait until
        // both run, so the tap records the messages in the order they are told.
        await Task.WhenAll(dock1.Ask<ActorIdentity>(new Identify(null), cancellationToken: Ct),
            dock2.Ask<ActorIdentity>(new Identify(null), cancellationToken: Ct));
        const string request = """{ "paths": ["/user/dock-*"], "payloadFormat": "properties" }""";

        var frames = new List<BowireRecordingFrame>();
        await using (var subscription = await protocol.SubscribeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MonitorMethodName, [request], null, Ct))
        {
            dock1.Tell("berth 4 free");
            dock2.Tell(new Berth(4, "Nordstern"));
            dock1.Tell("berth 4 taken");
            await foreach (var frame in subscription.ReadFramesAsync(Ct))
            {
                using var doc = JsonDocument.Parse(frame);
                frames.Add(new BowireRecordingFrame { Index = frames.Count, TimestampMs = frames.Count * 10, Data = doc.RootElement.Clone() });
                if (frames.Count == 3) break;
            }
        }

        return new BowireRecording
        {
            Id = "harbour",
            Name = "harbour morning",
            Steps =
            {
                new BowireRecordingStep
                {
                    Id = "tap", CapturedAt = 1_000, Protocol = "akka", ServerUrl = "akka://embedded",
                    Service = BowireAkkaProtocol.TapServiceName, Method = BowireAkkaProtocol.MonitorMethodName,
                    MethodType = "ServerStreaming", Body = request, ReceivedMessages = frames,
                },
            },
        };
    }

    private static BowireProtocolRegistry Registry(BowireAkkaProtocol protocol)
    {
        var registry = new BowireProtocolRegistry();
        registry.Register(protocol);
        return registry;
    }

    [Fact]
    public async Task A_Recorded_Tap_Plays_Back_As_The_Same_Messages_To_The_Same_Actors_In_Order()
    {
        var recording = await RecordAsync();
        var (system, protocol) = Start("replay-target", "/user/dock-*");
        await using var owned = system.TerminatesOnDispose();
        var arrivals = new ConcurrentQueue<object>();
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        system.ActorOf(Props.Create(() => new Collector(arrivals, 3, all)), "dock-1");
        system.ActorOf(Props.Create(() => new Collector(arrivals, 3, all)), "dock-2");
        var registry = Registry(protocol);

        var sends = FlowReplay.SendsOf(recording, registry, new FlowReplaySpec(), out var skipped);
        var outcome = await FlowReplay.PlayAsync(sends, registry, originalPace: true, null, null, null, skipped, Ct);

        Assert.True(outcome.Completed, outcome.Error);
        Assert.Equal(3, outcome.Sent);
        Assert.Equal(0, skipped);
        // Sent in the recorded order; each actor receives its messages in that
        // order. Two actors handle theirs concurrently, so no order across them.
        Assert.Equal(["/user/dock-1", "/user/dock-2", "/user/dock-1"],
            sends.Select(s => JsonDocument.Parse(s.Body).RootElement.GetProperty("path").GetString()));
        await all.Task.WaitAsync(Ct);
        Assert.Equal<object>(["dock-1: berth 4 free", "dock-1: berth 4 taken"], [.. arrivals.Where(a => a.ToString()!.StartsWith("dock-1", StringComparison.Ordinal))]);
        Assert.Equal<object>(["dock-2: " + new Berth(4, "Nordstern")], [.. arrivals.Where(a => a.ToString()!.StartsWith("dock-2", StringComparison.Ordinal))]);
    }

    [Fact]
    public async Task A_Send_The_Policy_Refuses_Stops_The_Playback_And_Says_Why()
    {
        var recording = await RecordAsync();
        // This system lets messages reach dock-1 only.
        var (system, protocol) = Start("replay-refused", "/user/dock-1");
        await using var owned = system.TerminatesOnDispose();
        var arrivals = new ConcurrentQueue<object>();
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        system.ActorOf(Props.Create(() => new Collector(arrivals, 1, first)), "dock-1");
        system.ActorOf(Props.Create(() => new Collector(arrivals)), "dock-2");
        var registry = Registry(protocol);

        var sends = FlowReplay.SendsOf(recording, registry, new FlowReplaySpec(), out var skipped);
        var outcome = await FlowReplay.PlayAsync(sends, registry, originalPace: false, null, null, null, skipped, Ct);

        Assert.False(outcome.Completed);
        Assert.Equal(1, outcome.Sent);
        Assert.Contains("send 2 of 3", outcome.Error, StringComparison.Ordinal);
        Assert.Contains("refused", outcome.Error, StringComparison.Ordinal);
        Assert.Contains("/user/dock-2", outcome.Error, StringComparison.Ordinal);
        Assert.Contains("is not an actor this system allows messages to", outcome.Error, StringComparison.Ordinal);
        Assert.Contains("'/user/dock-2'", outcome.Error, StringComparison.Ordinal); // #146: not escaped as \u0027
        await first.Task.WaitAsync(Ct);
        Assert.Equal<object>(["dock-1: berth 4 free"], [.. arrivals]);
    }

    [Theory]
    [InlineData("""{"Recipient":"akka://h/user/dock-1","Sender":"","MessageType":"System.String","Payload":"x","Timestamp":"2026-12-03T10:00:00Z","IsDeadLetter":true}""")]
    [InlineData("""{"Recipient":"akka://h/user/dock-1","Sender":"","MessageType":"System.String","Payload":"x","Timestamp":"2026-12-03T10:00:00Z","Stage":"processed"}""")]
    [InlineData("""{"Recipient":"akka://h/temp/$a","Sender":"","MessageType":"System.String","Payload":"x","Timestamp":"2026-12-03T10:00:00Z","Role":"reply"}""")]
    [InlineData("""{"Recipient":"akka://h/system/log","Sender":"","MessageType":"System.String","Payload":"x","Timestamp":"2026-12-03T10:00:00Z"}""")]
    [InlineData("""{"Recipient":"akka://h/user/dock-1","Sender":"","MessageType":"Harbour.Berth","Payload":"Berth { }","Timestamp":"2026-12-03T10:00:00Z"}""")]
    [InlineData("""not json""")]
    public void A_Frame_That_Is_Not_A_Received_Message_Or_Cannot_Be_Rebuilt_Is_Not_Sent(string frame)
    {
        Assert.Null(new BowireAkkaProtocol().SendFor(BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName, frame));
    }

    [Fact]
    public void An_Asked_Message_Is_Asked_Again()
    {
        var send = new BowireAkkaProtocol().SendFor(BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName,
            """{"Recipient":"akka://h/user/pilot","Sender":"akka://h/temp/$b","MessageType":"System.String","Payload":"eta?","Timestamp":"2026-12-03T10:00:00Z","Role":"ask","CorrelationId":"akka://h/temp/$b"}""");

        Assert.NotNull(send);
        Assert.Equal(BowireAkkaProtocol.AskMethodName, send.Method);
        Assert.Equal("""{"path":"/user/pilot","messageType":"System.String","message":"eta?"}""", send.Body);
    }

    internal sealed record Berth(int Number, string Ship);

    private sealed class Collector : ReceiveActor
    {
        public Collector(ConcurrentQueue<object> arrivals, int expected = int.MaxValue, TaskCompletionSource? done = null) =>
            ReceiveAny(m =>
            {
                arrivals.Enqueue($"{Self.Path.Name}: {m}");
                if (arrivals.Count >= expected) done?.TrySetResult();
            });
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }
}
