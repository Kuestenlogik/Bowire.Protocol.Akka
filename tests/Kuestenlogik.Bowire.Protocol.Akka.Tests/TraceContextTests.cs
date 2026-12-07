// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #141 — trace context between Bowire and the actor system: a tapped
/// message carries the trace it was sent in as its top-level
/// <c>traceparent</c>, and a send from the workbench runs inside the call's
/// trace.
/// </summary>
public sealed class TraceContextTests
{
    private const string TapHocon = """
        akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        """;

    private const string CallTrace = "4bf92f3577b34da6a3ce929d0e0e4736";
    private const string CallParent = "00-" + CallTrace + "-00f067aa0ba902b7-01";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static async Task<(ActorSystem System, BowireAkkaExtension Extension, BowireAkkaProtocol Protocol, IActorRef Dock)> Start(string name)
    {
        var system = ActorSystem.Create(name, ConfigurationFactory.ParseString(TapHocon));
        var ext = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        ext.EnableTell(TellPolicy.FromTypeInfos(["/user/dock"], [TellPolicy.ReflectionTypeInfo(typeof(string))]));
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));
        var dock = system.ActorOf(Props.Create(() => new Sink()), "dock");
        // Running before anything is told: a starting actor's messages reach the tap late.
        await dock.Ask<ActorIdentity>(new Identify(null), cancellationToken: Ct);
        return (system, ext, protocol, dock);
    }

    private static async Task<TappedMessage> NextTo(ChannelReader<TappedMessage> reader, string payload)
    {
        while (true)
        {
            var m = await reader.ReadAsync(Ct);
            if (m.Payload == payload) return m;
        }
    }

    private static string TraceIdOf(string traceParent) => traceParent.Split('-')[1];

    [Fact]
    public async Task A_Message_Sent_Inside_An_Activity_Carries_Its_Traceparent()
    {
        var (system, ext, _, dock) = await Start("trace-activity");
        await using var owned = system.TerminatesOnDispose();
        var reader = ext.Subscribe(out var token);
        try
        {
            using (var activity = new Activity("harbour.berth").SetIdFormat(ActivityIdFormat.W3C).Start())
            {
                dock.Tell("berth 4");
                var tapped = await NextTo(reader, "berth 4");
                Assert.Equal(activity.Id, tapped.TraceParent);

                var frame = JsonDocument.Parse(JsonSerializer.Serialize(tapped, TapJson.Default.TappedMessage)).RootElement;
                Assert.Equal(activity.Id, frame.GetProperty("traceparent").GetString());
            }

            dock.Tell("berth 5");
            var untraced = await NextTo(reader, "berth 5");
            Assert.Null(untraced.TraceParent);
            Assert.False(JsonDocument.Parse(JsonSerializer.Serialize(untraced, TapJson.Default.TappedMessage)).RootElement
                .TryGetProperty("traceparent", out _));
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task A_Tell_From_The_Workbench_Runs_In_The_Calls_Trace_And_Leaves_The_Caller_As_It_Was()
    {
        var (system, ext, protocol, _) = await Start("trace-tell");
        await using var owned = system.TerminatesOnDispose();
        var reader = ext.Subscribe(out var token);
        try
        {
            var before = Activity.Current;
            var result = await protocol.InvokeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.TellMethodName,
                ["""{ "path": "/user/dock", "messageType": "System.String", "message": "berth 6" }"""], false,
                new Dictionary<string, string> { ["traceparent"] = CallParent }, Ct);

            Assert.Equal("OK", result.Status);
            Assert.Same(before, Activity.Current);
            var tapped = await NextTo(reader, "berth 6");
            Assert.NotNull(tapped.TraceParent);
            Assert.Equal(CallTrace, TraceIdOf(tapped.TraceParent));
            Assert.NotEqual(CallParent, tapped.TraceParent); // a span of its own under the call's
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task Each_Tell_On_The_Channel_Runs_In_The_Channels_Trace()
    {
        var (system, ext, protocol, _) = await Start("trace-channel");
        await using var owned = system.TerminatesOnDispose();
        var reader = ext.Subscribe(out var token);
        try
        {
            var channel = await protocol.OpenChannelAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
                BowireAkkaProtocol.TellMethodName, false, new Dictionary<string, string> { ["TraceParent"] = CallParent }, Ct);
            Assert.NotNull(channel);
            Assert.True(await channel.SendAsync("""{ "path": "/user/dock", "messageType": "System.String", "message": "berth 7" }""", Ct));
            await channel.CloseAsync(Ct);

            var tapped = await NextTo(reader, "berth 7");
            Assert.Equal(CallTrace, TraceIdOf(tapped.TraceParent!));
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Theory]
    [InlineData(null)]
    [InlineData("not-a-traceparent")]
    public async Task A_Call_Without_A_Valid_Traceparent_Sends_Outside_Any_Trace(string? traceParent)
    {
        var (system, ext, protocol, _) = await Start("trace-none");
        await using var owned = system.TerminatesOnDispose();
        var reader = ext.Subscribe(out var token);
        try
        {
            var metadata = traceParent is null ? null : new Dictionary<string, string> { ["traceparent"] = traceParent };
            await protocol.InvokeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.TellMethodName,
                ["""{ "path": "/user/dock", "messageType": "System.String", "message": "berth 8" }"""], false, metadata, Ct);

            Assert.Null((await NextTo(reader, "berth 8")).TraceParent);
        }
        finally
        {
            ext.Unsubscribe(token);
        }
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
