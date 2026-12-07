// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>Ask from the workbench (#104): the reply or the timeout, and request and reply paired in the tap.</summary>
public sealed class AskTests
{
    private const string TapHocon = """
        akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        """;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static (ActorSystem System, BowireAkkaExtension Extension, BowireAkkaProtocol Protocol) Start(string name)
    {
        var system = ActorSystem.Create(name, ConfigurationFactory.ParseString(TapHocon));
        var ext = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        ext.EnableTell(TellPolicy.FromTypeInfos(["/user/*"], [TellPolicy.ReflectionTypeInfo(typeof(string))]));
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));
        return (system, ext, protocol);
    }

    private static Task<InvokeResult> Ask(BowireAkkaProtocol protocol, string path, string message, int timeoutMs) =>
        protocol.InvokeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.AskMethodName,
            [JsonSerializer.Serialize(new { path, messageType = "System.String", message, timeoutMs })], false, ct: Ct);

    private static async Task<TappedMessage> Next(ChannelReader<TappedMessage> reader, Func<TappedMessage, bool> match)
    {
        while (true)
        {
            var m = await reader.ReadAsync(Ct);
            if (match(m)) return m;
        }
    }

    [Fact]
    public async Task A_Reply_Comes_Back_With_The_Round_Trip_And_Both_Sides_Carry_One_Correlation()
    {
        var (system, ext, protocol) = Start("ask-reply");
        await using var owned = system.TerminatesOnDispose();
        system.ActorOf(Props.Create(() => new Dock()), "echo");
        var reader = ext.Subscribe(out var token);
        try
        {
            var result = await Ask(protocol, "/user/echo", Dock.Ping, 5000);
            Assert.Equal("OK", result.Status);
            using var doc = JsonDocument.Parse(result.Response!);
            var root = doc.RootElement;
            Assert.False(root.GetProperty("timedOut").GetBoolean());
            Assert.Equal(Dock.Pong, root.GetProperty("reply").GetProperty("Payload").GetString());
            Assert.True(root.GetProperty("roundTripMs").GetDouble() > 0);
            var correlation = root.GetProperty("correlationId").GetString()!;
            Assert.Contains("/temp/", correlation, StringComparison.Ordinal);

            var request = await Next(reader, m => m.CorrelationId == correlation && m.Role == AskRoles.Ask);
            Assert.EndsWith("/user/echo", request.Recipient, StringComparison.Ordinal);
            Assert.Equal(correlation, request.Sender);
            var reply = await Next(reader, m => m.CorrelationId == correlation && m.Role == AskRoles.Reply);
            Assert.Equal(Dock.Pong, reply.Payload);
            Assert.EndsWith("/user/echo", reply.Sender, StringComparison.Ordinal);
            Assert.Equal(correlation, reply.Recipient);
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task No_Reply_In_Time_Is_A_Timeout_And_A_Late_Reply_Still_Finds_Its_Ask()
    {
        var (system, ext, protocol) = Start("ask-late");
        await using var owned = system.TerminatesOnDispose();
        var slow = system.ActorOf(Props.Create(() => new Dock()), "slow");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var gate = new SemaphoreSlim(0);
        slow.Tell(new Dock.Hold(entered, gate));
        await entered.Task.WaitAsync(Ct);
        var reader = ext.Subscribe(out var token);
        try
        {
            // The dock is held, so the ask gives up: the timeout is what is tested here.
            var result = await Ask(protocol, "/user/slow", Dock.Ping, 50);
            Assert.Equal("Timeout", result.Status);
            using var doc = JsonDocument.Parse(result.Response!);
            Assert.True(doc.RootElement.GetProperty("timedOut").GetBoolean());
            Assert.False(doc.RootElement.TryGetProperty("reply", out _));
            var correlation = doc.RootElement.GetProperty("correlationId").GetString()!;

            // Let it answer now: the reply reaches dead letters, addressed to the ask.
            gate.Release();
            var late = await Next(reader, m => m.CorrelationId == correlation && m.Role == AskRoles.Reply);
            Assert.True(late.IsDeadLetter);
            Assert.Equal(Dock.Pong, late.Payload);
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task An_Ask_Inside_The_System_Is_Marked_As_One()
    {
        var (system, ext, _) = Start("ask-inside");
        await using var owned = system.TerminatesOnDispose();
        var echo = system.ActorOf(Props.Create(() => new Dock()), "echo");
        var reader = ext.Subscribe(out var token);
        try
        {
            Assert.Equal(Dock.Pong, await echo.Ask<string>(Dock.Ping, Ct));
            var request = await Next(reader, m => m.Role == AskRoles.Ask);
            Assert.EndsWith("/user/echo", request.Recipient, StringComparison.Ordinal);
            Assert.Equal(request.Sender, request.CorrelationId);
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task An_Ask_The_Policy_Does_Not_Allow_Is_Refused()
    {
        var (system, _, protocol) = Start("ask-refused");
        await using var owned = system.TerminatesOnDispose();
        var result = await protocol.InvokeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.AskMethodName,
            ["""{ "path": "/system/anything", "messageType": "System.String", "message": "ping" }"""], false, ct: Ct);
        Assert.Equal("refused", result.Status);
    }

    [Fact]
    public async Task Ask_Is_Listed_Only_Where_Tell_Is_Allowed()
    {
        var (system, _, protocol) = Start("ask-listed");
        await using var owned = system.TerminatesOnDispose();
        var tap = Assert.Single(await protocol.DiscoverAsync("akka://embedded", false, Ct), s => s.Name == BowireAkkaProtocol.TapServiceName);
        var ask = Assert.Single(tap.Methods, m => m.Name == BowireAkkaProtocol.AskMethodName);
        Assert.Equal("Unary", ask.MethodType);

        var plain = ActorSystem.Create("ask-unlisted");
        await using var plainEnds = plain.TerminatesOnDispose();
        var other = new BowireAkkaProtocol();
        other.Initialize(new SingleService(plain));
        var plainTap = Assert.Single(await other.DiscoverAsync("akka://embedded", false, Ct), s => s.Name == BowireAkkaProtocol.TapServiceName);
        Assert.DoesNotContain(plainTap.Methods, m => m.Name == BowireAkkaProtocol.AskMethodName);
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }

#pragma warning disable CA1812 // Akka instantiates it via Props.Create
    private sealed class Dock : UntypedActor
    {
        public const string Ping = "ping";
        public const string Pong = "pong";

        internal sealed record Hold(TaskCompletionSource Entered, SemaphoreSlim Gate);

        protected override void OnReceive(object message)
        {
            switch (message)
            {
                case Ping: Sender.Tell(Pong); break;
                case Hold hold:
                    hold.Entered.SetResult();
                    hold.Gate.Wait();
                    break;
            }
        }
    }
#pragma warning restore CA1812
}
