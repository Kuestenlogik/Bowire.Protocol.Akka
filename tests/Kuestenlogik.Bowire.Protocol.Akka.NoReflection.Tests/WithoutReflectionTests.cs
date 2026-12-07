// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Actor.Setup;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.NoReflection.Tests;

/// <summary>
/// #120 — the tap and Tell where System.Text.Json may not use reflection, as
/// in a trimmed or AOT host: the answers arrive, a registered message type is
/// rendered from its type info, and any other keeps its string rendering.
/// Waits are the streams' own frames and the actors' own messages.
/// </summary>
public sealed class WithoutReflectionTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static ActorSystem Start(string name)
    {
        var config = ConfigurationFactory.ParseString("""
            akka.loglevel = WARNING
            akka.actor.bowire-tap { mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka" }
            bowire.akka.tell {
              paths = ["/user/dock"]
              message-types = ["Kuestenlogik.Bowire.Protocol.Akka.NoReflection.Tests.PortCall"]
            }
            """);
        return ActorSystem.Create(name, BootstrapSetup.Create().WithConfig(config).And(new BowireAkkaSetup(HarborJson.Default.PortCall)));
    }

    private static BowireAkkaProtocol Plugin(ActorSystem system)
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        return plugin;
    }

    private static IActorRef Dock(ActorSystem system, TaskCompletionSource<object>? arrived = null) =>
        system.ActorOf(Props.Create(() => new Collector(arrived)).WithMailbox("akka.actor.bowire-tap"), "dock");

    [Fact]
    public void This_Process_Serializes_Without_Reflection() =>
        Assert.False(JsonSerializer.IsReflectionEnabledByDefault);

    [Fact]
    public async Task The_Tap_Renders_A_Registered_Type_From_Its_Type_Info_And_Any_Other_As_A_String()
    {
        var system = Start("noreflect-tap");
        await using var systemEnds = system.TerminatesOnDispose();
        var dock = Dock(system);
        await using var frames = Plugin(system).InvokeStreamAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MonitorMethodName, ["""{ "paths": ["/user/dock"], "payloadFormat": "auto" }"""], false, ct: Ct)
            .GetAsyncEnumerator(Ct);
        var first = frames.MoveNextAsync().AsTask();

        dock.Tell(new PortCall(17, "Nordstern"));
        Assert.True(await first);
        using (var call = JsonDocument.Parse(frames.Current))
        {
            Assert.Equal(typeof(PortCall).FullName, call.RootElement.GetProperty("MessageType").GetString());
            // The context's snake_case: written from the registered type info.
            Assert.Equal(17, call.RootElement.GetProperty("PayloadJson").GetProperty("ship_id").GetInt32());
        }

        dock.Tell(new Unregistered("Lotse"));
        Assert.True(await frames.MoveNextAsync());
        using var other = JsonDocument.Parse(frames.Current);
        Assert.Contains("Lotse", other.RootElement.GetProperty("Payload").GetString(), StringComparison.Ordinal);
        Assert.False(other.RootElement.TryGetProperty("PayloadJson", out var payload) && payload.ValueKind != JsonValueKind.Null);
    }

    [Fact]
    public async Task Tell_Reads_The_Message_Through_The_Registered_Type_Info()
    {
        var system = Start("noreflect-tell");
        await using var systemEnds = system.TerminatesOnDispose();
        var arrived = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        Dock(system, arrived);
        await using var channel = (await Plugin(system).OpenChannelAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.TellMethodName, false, ct: Ct))!;

        Assert.True(await channel.SendAsync($$"""{ "path": "/user/dock", "messageType": {{JsonSerializer.Serialize(typeof(PortCall).FullName, HarborJson.Default.String)}}, "message": { "ship_id": 17, "name": "Nordstern" } }""", Ct));
        Assert.Equal(new PortCall(17, "Nordstern"), await arrived.Task.WaitAsync(Ct));
    }

    [Fact]
    public async Task The_Mailboxes_Answer_Arrives()
    {
        var system = Start("noreflect-mailboxes");
        await using var systemEnds = system.TerminatesOnDispose();
        // Up, so its mailbox, made with its cell, is in the view.
        await Dock(system).Ask<ActorIdentity>(new Identify(null), Ct);
        var result = await Plugin(system).InvokeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MailboxesMethodName, ["""{ "path": "/user/dock" }"""], false, ct: Ct);

        Assert.Equal("OK", result.Status);
        using var doc = JsonDocument.Parse(result.Response!);
        Assert.Equal("akka://noreflect-mailboxes/user/dock", Assert.Single(doc.RootElement.EnumerateArray()).GetProperty("Path").GetString());
    }

    [Fact]
    public async Task The_Throughput_Answer_Arrives()
    {
        var system = Start("noreflect-throughput");
        await using var systemEnds = system.TerminatesOnDispose();
        var dock = Dock(system);
        await using var frames = Plugin(system).InvokeStreamAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.ThroughputMethodName, ["""{ "intervalMs": 100 }"""], false, ct: Ct)
            .GetAsyncEnumerator(Ct);
        var first = frames.MoveNextAsync().AsTask();
        dock.Tell(new PortCall(1, "Ewer"));

        Assert.True(await first);
        using var doc = JsonDocument.Parse(frames.Current);
        Assert.True(doc.RootElement.TryGetProperty("Actors", out _), frames.Current);
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }

#pragma warning disable CA1812 // instantiated by Akka via Props.Create
    private sealed class Collector(TaskCompletionSource<object>? arrived) : UntypedActor
    {
        protected override void OnReceive(object message) => arrived?.TrySetResult(message);
    }
#pragma warning restore CA1812
}

/// <summary>A message type the host registers with its type info.</summary>
internal sealed record PortCall(int ShipId, string Name);

/// <summary>A message type nobody registered.</summary>
internal sealed record Unregistered(string Pilot);

/// <summary>The host's source-generated context, in snake_case.</summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.SnakeCaseLower)]
[JsonSerializable(typeof(PortCall))]
[JsonSerializable(typeof(string))]
internal sealed partial class HarborJson : JsonSerializerContext;
