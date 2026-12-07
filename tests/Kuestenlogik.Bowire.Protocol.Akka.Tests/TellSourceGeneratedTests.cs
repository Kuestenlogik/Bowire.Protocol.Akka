// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Actor.Setup;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// Tell without reflection (#90): allowed types listed with their
/// source-generated JSON type info, in code and through HOCON.
/// </summary>
/// <remarks>
/// The context writes snake_case, which the reflection path's web defaults do
/// not read: <c>ship_id</c> arriving as 17 shows that the message went through
/// the registered type info, not through reflection.
/// </remarks>
public sealed class TellSourceGeneratedTests
{
    private const string SnakeCaseCall = """{ "ship_id": 17, "name": "Nordstern" }""";

    private static string Request(string message, string type = "Kuestenlogik.Bowire.Protocol.Akka.Tests.PortCall") =>
        $$"""{ "path": "/user/dock-1", "messageType": {{JsonSerializer.Serialize(type)}}, "message": {{message}} }""";

    private static async Task<PortCall> TellAndReceive(ActorSystem system, BowireAkkaProtocol plugin)
    {
        var arrived = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        system.ActorOf(Props.Create(() => new Collector(arrived)), "dock-1");
        await using var channel = (await plugin.OpenChannelAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.TellMethodName, false, ct: TestContext.Current.CancellationToken))!;

        Assert.True(await channel.SendAsync(Request(SnakeCaseCall), TestContext.Current.CancellationToken));
        return Assert.IsType<PortCall>(await arrived.Task.WaitAsync(TestContext.Current.CancellationToken));
    }

    private static BowireAkkaProtocol Plugin(ActorSystem system)
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        return plugin;
    }

    [Fact]
    public async Task A_Policy_Of_Source_Generated_Types_Reads_The_Message_Through_Them()
    {
        var system = ActorSystem.Create("tell-sourcegen");
        await using var systemEnds = system.TerminatesOnDispose();
        var ext = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], HarborJson.Default.PortCall));

        Assert.Equal([typeof(PortCall).FullName], ext.TellPolicy!.MessageTypes.Keys);
        Assert.Equal(new PortCall(17, "Nordstern"), await TellAndReceive(system, Plugin(system)));
    }

    [Theory]
    [InlineData("Kuestenlogik.Bowire.Protocol.Akka.Tests.PortCall")]
    [InlineData("Kuestenlogik.Bowire.Protocol.Akka.Tests.PortCall, Kuestenlogik.Bowire.Protocol.Akka.Tests")]
    [InlineData("Kuestenlogik.Bowire.Protocol.Akka.Tests.PortCall, Kuestenlogik.Bowire.Protocol.Akka.Tests, Version=1.0.0.0, Culture=neutral, PublicKeyToken=null")]
    public async Task A_Hocon_Name_The_Host_Registered_Is_Read_Through_Its_Type_Info(string name)
    {
        var config = ConfigurationFactory.ParseString($$"""
            bowire.akka.tell {
              paths = ["/user/dock-*"]
              message-types = [{{JsonSerializer.Serialize(name)}}]
            }
            """);
        var setup = BootstrapSetup.Create().WithConfig(config).And(new BowireAkkaSetup(HarborJson.Default.PortCall));
        var system = ActorSystem.Create("tell-hocon-sourcegen", setup);
        await using var systemEnds = system.TerminatesOnDispose();

        Assert.Equal(new PortCall(17, "Nordstern"), await TellAndReceive(system, Plugin(system)));
    }

    [Fact]
    public async Task Registering_A_Type_Allows_Nothing_The_Hocon_Section_Does_Not_Name()
    {
        var setup = BootstrapSetup.Create().And(new BowireAkkaSetup(HarborJson.Default.PortCall));
        var system = ActorSystem.Create("tell-registered-only", setup);
        await using var systemEnds = system.TerminatesOnDispose();
        Assert.Null(BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).TellPolicy);
    }

    [Fact]
    public async Task A_Hocon_Name_The_Host_Did_Not_Register_Still_Resolves_By_Reflection()
    {
        // The fallback for hosts that are neither trimmed nor AOT, as before #90.
        var config = ConfigurationFactory.ParseString($$"""
            bowire.akka.tell {
              paths = ["/user/dock-*"]
              message-types = [{{JsonSerializer.Serialize(typeof(PortCall).AssemblyQualifiedName)}}]
            }
            """);
        var setup = BootstrapSetup.Create().WithConfig(config).And(new BowireAkkaSetup());
        var system = ActorSystem.Create("tell-hocon-fallback", setup);
        await using var systemEnds = system.TerminatesOnDispose();
        Assert.Equal([typeof(PortCall).FullName], BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).TellPolicy!.MessageTypes.Keys);
    }

    [Fact]
    public void A_Source_Generated_Policy_Needs_A_Path_And_A_Type()
    {
        Assert.Throws<ArgumentException>(() => TellPolicy.For([], HarborJson.Default.PortCall));
        Assert.Throws<ArgumentException>(() => TellPolicy.For(["/user/a"]));
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }

#pragma warning disable CA1812 // instantiated by Akka via Props.Create
    private sealed class Collector(TaskCompletionSource<object> arrived) : UntypedActor
    {
        protected override void OnReceive(object message) => arrived.TrySetResult(message);
    }
#pragma warning restore CA1812
}

/// <summary>A host's source-generated context, here in snake_case.</summary>
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.SnakeCaseLower)]
[JsonSerializable(typeof(PortCall))]
internal sealed partial class HarborJson : JsonSerializerContext;
