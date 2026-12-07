// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Configuration;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// A form for Tell instead of hand-written JSON (#105): each allowed type is a
/// method of the Tell service, its fields built from the type's JSON type info.
/// </summary>
public sealed class TellFormTests
{
    private static (ActorSystem System, BowireAkkaExtension Ext, BowireAkkaProtocol Plugin) Start(string name)
    {
        var system = ActorSystem.Create(name);
        var ext = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        return (system, ext, plugin);
    }

    private static async Task<BowireServiceInfo?> TellService(BowireAkkaProtocol plugin) =>
        (await plugin.DiscoverAsync("akka://embedded", false, TestContext.Current.CancellationToken))
            .SingleOrDefault(s => s.Name == BowireAkkaProtocol.TellServiceName);

    private static BowireFieldInfo MessageField(BowireMethodInfo method) =>
        method.InputType.Fields.Single(f => f.Name == "message");

    [Fact]
    public async Task Without_Tell_There_Is_No_Tell_Service()
    {
        var (system, _, plugin) = Start("form-off");
        await using var _s = system.TerminatesOnDispose();
        Assert.Null(await TellService(plugin));
    }

    [Fact]
    public async Task Each_Allowed_Type_Is_A_Form_With_The_Names_Its_Json_Carries()
    {
        var (system, ext, plugin) = Start("form-fields");
        await using var _s = system.TerminatesOnDispose();
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], HarborJson.Default.PortCall));

        var method = Assert.Single((await TellService(plugin))!.Methods);
        Assert.Equal("PortCall", method.Name);
        Assert.Equal("Unary", method.MethodType);
        Assert.Equal(["path", "message", "replyTimeoutMs"], method.InputType.Fields.Select(f => f.Name));

        // HarborJson writes snake_case: the form says ship_id, as the message must.
        var fields = MessageField(method).MessageType!.Fields;
        Assert.Equal(["ship_id", "name"], fields.Select(f => f.Name));
        Assert.Equal(["int32", "string"], fields.Select(f => f.Type));
        Assert.True(fields[0].Required);
    }

    [Fact]
    public async Task Enums_Nested_Types_And_Lists_Become_Their_Form_Fields()
    {
        var (system, ext, plugin) = Start("form-shapes");
        await using var _s = system.TerminatesOnDispose();
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], BerthJson.Default.AssignBerth));

        var fields = MessageField(Assert.Single((await TellService(plugin))!.Methods)).MessageType!.Fields.ToDictionary(f => f.Name);

        // Written as names by this context, so the form offers the names.
        Assert.Equal("enum", fields["kind"].Type);
        Assert.Equal(["Container", "Tanker", "Ferry"], fields["kind"].EnumValues!.Select(v => v.Name));
        // A nested type is a nested message.
        Assert.Equal("message", fields["berth"].Type);
        Assert.Equal(["quay", "number"], fields["berth"].MessageType!.Fields.Select(f => f.Name));
        // A list of scalars and a list of messages.
        Assert.True(fields["tugs"].IsRepeated);
        Assert.Equal("string", fields["tugs"].Type);
        Assert.True(fields["alternatives"].IsRepeated);
        Assert.Equal("message", fields["alternatives"].Type);
        Assert.Equal("DateTimeOffset", fields["eta"].SchemaType);
    }

    [Fact]
    public async Task A_Type_That_Contains_Itself_Stops_At_The_Recursion()
    {
        var (system, ext, plugin) = Start("form-recursive");
        await using var _s = system.TerminatesOnDispose();
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], BerthJson.Default.Convoy));

        var convoy = MessageField(Assert.Single((await TellService(plugin))!.Methods)).MessageType!;
        var next = convoy.Fields.Single(f => f.Name == "next");
        Assert.Equal("message", next.Type);
        Assert.Empty(next.MessageType!.Fields);
    }

    [Fact]
    public async Task Sending_From_The_Form_Arrives_Typed()
    {
        var (system, ext, plugin) = Start("form-send");
        await using var _s = system.TerminatesOnDispose();
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], HarborJson.Default.PortCall));
        var arrived = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        system.ActorOf(Props.Create(() => new Collector(arrived)), "dock-1");

        var result = await plugin.InvokeAsync("akka://embedded", BowireAkkaProtocol.TellServiceName, "PortCall",
            ["""{ "path": "/user/dock-1", "message": { "ship_id": 17, "name": "Nordstern" } }"""], false,
            ct: TestContext.Current.CancellationToken);

        Assert.Equal("OK", result.Status);
        Assert.Equal(new PortCall(17, "Nordstern"), await arrived.Task.WaitAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_Form_Cannot_Send_Another_Type_Than_Its_Own()
    {
        // The type is the method; a messageType in the body changes nothing.
        var (system, ext, plugin) = Start("form-smuggle");
        await using var _s = system.TerminatesOnDispose();
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], HarborJson.Default.PortCall));
        var arrived = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        system.ActorOf(Props.Create(() => new Collector(arrived)), "dock-1");

        await plugin.InvokeAsync("akka://embedded", BowireAkkaProtocol.TellServiceName, "PortCall",
            ["""{ "path": "/user/dock-1", "messageType": "System.String", "message": { "ship_id": 3, "name": "x" } }"""], false,
            ct: TestContext.Current.CancellationToken);

        Assert.IsType<PortCall>(await arrived.Task.WaitAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_Form_For_A_Type_The_Host_Does_Not_Allow_Is_Refused()
    {
        var (system, ext, plugin) = Start("form-unknown");
        await using var _s = system.TerminatesOnDispose();
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], HarborJson.Default.PortCall));

        var result = await plugin.InvokeAsync("akka://embedded", BowireAkkaProtocol.TellServiceName, "Binary",
            ["""{ "path": "/user/dock-1", "message": {} }"""], false, ct: TestContext.Current.CancellationToken);
        Assert.Equal("refused", result.Status);
    }

    [Fact]
    public async Task Two_Allowed_Types_Of_One_Name_Are_Told_Apart_By_Their_Full_Names()
    {
        var (system, ext, plugin) = Start("form-names");
        await using var _s = system.TerminatesOnDispose();
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], HarborJson.Default.PortCall, OtherHarborJson.Default.PortCall));

        var names = (await TellService(plugin))!.Methods.Select(m => m.Name).Order(StringComparer.Ordinal);
        Assert.Equal([typeof(Other.PortCall).FullName!, typeof(PortCall).FullName!], names);
    }

    [Fact]
    public async Task The_Types_The_Tap_Saw_Are_Listed_With_Whether_Tell_Allows_Them()
    {
        var hocon = """akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka" """;
        var system = ActorSystem.Create("form-types", ConfigurationFactory.ParseString(hocon));
        await using var systemEnds = system.TerminatesOnDispose();
        var ext = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        ext.EnableTell(TellPolicy.For(["/user/dock-*"], HarborJson.Default.PortCall));
        var arrived = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dock = system.ActorOf(Props.Create(() => new Collector(arrived)), "dock-1");

        // Seen only while somebody watches.
        var reader = ext.Subscribe(null, PayloadFormat.None, out var token);
        try
        {
            dock.Tell(new PortCall(1, "a"));
            dock.Tell("a string");
            var seen = new HashSet<string>(StringComparer.Ordinal);
            await foreach (var tap in reader.ReadAllAsync(TestContext.Current.CancellationToken))
            {
                seen.Add(tap.MessageType);
                if (seen.Contains(typeof(PortCall).FullName!) && seen.Contains(typeof(string).FullName!)) break;
            }
        }
        finally
        {
            ext.Unsubscribe(token);
        }

        var result = await plugin.InvokeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.TypesMethodName,
            [], false, ct: TestContext.Current.CancellationToken);
        using var doc = JsonDocument.Parse(result.Response!);
        var types = doc.RootElement.EnumerateArray().ToDictionary(e => e.GetProperty("type").GetString()!, e => e.GetProperty("tellAllowed").GetBoolean());
        Assert.True(types[typeof(PortCall).FullName!]);
        Assert.False(types[typeof(string).FullName!]);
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

internal enum ShipKind { Container, Tanker, Ferry }

internal sealed record BerthRef(string Quay, int Number);

internal sealed record AssignBerth(ShipKind Kind, BerthRef Berth, List<string> Tugs, List<BerthRef> Alternatives, DateTimeOffset Eta);

internal sealed record Convoy(string Lead, Convoy? Next);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web, UseStringEnumConverter = true)]
[JsonSerializable(typeof(AssignBerth))]
[JsonSerializable(typeof(Convoy))]
internal sealed partial class BerthJson : JsonSerializerContext;

[JsonSerializable(typeof(Other.PortCall))]
internal sealed partial class OtherHarborJson : JsonSerializerContext;
