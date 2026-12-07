// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Akka.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #118 — what the tapped messages would do on the wire: the serializer per
/// type, whether samples serialize and read back, and their sizes against the
/// maximum frame size. Waits are the stream's own reports.
/// </summary>
public sealed class SerializationTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static ActorSystem Start(string name, string extra = "") => ActorSystem.Create(name, ConfigurationFactory.ParseString($$"""
        akka.loglevel = WARNING
        akka.actor.bowire-tap { mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka" }
        akka.actor.serializers.harbor = "Kuestenlogik.Bowire.Protocol.Akka.Tests.HarborSerializer, Kuestenlogik.Bowire.Protocol.Akka.Tests"
        akka.actor.serialization-bindings { "Kuestenlogik.Bowire.Protocol.Akka.Tests.BoundCall, Kuestenlogik.Bowire.Protocol.Akka.Tests" = harbor }
        {{extra}}
        """));

    private static IActorRef Dock(ActorSystem system) =>
        system.ActorOf(Props.Create<Sink>().WithMailbox("akka.actor.bowire-tap"), "dock");

    private static IAsyncEnumerator<string> Reports(ActorSystem system, string body)
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        return plugin.InvokeStreamAsync("akka://embedded", SerializationMethods.ServiceName, SerializationMethods.ReportMethodName,
            [body], false, ct: Ct).GetAsyncEnumerator(Ct);
    }

    // Reports until every named type has the samples asked for.
    private static async Task<Dictionary<string, JsonElement>> Until(IAsyncEnumerator<string> reports, params (string Type, int Sampled)[] wanted)
    {
        while (true)
        {
            Assert.True(await reports.MoveNextAsync(), "the stream ended");
            using var doc = JsonDocument.Parse(reports.Current);
            var types = doc.RootElement.GetProperty("types").EnumerateArray()
                .ToDictionary(t => t.GetProperty("type").GetString()!, t => t.Clone(), StringComparer.Ordinal);
            if (wanted.All(w => types.TryGetValue(w.Type, out var t) && t.GetProperty("sampled").GetInt32() >= w.Sampled)) return types;
        }
    }

    private static string[] Findings(JsonElement type) =>
        [.. type.GetProperty("findings").EnumerateArray().Select(f => f.GetString()!)];

    [Fact]
    public async Task A_Type_The_Host_Bound_Is_Bound_On_Purpose_And_One_It_Did_Not_Falls_Back()
    {
        var system = Start("ser-bound");
        await using var systemEnds = system.TerminatesOnDispose();
        var dock = Dock(system);
        await using var reports = Reports(system, """{ "intervalMs": 100 }""");
        var first = reports.MoveNextAsync().AsTask();
        // The first report is the handshake: the stream samples from then on.
        Assert.True(await first);

        dock.Tell(new BoundCall("Nordstern"));
        dock.Tell(new PortCall(17, "Nordstern"));
        var types = await Until(reports, (typeof(BoundCall).FullName!, 1), (typeof(PortCall).FullName!, 1));

        var bound = types[typeof(BoundCall).FullName!];
        Assert.True(bound.GetProperty("boundOnPurpose").GetBoolean());
        Assert.Equal(typeof(HarborSerializer).FullName, bound.GetProperty("serializer").GetString());
        Assert.Empty(Findings(bound));
        Assert.Equal("Nordstern".Length, bound.GetProperty("maxBytes").GetInt64());

        var unbound = types[typeof(PortCall).FullName!];
        Assert.False(unbound.GetProperty("boundOnPurpose").GetBoolean());
        Assert.Equal([SerializationFindings.DefaultSerializer], Findings(unbound));
        Assert.Equal(0, unbound.GetProperty("failed").GetInt32());
    }

    [Fact]
    public async Task A_Type_That_Will_Not_Serialize_Is_Reported_With_The_Error()
    {
        var system = Start("ser-fails");
        await using var systemEnds = system.TerminatesOnDispose();
        var dock = Dock(system);
        await using var reports = Reports(system, """{ "intervalMs": 100 }""");
        Assert.True(await reports.MoveNextAsync());

        dock.Tell(new Unwireable());
        var type = (await Until(reports, (typeof(Unwireable).FullName!, 1)))[typeof(Unwireable).FullName!];

        Assert.Contains(SerializationFindings.Fails, Findings(type));
        Assert.Equal(1, type.GetProperty("failed").GetInt32());
        Assert.Contains("not for the wire", type.GetProperty("error").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Sizes_Are_Held_Against_The_Maximum_Frame_Size()
    {
        var system = Start("ser-frame", "akka.remote.dot-netty.tcp.maximum-frame-size = 1000b");
        await using var systemEnds = system.TerminatesOnDispose();
        var dock = Dock(system);
        await using var reports = Reports(system, """{ "intervalMs": 100, "nearPercent": 50 }""");
        Assert.True(await reports.MoveNextAsync());

        // The bound serializer writes the text as it is: its size is the length.
        dock.Tell(new BoundCall(new string('x', 600)));
        dock.Tell(new BoundCall(new string('y', 1200)));
        dock.Tell(new Cargo(new string('z', 700)));
        var types = await Until(reports, (typeof(BoundCall).FullName!, 2), (typeof(Cargo).FullName!, 1));

        Assert.Contains(SerializationFindings.ExceedsFrameSize, Findings(types[typeof(BoundCall).FullName!]));
        Assert.Equal(1200, types[typeof(BoundCall).FullName!].GetProperty("maxBytes").GetInt64());
        Assert.Equal(900, types[typeof(BoundCall).FullName!].GetProperty("averageBytes").GetInt64());
        var cargo = Findings(types[typeof(Cargo).FullName!]);
        Assert.True(cargo.Contains(SerializationFindings.NearFrameSize) || cargo.Contains(SerializationFindings.ExceedsFrameSize), string.Join(",", cargo));
        using var report = JsonDocument.Parse(reports.Current);
        Assert.Equal(1000, report.RootElement.GetProperty("maximumFrameSize").GetInt64());
    }

    [Fact]
    public async Task Only_The_First_And_Then_Every_Nth_Message_Is_Sampled()
    {
        var system = Start("ser-every");
        await using var systemEnds = system.TerminatesOnDispose();
        var dock = Dock(system);
        await using var reports = Reports(system, """{ "intervalMs": 100, "first": 2, "every": 5 }""");
        Assert.True(await reports.MoveNextAsync());

        for (var i = 0; i < 10; i++) dock.Tell(new BoundCall("m" + i));
        // Seen 10: the first two, then the 5th and the 10th.
        while (true)
        {
            var type = (await Until(reports, (typeof(BoundCall).FullName!, 4)))[typeof(BoundCall).FullName!];
            if (type.GetProperty("seen").GetInt64() < 10) continue;
            Assert.Equal(4, type.GetProperty("sampled").GetInt32());
            break;
        }
    }

    [Fact]
    public async Task Nothing_Is_Sampled_Once_The_Stream_Is_Closed()
    {
        var system = Start("ser-closed");
        await using var systemEnds = system.TerminatesOnDispose();
        var extension = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        await using (var reports = Reports(system, """{ "intervalMs": 100 }"""))
        {
            Assert.True(await reports.MoveNextAsync());
            Assert.True(extension.HasSubscribers);
        }
        Assert.False(extension.HasSubscribers);
    }

    [Theory]
    [InlineData(null, 2000, 5, 100, 80)]
    [InlineData("""{ "intervalMs": 5, "first": -1, "every": -3, "nearPercent": 0 }""", 100, 0, 0, 1)]
    [InlineData("""{ "intervalMs": 999999, "first": 5000, "nearPercent": 300 }""", 60000, 1000, 100, 100)]
    [InlineData("[]", 2000, 5, 100, 80)]
    public void A_Request_Out_Of_Range_Falls_Back_Rather_Than_Failing(string? body, int intervalMs, int first, int every, int near)
    {
        var request = SerializationMethods.ReadRequest(body is null ? [] : [body]);
        Assert.Equal((TimeSpan.FromMilliseconds(intervalMs), first, every, near), (request.Interval, request.First, request.Every, request.NearPercent));
    }

    [Fact]
    public async Task The_Report_Is_Offered_As_A_Stream()
    {
        var system = Start("ser-discover");
        await using var systemEnds = system.TerminatesOnDispose();
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        var services = await plugin.DiscoverAsync("akka://embedded", false, Ct);
        var method = Assert.Single(Assert.Single(services, s => s.Name == SerializationMethods.ServiceName).Methods);
        Assert.Equal(SerializationMethods.ReportMethodName, method.Name);
        Assert.True(method.ServerStreaming);
    }

#pragma warning disable CA1812 // instantiated by Akka via Props.Create
    private sealed class Sink : ReceiveActor
    {
        public Sink() => ReceiveAny(_ => { });
    }
#pragma warning restore CA1812

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }
}

/// <summary>A message the test host binds to its own serializer.</summary>
internal sealed record BoundCall(string Text);

/// <summary>A message nobody bound.</summary>
internal sealed record Cargo(string Load);

/// <summary>A message whose serialization throws.</summary>
internal sealed class Unwireable
{
    private readonly string _reason = "not for the wire";

    /// <summary>Read by the serializer, and refuses.</summary>
    public string State => throw new InvalidOperationException(_reason);
}

/// <summary>The test host's serializer: the text as UTF-8, no more.</summary>
#pragma warning disable CA1812 // instantiated by Akka from the HOCON serializers section
internal sealed class HarborSerializer(ExtendedActorSystem system) : Serializer(system)
{
    /// <inheritdoc />
    public override int Identifier => 9118;

    /// <inheritdoc />
    public override bool IncludeManifest => false;

    /// <inheritdoc />
    public override byte[] ToBinary(object obj) => System.Text.Encoding.UTF8.GetBytes(((BoundCall)obj).Text);

    /// <inheritdoc />
    public override object FromBinary(byte[] bytes, Type type) => new BoundCall(System.Text.Encoding.UTF8.GetString(bytes));
}
#pragma warning restore CA1812
