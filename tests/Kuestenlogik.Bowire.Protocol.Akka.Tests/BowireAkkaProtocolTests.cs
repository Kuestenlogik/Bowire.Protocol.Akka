// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

// The tap mailbox is defined for the stream test; discovery does not mind it.
public sealed class BowireAkkaProtocolTests() : AkkaTestKit("protocol", ConfigurationFactory.ParseString(TapHocon))
{
    private const string TapHocon = """
        akka.actor.bowire-tap = {
          mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        }
        """;

    [Fact]
    public void Identity_MatchesBowireConventions()
    {
        var plugin = new BowireAkkaProtocol();
        Assert.Equal("akka", plugin.Id);
        Assert.Equal("Akka.NET", plugin.Name);
        Assert.Contains("svg", plugin.IconSvg, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Discover_WithoutActorSystem_ReturnsEmpty()
    {
        // No DI / no Initialize → standalone mode placeholder; nothing
        // to surface yet.
        var plugin = new BowireAkkaProtocol();
        var services = await plugin.DiscoverAsync(
            "akka://embedded", false, TestContext.Current.CancellationToken);
        Assert.Empty(services);
    }

    [Fact]
    public async Task Discover_WithActorSystem_ReturnsTapService()
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(BuildSp(Sys));

        var services = await plugin.DiscoverAsync(
            "akka://embedded", false, TestContext.Current.CancellationToken);

        var tap = Assert.Single(services, s => s.Name == BowireAkkaProtocol.TapServiceName);
        Assert.Equal(BowireAkkaProtocol.TapServiceName, tap.Name);
        var monitor = Assert.Single(tap.Methods, m => m.Name == BowireAkkaProtocol.MonitorMethodName);
        Assert.Equal(BowireAkkaProtocol.MonitorMethodName, monitor.Name);
        Assert.True(monitor.ServerStreaming);
    }

    [Fact]
    public async Task InvokeStream_YieldsTappedMessageAsJson()
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(BuildSp(Sys));

        // The first MoveNext subscribes before it waits: a message told after
        // it is seen, which is the handshake.
        await using var stream = plugin.InvokeStreamAsync(
            "akka://embedded",
            BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MonitorMethodName,
            [], false, null, TestContext.Current.CancellationToken).GetAsyncEnumerator(TestContext.Current.CancellationToken);
        var first = stream.MoveNextAsync().AsTask();
        Sys.ActorOf(PingActor.Build().WithMailbox("akka.actor.bowire-tap"), "ping").Tell("hello");

        Assert.True(await first);
        using var doc = JsonDocument.Parse(stream.Current);
        Assert.Equal("System.String", doc.RootElement.GetProperty("MessageType").GetString());
        Assert.Equal("hello", doc.RootElement.GetProperty("Payload").GetString());
    }

    private static ServiceProvider BuildSp(ActorSystem system)
    {
        var services = new ServiceCollection();
        services.AddSingleton(system);
        return services.BuildServiceProvider();
    }

#pragma warning disable CA1812 // Akka instantiates via reflection in Props.Create<T>()
    private sealed class PingActor : UntypedActor
    {
        public static Props Build() => global::Akka.Actor.Props.Create<PingActor>();
        protected override void OnReceive(object message) { /* no-op */ }
    }
#pragma warning restore CA1812
}
