// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Configuration;
using Akka.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Bowire.Protocol.Akka.Hosting.Tests;

internal sealed record Ping(string Text);

internal sealed record Pong(string Text);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(Ping))]
internal sealed partial class HostingJson : JsonSerializerContext;

/// <summary>Answers a <see cref="Ping"/> with a <see cref="Pong"/>; the key it is registered under, too.</summary>
internal sealed class OrdersActor : ReceiveActor
{
    public OrdersActor() => Receive<Ping>(p => Sender.Tell(new Pong(p.Text)));
}

/// <summary>
/// A host on Akka.Hosting with <c>WithBowire()</c> (#162): the tap and Tell
/// from code and configuration, the registry's actors named in the tree and
/// offered as Tell targets, and Bowire initialised before the host starts.
/// </summary>
public sealed class WithBowireTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static IHost Build(IDictionary<string, string?> settings, Action<BowireAkkaOptions>? configure)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Configuration.AddInMemoryCollection(settings);
        builder.Services.AddAkka("hosting-" + Guid.NewGuid().ToString("N"), (akka, sp) => akka
            .WithBowire(sp.GetRequiredService<IConfiguration>(), configure)
            .WithActors((system, registry) =>
                registry.Register<OrdersActor>(system.ActorOf(Props.Create(() => new OrdersActor()), "orders"))));
        return builder.Build();
    }

    private static async Task Stop(IHost host)
    {
        // Akka.Hosting terminates the actor system when the host stops: the
        // stop is the handshake, the dispose only frees what is left.
        await host.StopAsync(Ct);
        host.Dispose();
    }

    // An actor made from outside (ActorOf on the system, as Akka.Hosting does)
    // starts behind a placeholder; its own cell, and with it the tap mailbox,
    // comes when the guardian gets to it. An answer from the actor is the sign
    // it is there (#168).
    private static Task<ActorIdentity> Started(ActorSelection actor)
        => actor.Ask<ActorIdentity>(new Identify(null), TimeSpan.FromSeconds(30), Ct);

    private static async Task<JsonElement> Children(BowireAkkaProtocol protocol, string path)
    {
        var result = await protocol.InvokeAsync("akka://embedded", "Tree", "Children",
            [JsonSerializer.Serialize(new { path })], false, ct: Ct);
        Assert.Equal("OK", result.Status);
        using var doc = JsonDocument.Parse(result.Response!);
        return doc.RootElement.Clone();
    }

    private static readonly Dictionary<string, string?> FromConfiguration = new()
    {
        ["Bowire:Akka:TapAllActors"] = "true",
        ["Bowire:Akka:Tell:Paths:0"] = "/user/orders",
    };

    [Fact]
    public async Task Bowire_initialised_before_the_host_starts_sees_the_tap_tell_and_the_registry_name()
    {
        using var host = Build(FromConfiguration, o => o.Tell.Types.Add(HostingJson.Default.Ping));
        // As MapBowire does it: the plugin is initialised before the host
        // runs its hosted services, which is when Akka.Hosting starts actors.
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(host.Services);
        // StartAsync returns once Akka.Hosting ran its actor starters and
        // startup tasks: the handshake that the registry is filled.
        await host.StartAsync(Ct);
        try
        {
            await Started(host.Services.GetRequiredService<ActorSystem>().ActorSelection("/user/orders"));
            var page = await Children(protocol, "/user");
            var orders = Assert.Single(page.GetProperty("nodes").EnumerateArray(), n => n.GetProperty("name").GetString() == "orders");
            Assert.True(orders.GetProperty("tapped").GetBoolean());
            Assert.True(orders.GetProperty("tellAllowed").GetBoolean());
            Assert.Equal(["OrdersActor"], orders.GetProperty("names").EnumerateArray().Select(n => n.GetString()));

            var services = await protocol.DiscoverAsync("akka://embedded", false, Ct);
            var ask = services.Single(s => s.Name == BowireAkkaProtocol.TapServiceName).Methods.Single(m => m.Name == BowireAkkaProtocol.AskMethodName);
            var path = ask.InputType.Fields.Single(f => f.Name == "path");
            Assert.Equal("/user/orders", path.Example);
            Assert.Contains("OrdersActor = /user/orders", path.Description, StringComparison.Ordinal);

            // The type registered in code is sent and read without being named anywhere else.
            var messageType = Assert.Single(ask.InputType.Fields.Single(f => f.Name == "messageType").EnumValues!).Name;
            var reply = await protocol.InvokeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.AskMethodName,
                [JsonSerializer.Serialize(new { path = "/user/orders", messageType, message = new { text = "berth 4" }, timeoutMs = 5000 })], false, ct: Ct);
            Assert.Equal("OK", reply.Status);
            Assert.Contains("berth 4", reply.Response, StringComparison.Ordinal);
        }
        finally
        {
            await Stop(host);
        }
    }

    [Fact]
    public async Task Code_changes_what_the_configuration_says_and_without_tap_all_only_the_named_mailbox_taps()
    {
        using var host = Build(FromConfiguration, o =>
        {
            o.TapAllActors = false;
            o.Tell.Paths.Clear();
        });
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(host.Services);
        await host.StartAsync(Ct);
        try
        {
            var orders = Assert.Single((await Children(protocol, "/user")).GetProperty("nodes").EnumerateArray(),
                n => n.GetProperty("name").GetString() == "orders");
            Assert.False(orders.GetProperty("tapped").GetBoolean());
            Assert.False(orders.GetProperty("tellAllowed").GetBoolean());
            Assert.Equal(["OrdersActor"], orders.GetProperty("names").EnumerateArray().Select(n => n.GetString()));

            var system = host.Services.GetRequiredService<ActorSystem>();
            Assert.Null(BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).TellPolicy);
            // The named mailbox is still there for an actor that asks for it.
            var asking = system.ActorOf(Props.Create(() => new OrdersActor()).WithMailbox("akka.actor.bowire-tap"), "asking");
            await Started(system.ActorSelection(asking.Path));
            var tapped = Assert.Single((await Children(protocol, "/user")).GetProperty("nodes").EnumerateArray(),
                n => n.GetProperty("name").GetString() == "asking");
            Assert.True(tapped.GetProperty("tapped").GetBoolean());
            Assert.False(tapped.TryGetProperty("names", out _));
            system.Stop(asking);
        }
        finally
        {
            await Stop(host);
        }
    }

    [Fact]
    public async Task Options_give_the_actor_system_the_settings_the_hocon_section_gives()
    {
        const string Hocon = """
            akka.actor.bowire-tap.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
            akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
            akka.actor.mailbox.requirements {
              "Akka.Dispatch.IUnboundedDequeBasedMessageQueueSemantics" = akka.actor.bowire-tap
            }
            bowire.akka.tell {
              paths = ["/user/orders", "/user/dock-*"]
              message-types = ["Kuestenlogik.Bowire.Protocol.Akka.Hosting.Tests.Ping, Kuestenlogik.Bowire.Protocol.Akka.Hosting.Tests"]
            }
            """;
        var options = new BowireAkkaOptions { TapAllActors = true };
        options.Tell.Paths.Add("/user/orders");
        options.Tell.Paths.Add("/user/dock-*");
        options.Tell.Types.Add(HostingJson.Default.Ping);
        var generated = ConfigurationFactory.ParseString(BowireAkkaHocon.For(options));
        var written = ConfigurationFactory.ParseString(Hocon);

        foreach (var key in new[] { "akka.actor.bowire-tap.mailbox-type", "akka.actor.default-mailbox.mailbox-type" })
            Assert.Equal(written.GetString(key), generated.GetString(key));
        Assert.Equal(
            written.GetConfig("akka.actor.mailbox.requirements").AsEnumerable().Select(e => (e.Key, e.Value.GetString())),
            generated.GetConfig("akka.actor.mailbox.requirements").AsEnumerable().Select(e => (e.Key, e.Value.GetString())));
        Assert.Equal(written.GetStringList("bowire.akka.tell.paths"), generated.GetStringList("bowire.akka.tell.paths"));
        Assert.Equal(written.GetStringList("bowire.akka.tell.message-types"), generated.GetStringList("bowire.akka.tell.message-types"));

        // And the plugin reads both into the same policy.
        using var fromHocon = ActorSystem.Create("hocon-" + Guid.NewGuid().ToString("N"),
            BootstrapSetup.Create().WithConfig(written).And(new BowireAkkaSetup(HostingJson.Default.Ping)));
        using var fromOptions = ActorSystem.Create("options-" + Guid.NewGuid().ToString("N"),
            BootstrapSetup.Create().WithConfig(generated).And(new BowireAkkaSetup(HostingJson.Default.Ping)));
        try
        {
            var a = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)fromHocon).TellPolicy!;
            var b = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)fromOptions).TellPolicy!;
            Assert.Equal(a.Paths, b.Paths);
            Assert.Equal(a.MessageTypes.Keys.Order(StringComparer.Ordinal), b.MessageTypes.Keys.Order(StringComparer.Ordinal));
        }
        finally
        {
            await Task.WhenAll(fromHocon.Terminate(), fromOptions.Terminate());
        }
    }

    [Fact]
    public void Configuration_is_read_key_by_key_and_a_section_as_it_is()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Bowire:Akka:TapAllActors"] = "true",
            ["Bowire:Akka:Tell:Paths:0"] = "/user/a",
            ["Bowire:Akka:Tell:Paths:1"] = " ",
            ["Bowire:Akka:Tell:MessageTypes:0"] = "Harbor.Ping, Harbor",
            ["Other:TapAllActors"] = "true",
        }).Build();

        var whole = BowireAkkaOptions.From(BowireAkkaHostingExtensions.SectionOf(configuration));
        Assert.True(whole.TapAllActors);
        Assert.Equal(["/user/a"], whole.Tell.Paths);
        Assert.Equal(["Harbor.Ping, Harbor"], whole.Tell.MessageTypes);

        var other = BowireAkkaOptions.From(BowireAkkaHostingExtensions.SectionOf(configuration.GetSection("Other")));
        Assert.True(other.TapAllActors);
        Assert.Empty(other.Tell.Paths);

        Assert.False(BowireAkkaOptions.From(null).TapAllActors);
    }

    [Fact]
    public void Tell_is_written_only_with_paths_and_types_and_hocon_strings_are_escaped()
    {
        var paths = new BowireAkkaOptions();
        paths.Tell.Paths.Add("/user/a");
        Assert.DoesNotContain("bowire.akka.tell", BowireAkkaHocon.For(paths), StringComparison.Ordinal);

        Assert.Equal("\"a\\\"b\\\\c\"", BowireAkkaHocon.Quote("a\"b\\c"));
        Assert.Throws<ArgumentException>(() => BowireAkkaHocon.Quote("a\nb"));
    }

    private abstract class Handler<T>;

    [Fact]
    public void Registry_keys_are_named_by_their_type_and_by_full_name_where_two_share_a_name()
    {
        var a = ActorRefs.Nobody;
        var names = BowireAkkaHostingExtensions.RegistryNames(
        [
            new(typeof(OrdersActor), a),
            new(typeof(Handler<int>), a),
            new(typeof(Ping), a),
            new(typeof(Other.Ping), a),
        ]).Select(n => n.Key).ToList();

        Assert.Contains("OrdersActor", names);
        Assert.Contains("Handler", names);
        Assert.Contains(typeof(Ping).FullName, names);
        Assert.Contains(typeof(Other.Ping).FullName, names);
    }
}
