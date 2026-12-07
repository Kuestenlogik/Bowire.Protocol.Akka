// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Akka.Routing;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #108 — the routers of a system and how one spreads its messages over its
/// routees. Waits are the stream's own reports and the actors' own answers.
/// </summary>
public sealed class RouterTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static ActorSystem Start(string name) => ActorSystem.Create(name, ConfigurationFactory.ParseString("""
        akka.loglevel = WARNING
        akka.actor.bowire-tap { mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka" }
        akka.actor.deployment {
          /configured { router = round-robin-pool, nr-of-instances = 2 }
        }
        """));

    private static Props Tapped => Props.Create<Sink>().WithMailbox("akka.actor.bowire-tap");

    private static BowireAkkaProtocol Plugin(ActorSystem system)
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        return plugin;
    }

    // A router answers GetRoutees once its routees are in place.
    private static Task<Routees> Up(IActorRef router) => router.Ask<Routees>(GetRoutees.Instance, Ct);

    private static async Task<JsonElement> List(ActorSystem system, string body)
    {
        var result = await Plugin(system).InvokeAsync("akka://embedded", RouterMethods.ServiceName, RouterMethods.ListMethodName,
            [body], false, ct: Ct);
        Assert.Equal("OK", result.Status);
        using var doc = JsonDocument.Parse(result.Response!);
        return doc.RootElement.Clone();
    }

    [Fact]
    public async Task The_Routers_Are_Listed_With_Their_Kind_And_Routees_And_Nothing_Else()
    {
        var system = Start("routers-list");
        await using var systemEnds = system.TerminatesOnDispose();
        await Up(system.ActorOf(Tapped.WithRouter(new RoundRobinPool(3)), "workers"));
        var a = system.ActorOf(Tapped, "berth-a");
        var b = system.ActorOf(Tapped, "berth-b");
        await Up(system.ActorOf(new RoundRobinGroup(a.Path.ToStringWithoutAddress(), b.Path.ToStringWithoutAddress()).Props(), "berths"));
        // Deployed in the configuration: the router comes from there, not from the props.
        await Up(system.ActorOf(Tapped.WithRouter(FromConfig.Instance), "configured"));

        var routers = (await List(system, "{}")).GetProperty("routers").EnumerateArray()
            .ToDictionary(r => r.GetProperty("path").GetString()!, StringComparer.Ordinal);

        Assert.Equal(["/user/berths", "/user/configured", "/user/workers"], routers.Keys.Order(StringComparer.Ordinal));
        Assert.Equal("pool", routers["/user/workers"].GetProperty("kind").GetString());
        Assert.Equal(typeof(RoundRobinPool).FullName, routers["/user/workers"].GetProperty("routerType").GetString());
        Assert.Equal(3, routers["/user/workers"].GetProperty("routees").GetInt32());
        Assert.Equal("group", routers["/user/berths"].GetProperty("kind").GetString());
        Assert.Equal(2, routers["/user/berths"].GetProperty("routees").GetInt32());
        Assert.Equal(2, routers["/user/configured"].GetProperty("routees").GetInt32());
    }

    [Fact]
    public async Task The_List_Goes_Page_By_Page_From_A_Token_That_Names_A_Position()
    {
        var system = Start("routers-pages");
        await using var systemEnds = system.TerminatesOnDispose();
        foreach (var name in new[] { "r-1", "r-2", "r-3" })
        {
            await Up(system.ActorOf(Tapped.WithRouter(new RoundRobinPool(1)), name));
        }

        var first = await List(system, """{ "pageSize": 2 }""");
        Assert.Equal(["/user/r-1", "/user/r-2"], first.GetProperty("routers").EnumerateArray().Select(r => r.GetProperty("path").GetString()));
        var token = first.GetProperty("nextPageToken").GetString();

        // A router that starts before the token is not shown again or makes another one skip.
        await Up(system.ActorOf(Tapped.WithRouter(new RoundRobinPool(1)), "r-0"));
        var second = await List(system, $$"""{ "pageSize": 2, "pageToken": "{{token}}" }""");
        Assert.Equal(["/user/r-3"], second.GetProperty("routers").EnumerateArray().Select(r => r.GetProperty("path").GetString()));
        Assert.False(second.TryGetProperty("nextPageToken", out _));
    }

    [Fact]
    public async Task A_Subtree_That_Does_Not_Exist_Is_Not_Found()
    {
        var system = Start("routers-missing");
        await using var systemEnds = system.TerminatesOnDispose();
        var result = await Plugin(system).InvokeAsync("akka://embedded", RouterMethods.ServiceName, RouterMethods.ListMethodName,
            ["""{ "path": "/user/nobody" }"""], false, ct: Ct);
        Assert.Equal("NotFound", result.Status);
    }

    [Fact]
    public async Task The_Routees_Report_Shows_How_A_Round_Robin_Pool_Spreads_Its_Messages()
    {
        var system = Start("routers-spread");
        await using var systemEnds = system.TerminatesOnDispose();
        var router = system.ActorOf(Tapped.WithRouter(new RoundRobinPool(3)), "workers");
        await Up(router);
        await using var reports = Plugin(system).InvokeStreamAsync("akka://embedded", RouterMethods.ServiceName,
            RouterMethods.RouteesMethodName, ["""{ "path": "/user/workers", "intervalMs": 100 }"""], false, ct: Ct).GetAsyncEnumerator(Ct);
        // The first MoveNext starts counting before it waits.
        var next = reports.MoveNextAsync();

        for (var i = 0; i < 9; i++) router.Tell(i);

        while (true)
        {
            Assert.True(await next);
            using var doc = JsonDocument.Parse(reports.Current);
            var routees = doc.RootElement.GetProperty("routees").EnumerateArray().ToList();
            if (routees.Sum(r => r.GetProperty("total").GetInt64()) < 9)
            {
                next = reports.MoveNextAsync();
                continue;
            }
            Assert.Equal("/user/workers", doc.RootElement.GetProperty("router").GetString());
            Assert.Equal(3, routees.Count);
            Assert.All(routees, r =>
            {
                Assert.True(r.GetProperty("tapped").GetBoolean());
                Assert.Equal(3, r.GetProperty("total").GetInt64());
                Assert.StartsWith("/user/workers/", r.GetProperty("path").GetString(), StringComparison.Ordinal);
            });
            break;
        }
    }

    [Fact]
    public async Task A_Group_Names_The_Actors_It_Sends_To_And_An_Untapped_One_Is_Not_Counted()
    {
        var system = Start("routers-group");
        await using var systemEnds = system.TerminatesOnDispose();
        var tapped = system.ActorOf(Tapped, "berth-a");
        var plain = system.ActorOf(Props.Create<Sink>(), "berth-b");
        var group = system.ActorOf(new RoundRobinGroup(tapped.Path.ToStringWithoutAddress(), plain.Path.ToStringWithoutAddress()).Props(), "berths");
        await Up(group);
        await using var reports = Plugin(system).InvokeStreamAsync("akka://embedded", RouterMethods.ServiceName,
            RouterMethods.RouteesMethodName, ["""{ "path": "/user/berths", "intervalMs": 100 }"""], false, ct: Ct).GetAsyncEnumerator(Ct);
        var next = reports.MoveNextAsync();
        group.Tell("one");
        group.Tell("two");

        while (true)
        {
            Assert.True(await next);
            using var doc = JsonDocument.Parse(reports.Current);
            var routees = doc.RootElement.GetProperty("routees").EnumerateArray()
                .ToDictionary(r => r.GetProperty("path").GetString()!, r => r.Clone(), StringComparer.Ordinal);
            if (!routees.TryGetValue("/user/berth-a", out var a) || a.GetProperty("total").GetInt64() < 1)
            {
                next = reports.MoveNextAsync();
                continue;
            }
            Assert.Equal(1, a.GetProperty("total").GetInt64());
            var b = routees["/user/berth-b"];
            Assert.False(b.GetProperty("tapped").GetBoolean());
            Assert.False(b.TryGetProperty("total", out _));
            break;
        }
    }

    [Theory]
    [InlineData("/user/nobody")]
    [InlineData("/user/plain")]
    [InlineData(null)]
    public async Task Asking_For_Something_That_Is_No_Router_Says_So_And_Ends(string? path)
    {
        var system = Start("routers-none");
        await using var systemEnds = system.TerminatesOnDispose();
        await system.ActorOf(Tapped, "plain").Ask<ActorIdentity>(new Identify(null), Ct);
        var body = path is null ? "{}" : $$"""{ "path": "{{path}}" }""";
        var frames = new List<string>();
        await foreach (var frame in Plugin(system).InvokeStreamAsync("akka://embedded", RouterMethods.ServiceName,
            RouterMethods.RouteesMethodName, [body], false, ct: Ct))
        {
            frames.Add(frame);
        }
        using var doc = JsonDocument.Parse(Assert.Single(frames));
        Assert.False(string.IsNullOrEmpty(doc.RootElement.GetProperty("reason").GetString()));
    }

    [Theory]
    [InlineData(null, "/user", 100, null)]
    [InlineData("""{ "path": " / ", "pageSize": 5000, "pageToken": "/user/a" }""", "/", 1000, "/user/a")]
    [InlineData("""{ "pageSize": -1 }""", "/user", 100, null)]
    [InlineData("[]", "/user", 100, null)]
    public void A_List_Request_Out_Of_Range_Falls_Back(string? body, string path, int pageSize, string? token) =>
        Assert.Equal((path, pageSize, token), RouterMethods.ReadListRequest(body is null ? [] : [body]));

    [Theory]
    [InlineData(null, null, 2000)]
    [InlineData("""{ "path": "/user/w", "intervalMs": 5 }""", "/user/w", 100)]
    [InlineData("""{ "intervalMs": 999999 }""", null, 60000)]
    public void A_Routees_Request_Out_Of_Range_Falls_Back(string? body, string? path, int intervalMs) =>
        Assert.Equal((path, TimeSpan.FromMilliseconds(intervalMs)), RouterMethods.ReadRouteesRequest(body is null ? [] : [body]));

    [Fact]
    public async Task The_Router_Methods_Are_Offered()
    {
        var system = Start("routers-discover");
        await using var systemEnds = system.TerminatesOnDispose();
        var services = await Plugin(system).DiscoverAsync("akka://embedded", false, Ct);
        var methods = Assert.Single(services, s => s.Name == RouterMethods.ServiceName).Methods;
        Assert.False(Assert.Single(methods, m => m.Name == RouterMethods.ListMethodName).ServerStreaming);
        Assert.True(Assert.Single(methods, m => m.Name == RouterMethods.RouteesMethodName).ServerStreaming);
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
