// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #108 — the dispatchers actors run on, their threads and how many of their
/// actors have messages waiting. Waits are the actors' own answers.
/// </summary>
public sealed class DispatcherTests() : AkkaTestKit("dispatchers", ConfigurationFactory.ParseString(Hocon))
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private const string Hocon = """
        akka.loglevel = WARNING
        harbor-dispatcher {
          type = Dispatcher
          executor = fork-join-executor
          throughput = 7
          fork-join-executor { parallelism-min = 2, parallelism-factor = 1.0, parallelism-max = 2 }
        }
        crane-dispatcher {
          type = PinnedDispatcher
        }
        """;

    private static BowireAkkaProtocol Plugin(ActorSystem system)
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        return plugin;
    }

    private static Task<ActorIdentity> Up(IActorRef actor) => actor.Ask<ActorIdentity>(new Identify(null), Ct);

    private static async Task<JsonElement> List(ActorSystem system, string body = "{}")
    {
        var result = await Plugin(system).InvokeAsync("akka://embedded", DispatcherMethods.ServiceName, DispatcherMethods.ListMethodName,
            [body], false, ct: Ct);
        Assert.Equal("OK", result.Status);
        using var doc = JsonDocument.Parse(result.Response!);
        return doc.RootElement.Clone();
    }

    private static Dictionary<string, JsonElement> ById(JsonElement dispatchers) =>
        dispatchers.EnumerateArray().ToDictionary(d => d.GetProperty("id").GetString()!, StringComparer.Ordinal);

    [Fact]
    public async Task Each_Dispatcher_In_Use_Shows_Its_Executor_Threads_And_Actors()
    {
        var system = Sys;
        await Up(system.ActorOf(Props.Create<Sink>().WithDispatcher("harbor-dispatcher"), "dock-1"));
        await Up(system.ActorOf(Props.Create<Sink>().WithDispatcher("harbor-dispatcher"), "dock-2"));
        await Up(system.ActorOf(Props.Create<Sink>().WithDispatcher("crane-dispatcher"), "crane"));
        await Up(system.ActorOf(Props.Create<Sink>(), "office"));

        var dispatchers = ById((await List(system)).GetProperty("dispatchers"));

        var harbor = dispatchers["harbor-dispatcher"];
        Assert.Equal("fork-join-executor", harbor.GetProperty("executor").GetString());
        Assert.Equal("dedicated", harbor.GetProperty("threads").GetString());
        Assert.Equal(2, harbor.GetProperty("dedicatedThreads").GetInt32());
        Assert.Equal(7, harbor.GetProperty("throughput").GetInt32());
        Assert.Equal(2, harbor.GetProperty("actors").GetInt32());

        var crane = dispatchers["crane-dispatcher"];
        Assert.Equal("dedicated", crane.GetProperty("threads").GetString());
        Assert.Equal(1, crane.GetProperty("dedicatedThreads").GetInt32());

        // The default dispatcher carries the office and the guardians at least.
        var main = dispatchers["akka.actor.default-dispatcher"];
        Assert.Equal("dotnet-thread-pool", main.GetProperty("threads").GetString());
        Assert.False(main.TryGetProperty("dedicatedThreads", out _));
        Assert.True(main.GetProperty("actors").GetInt32() >= 1);
        Assert.Equal(dispatchers.Keys.Order(StringComparer.Ordinal), dispatchers.Keys);
    }

    [Fact]
    public async Task An_Actor_Held_In_A_Message_Shows_Its_Waiting_Messages_On_Its_Dispatcher()
    {
        using var gate = new ManualResetEventSlim(false);
        var system = Sys;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = system.ActorOf(Props.Create(() => new Held(gate, started)).WithDispatcher("harbor-dispatcher"), "held");
        // Up first: Tells to an actor not yet started are moved to its mailbox
        // while the first may already run.
        await Up(held);
        for (var i = 0; i < 4; i++) held.Tell(i);
        // The first is being handled and blocks; three wait.
        await started.Task.WaitAsync(Ct);

        var harbor = ById((await List(system)).GetProperty("dispatchers"))["harbor-dispatcher"];
        Assert.Equal(1, harbor.GetProperty("actorsWithMessages").GetInt32());
        Assert.Equal(3, harbor.GetProperty("queuedMessages").GetInt64());
        gate.Set();
        // Its answer comes after the held messages: the gate is no longer in use when it is disposed.
        await Up(held);
    }

    [Fact]
    public async Task The_List_Goes_Page_By_Page_In_Id_Order()
    {
        var system = Sys;
        await Up(system.ActorOf(Props.Create<Sink>().WithDispatcher("harbor-dispatcher"), "dock"));
        await Up(system.ActorOf(Props.Create<Sink>().WithDispatcher("crane-dispatcher"), "crane"));

        var all = ById((await List(system)).GetProperty("dispatchers")).Keys.ToList();
        var paged = new List<string>();
        string? token = null;
        do
        {
            var page = await List(system, token is null ? """{ "pageSize": 1 }""" : $$"""{ "pageSize": 1, "pageToken": "{{token}}" }""");
            paged.AddRange(page.GetProperty("dispatchers").EnumerateArray().Select(d => d.GetProperty("id").GetString()!));
            token = page.TryGetProperty("nextPageToken", out var t) ? t.GetString() : null;
        }
        while (token is not null);
        Assert.Equal(all, paged);
    }

    [Fact]
    public async Task The_Load_Stream_Samples_The_Thread_Pool_And_The_Dispatchers_Asked_For()
    {
        var system = Sys;
        await Up(system.ActorOf(Props.Create<Sink>().WithDispatcher("harbor-dispatcher"), "dock"));
        await using var samples = Plugin(system).InvokeStreamAsync("akka://embedded", DispatcherMethods.ServiceName,
            DispatcherMethods.LoadMethodName, ["""{ "intervalMs": 100, "ids": ["harbor-dispatcher"] }"""], false, ct: Ct).GetAsyncEnumerator(Ct);

        Assert.True(await samples.MoveNextAsync());
        using var doc = JsonDocument.Parse(samples.Current);
        var pool = doc.RootElement.GetProperty("threadPool");
        Assert.True(pool.GetProperty("threads").GetInt32() > 0);
        Assert.Equal(pool.GetProperty("threads").GetInt32(), pool.GetProperty("busy").GetInt32() + pool.GetProperty("idle").GetInt32());
        Assert.True(pool.GetProperty("maxThreads").GetInt32() >= pool.GetProperty("threads").GetInt32());
        var only = Assert.Single(doc.RootElement.GetProperty("dispatchers").EnumerateArray());
        Assert.Equal("harbor-dispatcher", only.GetProperty("id").GetString());
    }

    [Fact]
    public async Task A_Dispatcher_Without_An_Id_Is_Listed_And_Found_By_The_Id_It_Was_Given()
    {
        // The TestKit's own test actor runs on a CallingThreadDispatcher its
        // configurator builds directly: a dispatcher without an id (#160).
        await Up(TestActor);
        var type = typeof(global::Akka.TestKit.CallingThreadDispatcher).FullName!;
        var unnamed = Assert.Single((await List(Sys)).GetProperty("dispatchers").EnumerateArray(),
            d => d.GetProperty("type").GetString() == type);
        var id = unnamed.GetProperty("id").GetString()!;
        Assert.StartsWith(type + "@", id, StringComparison.Ordinal);

        await using var samples = Plugin(Sys).InvokeStreamAsync("akka://embedded", DispatcherMethods.ServiceName,
            DispatcherMethods.LoadMethodName, [JsonSerializer.Serialize(new { intervalMs = 100, ids = new[] { id } })], false, ct: Ct).GetAsyncEnumerator(Ct);
        Assert.True(await samples.MoveNextAsync());
        using var doc = JsonDocument.Parse(samples.Current);
        Assert.Equal(id, Assert.Single(doc.RootElement.GetProperty("dispatchers").EnumerateArray()).GetProperty("id").GetString());
    }

    [Theory]
    [InlineData(null, 100, null)]
    [InlineData("""{ "pageSize": 5000, "pageToken": "a" }""", 1000, "a")]
    [InlineData("""{ "pageSize": 0 }""", 100, null)]
    [InlineData("[]", 100, null)]
    public void A_List_Request_Out_Of_Range_Falls_Back(string? body, int pageSize, string? token) =>
        Assert.Equal((pageSize, token), DispatcherMethods.ReadListRequest(body is null ? [] : [body]));

    [Theory]
    [InlineData(null, 2000, new string[0])]
    [InlineData("""{ "intervalMs": 5, "ids": " harbor-dispatcher " }""", 100, new[] { "harbor-dispatcher" })]
    [InlineData("""{ "intervalMs": 999999, "ids": ["a", "", "b"] }""", 60000, new[] { "a", "b" })]
    public void A_Load_Request_Out_Of_Range_Falls_Back(string? body, int intervalMs, string[] ids)
    {
        var (interval, read) = DispatcherMethods.ReadLoadRequest(body is null ? [] : [body]);
        Assert.Equal(TimeSpan.FromMilliseconds(intervalMs), interval);
        Assert.Equal(ids, read);
    }

    [Fact]
    public async Task The_Dispatcher_Methods_Are_Offered()
    {
        var system = Sys;
        var services = await Plugin(system).DiscoverAsync("akka://embedded", false, Ct);
        var methods = Assert.Single(services, s => s.Name == DispatcherMethods.ServiceName).Methods;
        Assert.False(Assert.Single(methods, m => m.Name == DispatcherMethods.ListMethodName).ServerStreaming);
        Assert.True(Assert.Single(methods, m => m.Name == DispatcherMethods.LoadMethodName).ServerStreaming);
    }

#pragma warning disable CA1812 // instantiated by Akka via Props.Create
    private sealed class Sink : ReceiveActor
    {
        public Sink() => ReceiveAny(_ => { });
    }

    private sealed class Held : ReceiveActor
    {
        public Held(ManualResetEventSlim gate, TaskCompletionSource started) => ReceiveAny(_ =>
        {
            started.TrySetResult();
            gate.Wait(TimeSpan.FromSeconds(30));
        });
    }
#pragma warning restore CA1812

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }
}
