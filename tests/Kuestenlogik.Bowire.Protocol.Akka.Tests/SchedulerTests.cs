// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #108 — the messages scheduled through the system scheduler, seen through
/// <see cref="BowireScheduler"/>. Waits are the recipients' own receipts.
/// </summary>
public sealed class SchedulerTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly TimeSpan Later = TimeSpan.FromHours(1);

    private static readonly string[] DockNames = ["dock-1", "dock-2", "dock-3"];

    private static ActorSystem Start(string name, string extra = "") => ActorSystem.Create(name, ConfigurationFactory.ParseString($$"""
        akka.loglevel = WARNING
        akka.scheduler.implementation = "Kuestenlogik.Bowire.Protocol.Akka.BowireScheduler, Kuestenlogik.Bowire.Protocol.Akka"
        {{extra}}
        """));

    private static BowireAkkaProtocol Plugin(ActorSystem system)
    {
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));
        return plugin;
    }

    private static async Task<JsonElement> Scheduled(ActorSystem system, string body = "{}")
    {
        var result = await Plugin(system).InvokeAsync("akka://embedded", SchedulerMethods.ServiceName, SchedulerMethods.ScheduledMethodName,
            [body], false, ct: Ct);
        Assert.Equal("OK", result.Status);
        using var doc = JsonDocument.Parse(result.Response!);
        return doc.RootElement.Clone();
    }

    private static List<JsonElement> To(JsonElement page, IActorRef actor) =>
        [.. page.GetProperty("messages").EnumerateArray().Where(m => m.GetProperty("recipient").GetString() == actor.Path.ToString())];

    [Fact]
    public async Task Without_The_Bowire_Scheduler_The_Answer_Says_What_To_Set()
    {
        var system = ActorSystem.Create("scheduler-off", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        var result = await Plugin(system).InvokeAsync("akka://embedded", SchedulerMethods.ServiceName, SchedulerMethods.ScheduledMethodName,
            ["{}"], false, ct: Ct);

        Assert.Equal(BowireStreamErrorKinds.NotConfigured, result.Status);
        using var doc = JsonDocument.Parse(result.Response!);
        Assert.Contains("akka.scheduler.implementation", doc.RootElement.GetProperty("reason").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Scheduled_Tell_Shows_Its_Recipient_Type_Due_Time_And_Repeat()
    {
        var system = Start("scheduler-shown");
        await using var systemEnds = system.TerminatesOnDispose();
        var dock = system.ActorOf(Props.Create(() => new Receiver(null)), "dock");
        var before = DateTime.UtcNow;
        system.Scheduler.ScheduleTellOnce(Later, dock, new PortCall(17, "Nordstern"), ActorRefs.NoSender);
        system.Scheduler.ScheduleTellRepeatedly(Later, TimeSpan.FromMinutes(5), dock, "inspect", ActorRefs.NoSender);

        var messages = To(await Scheduled(system), dock);

        Assert.Equal(2, messages.Count);
        var once = messages[0];
        Assert.Equal(typeof(PortCall).FullName, once.GetProperty("messageType").GetString());
        Assert.Contains("Nordstern", once.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.InRange(once.GetProperty("due").GetDateTime(), before + Later, DateTime.UtcNow + Later);
        Assert.False(once.TryGetProperty("intervalMs", out _));
        Assert.Equal(0, once.GetProperty("fired").GetInt64());
        Assert.Equal(TimeSpan.FromMinutes(5).TotalMilliseconds, messages[1].GetProperty("intervalMs").GetDouble());
        Assert.True(messages[0].GetProperty("id").GetInt64() < messages[1].GetProperty("id").GetInt64());
    }

    [Fact]
    public async Task A_One_Off_That_Was_Sent_Or_Cancelled_Is_Gone()
    {
        var system = Start("scheduler-gone");
        await using var systemEnds = system.TerminatesOnDispose();
        var received = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dock = system.ActorOf(Props.Create(() => new Receiver(received)), "dock");
        var cancelled = system.Scheduler.ScheduleTellOnceCancelable(Later, dock, "never", ActorRefs.NoSender);
        system.Scheduler.ScheduleTellOnce(TimeSpan.FromMilliseconds(10), dock, "soon", ActorRefs.NoSender);
        cancelled.Cancel();

        Assert.Equal("soon", await received.Task.WaitAsync(Ct));
        Assert.Empty(To(await Scheduled(system), dock));
    }

    [Fact]
    public async Task A_Repeating_Tell_Counts_How_Often_It_Fired_Until_Cancelled()
    {
        var system = Start("scheduler-repeat");
        await using var systemEnds = system.TerminatesOnDispose();
        var twice = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dock = system.ActorOf(Props.Create(() => new Receiver(twice, 2)), "dock");
        var repeating = system.Scheduler.ScheduleTellRepeatedlyCancelable(TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(20), dock, "tick", ActorRefs.NoSender);
        await twice.Task.WaitAsync(Ct);

        var entry = Assert.Single(To(await Scheduled(system), dock));
        Assert.True(entry.GetProperty("fired").GetInt64() >= 2);

        repeating.Cancel();
        Assert.Empty(To(await Scheduled(system), dock));
    }

    [Fact]
    public async Task An_Actor_Timer_Shows_With_Its_Key()
    {
        var system = Start("scheduler-timer");
        await using var systemEnds = system.TerminatesOnDispose();
        var clock = system.ActorOf(Props.Create(() => new Clock()), "clock");
        await clock.Ask<ActorIdentity>(new Identify(null), Ct);

        var entry = Assert.Single(To(await Scheduled(system), clock));
        Assert.Contains("harbor-tick", entry.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal(Later.TotalMilliseconds, entry.GetProperty("intervalMs").GetDouble());
    }

    [Fact]
    public async Task The_Filters_Narrow_And_The_Pages_Follow_The_Order_Of_Scheduling()
    {
        var system = Start("scheduler-pages");
        await using var systemEnds = system.TerminatesOnDispose();
        var docks = DockNames.Select(n => system.ActorOf(Props.Create(() => new Receiver(null)), n)).ToList();
        var master = system.ActorOf(Props.Create(() => new Receiver(null)), "harbor-master");
        foreach (var dock in docks) system.Scheduler.ScheduleTellOnce(Later, dock, new PortCall(1, dock.Path.Name), ActorRefs.NoSender);
        system.Scheduler.ScheduleTellOnce(Later, master, "report", ActorRefs.NoSender);

        var paged = new List<string>();
        string? token = null;
        do
        {
            var body = token is null
                ? """{ "paths": ["/user/dock-*"], "messageTypes": ["PortCall"], "pageSize": 2 }"""
                : $$"""{ "paths": ["/user/dock-*"], "messageTypes": ["PortCall"], "pageSize": 2, "pageToken": "{{token}}" }""";
            var page = await Scheduled(system, body);
            paged.AddRange(page.GetProperty("messages").EnumerateArray().Select(m => m.GetProperty("recipient").GetString()!));
            token = page.TryGetProperty("nextPageToken", out var t) ? t.GetString() : null;
            // One scheduled between two pages comes after the token, never before it.
            if (token is not null) system.Scheduler.ScheduleTellOnce(Later, docks[0], new PortCall(2, "late"), ActorRefs.NoSender);
        }
        while (token is not null);

        Assert.Equal([.. docks.Select(d => d.Path.ToString()), docks[0].Path.ToString()], paged);
    }

    [Fact]
    public async Task Past_The_Bound_A_Tell_Is_Still_Sent_And_Counted_As_Not_Recorded()
    {
        var system = Start("scheduler-bound", "bowire.akka.scheduler.max-entries = 2");
        await using var systemEnds = system.TerminatesOnDispose();
        var received = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        var dock = system.ActorOf(Props.Create(() => new Receiver(received)), "dock");
        system.Scheduler.ScheduleTellOnce(Later, dock, "one", ActorRefs.NoSender);
        system.Scheduler.ScheduleTellOnce(Later, dock, "two", ActorRefs.NoSender);
        system.Scheduler.ScheduleTellOnce(TimeSpan.FromMilliseconds(10), dock, "three", ActorRefs.NoSender);

        Assert.Equal("three", await received.Task.WaitAsync(Ct));
        var page = await Scheduled(system);
        Assert.True(page.GetProperty("notRecorded").GetInt64() >= 1);
        Assert.True(page.GetProperty("messages").GetArrayLength() <= 2);
    }

    [Theory]
    [InlineData(null, 100, null)]
    [InlineData("""{ "pageSize": 5000, "pageToken": "42" }""", 1000, 42L)]
    [InlineData("""{ "pageSize": -1, "pageToken": "x" }""", 100, null)]
    [InlineData("[]", 100, null)]
    public void A_Request_Out_Of_Range_Falls_Back(string? body, int pageSize, long? after)
    {
        var request = SchedulerMethods.ReadRequest(body is null ? [] : [body]);
        Assert.Equal((pageSize, after), (request.PageSize, request.After));
    }

    [Fact]
    public async Task The_Scheduler_Method_Is_Offered()
    {
        var system = Start("scheduler-discover");
        await using var systemEnds = system.TerminatesOnDispose();
        var services = await Plugin(system).DiscoverAsync("akka://embedded", false, Ct);
        var method = Assert.Single(Assert.Single(services, s => s.Name == SchedulerMethods.ServiceName).Methods);
        Assert.Equal(SchedulerMethods.ScheduledMethodName, method.Name);
        Assert.False(method.ServerStreaming);
    }

    private sealed record PortCall(int ShipId, string Name);

#pragma warning disable CA1812 // instantiated by Akka via Props.Create
    // Completes the receipt once it got this many messages, with the last.
    private sealed class Receiver : ReceiveActor
    {
        public Receiver(TaskCompletionSource<object>? receipt, int count = 1)
        {
            var got = 0;
            ReceiveAny(m =>
            {
                if (++got >= count) receipt?.TrySetResult(m);
            });
        }
    }

    private sealed class Clock : ReceiveActor, IWithTimers
    {
        public ITimerScheduler Timers { get; set; } = null!;

        public Clock() => ReceiveAny(_ => { });

        protected override void PreStart() => Timers.StartPeriodicTimer("harbor-tick", "tick", Later);
    }
#pragma warning restore CA1812

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }
}
