// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Threading.Channels;
using Akka;
using Akka.Actor;
using Akka.Streams;
using Akka.Streams.Dsl;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams.Tests;

/// <summary>
/// #107 — meters a host puts into its graphs: what passed, how long they
/// waited on input and on demand, and how their streams ended. Waits are the
/// streams' own signals and the service's own frames.
/// </summary>
public sealed class MeterTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static IAsyncEnumerator<string> Follow(ActorSystem system, string method, string body) =>
        IslandTests.Plugin(system).InvokeStreamAsync("akka://embedded", StreamsMethods.ServiceName, method, [body], false, ct: Ct).GetAsyncEnumerator(Ct);

    private static async Task<JsonElement> Next(IAsyncEnumerator<string> stream, Task<bool>? pending = null)
    {
        Assert.True(await (pending ?? stream.MoveNextAsync().AsTask()));
        using var doc = JsonDocument.Parse(stream.Current);
        return doc.RootElement.Clone();
    }

    [Fact]
    public async Task A_Meter_Passes_Every_Element_On_And_Counts_It()
    {
        var system = ActorSystem.Create("meter-count", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        using var materializer = system.Materializer();
        var tenth = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var (open, done) = Source.From(Enumerable.Range(1, 10))
            .ConcatMaterialized(Source.Maybe<int>(), Keep.Right)
            .Via(BowireStreams.Meter<int>("cargo"))
            .ToMaterialized(Sink.ForEach<int>(x =>
            {
                if (x == 10) tenth.TrySetResult();
            }), Keep.Both)
            .Run(materializer);
        await tenth.Task.WaitAsync(Ct);

        var page = await IslandTests.Call(system, StreamsMethods.MetersMethodName, "{}");
        var meter = Assert.Single(page.GetProperty("meters").EnumerateArray());
        Assert.Equal("cargo", meter.GetProperty("name").GetString());
        Assert.Equal(10, meter.GetProperty("elements").GetInt64());
        Assert.StartsWith("/user/StreamSupervisor-", meter.GetProperty("island").GetString(), StringComparison.Ordinal);

        open.TrySetResult(0);
        await done.WaitAsync(Ct);
    }

    [Fact]
    public async Task The_Meters_Come_In_Pages_In_The_Order_They_Started_And_Narrow_By_Name()
    {
        var system = ActorSystem.Create("meter-pages", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        using var materializer = system.Materializer();
        var kills = new List<UniqueKillSwitch>();
        // A meter is there once it says it runs, which its stream does after
        // Run returns: each is waited for before the next starts.
        await using var events = Follow(system, StreamsMethods.EventsMethodName, "{}");
        foreach (var name in new[] { "dock-1", "dock-2", "office", "dock-3" })
        {
            var running = events.MoveNextAsync().AsTask();
            kills.Add(Source.Maybe<int>().Via(BowireStreams.Meter<int>(name))
                .ViaMaterialized(KillSwitches.Single<int>(), Keep.Right).To(Sink.Ignore<int>()).Run(materializer));
            Assert.Equal(name, (await Next(events, running)).GetProperty("name").GetString());
        }
        try
        {
            var names = new List<string>();
            string? token = null;
            do
            {
                var body = token is null
                    ? """{ "names": ["dock-*"], "pageSize": 2 }"""
                    : $$"""{ "names": ["dock-*"], "pageSize": 2, "pageToken": "{{token}}" }""";
                var page = await IslandTests.Call(system, StreamsMethods.MetersMethodName, body);
                names.AddRange(page.GetProperty("meters").EnumerateArray().Select(m => m.GetProperty("name").GetString()!));
                token = page.TryGetProperty("nextPageToken", out var t) ? t.GetString() : null;
            }
            while (token is not null);
            Assert.Equal(["dock-1", "dock-2", "dock-3"], names);
        }
        finally
        {
            foreach (var kill in kills) kill.Shutdown();
        }
    }

    [Fact]
    public async Task A_Meter_Whose_Downstream_Does_Not_Ask_Spends_Its_Time_Waiting_On_Demand()
    {
        var system = ActorSystem.Create("meter-demand", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        using var materializer = system.Materializer();
        // Nobody reads the channel: once it holds one element, the sink stops asking.
        var (kill, reader) = Source.Repeat(1)
            .ViaMaterialized(KillSwitches.Single<int>(), Keep.Right)
            .Via(BowireStreams.Meter<int>("stalled"))
            .ToMaterialized(ChannelSink.AsReader<int>(1, singleReader: true, BoundedChannelFullMode.Wait), Keep.Both)
            .Run(materializer);
        try
        {
            await reader.WaitToReadAsync(Ct);
            await using var rates = Follow(system, StreamsMethods.RatesMethodName, """{ "intervalMs": 100 }""");
            var meter = Assert.Single((await Next(rates)).GetProperty("meters").EnumerateArray());
            Assert.True(meter.GetProperty("waitingOnDemand").GetDouble() > 0.5, meter.ToString());
            Assert.True(meter.GetProperty("waitingOnInput").GetDouble() < 0.5, meter.ToString());
            Assert.Equal(0, meter.GetProperty("elementsPerSecond").GetDouble());
        }
        finally
        {
            kill.Shutdown();
        }
    }

    [Fact]
    public async Task A_Meter_Whose_Upstream_Has_Nothing_Spends_Its_Time_Waiting_On_Input()
    {
        var system = ActorSystem.Create("meter-input", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        using var materializer = system.Materializer();
        await using var events = Follow(system, StreamsMethods.EventsMethodName, "{}");
        var running = events.MoveNextAsync().AsTask();
        // The sink asks as soon as it starts; the source never delivers.
        var (open, done) = Source.Maybe<int>()
            .Via(BowireStreams.Meter<int>("idle"))
            .ToMaterialized(Sink.Ignore<int>(), Keep.Both)
            .Run(materializer);
        try
        {
            Assert.Equal(MeterPhases.Running, (await Next(events, running)).GetProperty("phase").GetString());
            await using var rates = Follow(system, StreamsMethods.RatesMethodName, """{ "intervalMs": 100 }""");
            var meter = Assert.Single((await Next(rates)).GetProperty("meters").EnumerateArray());
            Assert.True(meter.GetProperty("waitingOnInput").GetDouble() > 0.5, meter.ToString());
        }
        finally
        {
            open.TrySetResult(0);
            await done.WaitAsync(Ct);
        }
    }

    [Fact]
    public async Task A_Meter_Reports_Its_Stream_Starting_Completing_Failing_And_Being_Cancelled()
    {
        var system = ActorSystem.Create("meter-events", "akka.loglevel = OFF");
        await using var systemEnds = system.TerminatesOnDispose();
        using var materializer = system.Materializer();
        await using var events = Follow(system, StreamsMethods.EventsMethodName, "{}");
        // Subscribed once the first read is under way: it runs up to the wait for an event.
        var first = events.MoveNextAsync().AsTask();

        await Source.From([1, 2, 3]).Via(BowireStreams.Meter<int>("finished")).RunWith(Sink.Ignore<int>(), materializer).WaitAsync(Ct);
        var started = await Next(events, first);
        Assert.Equal((MeterPhases.Running, "finished"), (started.GetProperty("phase").GetString(), started.GetProperty("name").GetString()));
        var completed = await Next(events);
        Assert.Equal((MeterPhases.Completed, 3L), (completed.GetProperty("phase").GetString(), completed.GetProperty("elements").GetInt64()));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Source.Failed<int>(new InvalidOperationException("hull breach")).Via(BowireStreams.Meter<int>("broken")).RunWith(Sink.Ignore<int>(), materializer).WaitAsync(Ct));
        Assert.Equal(MeterPhases.Running, (await Next(events)).GetProperty("phase").GetString());
        var failed = await Next(events);
        Assert.Equal(MeterPhases.Failed, failed.GetProperty("phase").GetString());
        Assert.Contains("hull breach", failed.GetProperty("reason").GetString(), StringComparison.Ordinal);

        await Source.Repeat(1).Via(BowireStreams.Meter<int>("enough")).Take(2).RunWith(Sink.Ignore<int>(), materializer).WaitAsync(Ct);
        Assert.Equal(MeterPhases.Running, (await Next(events)).GetProperty("phase").GetString());
        var cancelled = await Next(events);
        Assert.Equal((MeterPhases.Cancelled, "enough"), (cancelled.GetProperty("phase").GetString(), cancelled.GetProperty("name").GetString()));
    }

    [Fact]
    public async Task The_Meter_Methods_Are_Offered()
    {
        var system = ActorSystem.Create("meter-discover", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        var service = Assert.Single(await IslandTests.Plugin(system).DiscoverAsync("akka://embedded", false, Ct), s => s.Name == StreamsMethods.ServiceName);
        Assert.Equal(["Islands", "Stages", "Meters", "Rates", "Events"], service.Methods.Select(m => m.Name));
        Assert.Equal([false, false, false, true, true], service.Methods.Select(m => m.ServerStreaming));
    }
}
