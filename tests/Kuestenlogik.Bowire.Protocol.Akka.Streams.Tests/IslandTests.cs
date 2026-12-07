// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Streams;
using Akka.Streams.Dsl;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams.Tests;

/// <summary>
/// #107 — the running streams by materializer and async island. Waits are
/// the stream's own signals: an element produced, a sink holding on to one.
/// </summary>
public sealed class IslandTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    internal static BowireAkkaProtocol Plugin(ActorSystem system)
    {
        var services = new ServiceCollection().AddSingleton(system).AddBowireAkkaStreams();
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(services.BuildServiceProvider());
        return protocol;
    }

    internal static async Task<JsonElement> Call(ActorSystem system, string method, string body)
    {
        var result = await Plugin(system).InvokeAsync("akka://embedded", StreamsMethods.ServiceName, method, [body], false, ct: Ct);
        Assert.True(result.Status == "OK", $"{result.Status}: {result.Response}");
        using var doc = JsonDocument.Parse(result.Response!);
        return doc.RootElement.Clone();
    }

    [Fact]
    public async Task Each_Async_Island_Shows_Under_Its_Materializer_With_What_Waits_In_Front_Of_It()
    {
        // Declared first, so it is released after the system: the sink waits on it.
        using var gate = new ManualResetEventSlim(false);
        var system = ActorSystem.Create("streams-islands", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        using var harbor = system.Materializer(namePrefix: "harbor");
        var holding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sixth = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var done = Source.From(Enumerable.Range(1, 100))
            .Select(x =>
            {
                if (x == 6) sixth.TrySetResult();
                return x;
            })
            .Async()
            .RunForeach(_ =>
            {
                holding.TrySetResult();
                gate.Wait();
            }, harbor);
        // The sink holds the first element; the source made the sixth, so the
        // second to the fifth have crossed into the sink's island and wait there.
        await holding.Task.WaitAsync(Ct);
        await sixth.Task.WaitAsync(Ct);

        var page = await Call(system, StreamsMethods.IslandsMethodName, "{}");
        var islands = page.GetProperty("islands").EnumerateArray().ToList();
        Assert.Equal(2, islands.Count);
        Assert.All(islands, i => Assert.StartsWith("/user/StreamSupervisor-", i.GetProperty("supervisor").GetString(), StringComparison.Ordinal));
        // One stream, two islands.
        Assert.Single(islands.Select(i => i.GetProperty("stream").GetString()).Distinct());
        Assert.StartsWith("harbor-", islands[0].GetProperty("stream").GetString(), StringComparison.Ordinal);
        Assert.Equal([0, 1], islands.Select(i => i.GetProperty("island").GetInt32()).Order());
        Assert.Contains(islands, i => i.GetProperty("backlog").GetInt32() >= 4);

        gate.Set();
        await done.WaitAsync(Ct);
    }

    [Fact]
    public async Task Islands_Come_In_Path_Pages_And_Narrow_To_A_Stream_Or_A_Materializer()
    {
        var system = ActorSystem.Create("streams-pages", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        using var one = system.Materializer(namePrefix: "one");
        using var two = system.Materializer(namePrefix: "two");
        var never = Source.Maybe<int>();
        var kills = new List<UniqueKillSwitch>();
        foreach (var materializer in new[] { one, one, two })
        {
            kills.Add(never.ViaMaterialized(KillSwitches.Single<int>(), Keep.Right).To(Sink.Ignore<int>()).Run(materializer));
        }
        try
        {
            var paths = new List<string>();
            string? token = null;
            do
            {
                var body = token is null ? """{ "pageSize": 2 }""" : $$"""{ "pageSize": 2, "pageToken": "{{token}}" }""";
                var page = await Call(system, StreamsMethods.IslandsMethodName, body);
                paths.AddRange(page.GetProperty("islands").EnumerateArray().Select(i => i.GetProperty("path").GetString()!));
                token = page.TryGetProperty("nextPageToken", out var t) ? t.GetString() : null;
            }
            while (token is not null);
            Assert.Equal(3, paths.Count);
            Assert.Equal(paths.Order(StringComparer.Ordinal), paths);

            var byPrefix = await Call(system, StreamsMethods.IslandsMethodName, """{ "stream": "one" }""");
            var ones = byPrefix.GetProperty("islands").EnumerateArray().Select(i => i.GetProperty("stream").GetString()!).ToList();
            Assert.Equal(2, ones.Count);
            Assert.All(ones, s => Assert.StartsWith("one-", s, StringComparison.Ordinal));

            var byStream = await Call(system, StreamsMethods.IslandsMethodName, $$"""{ "stream": "{{ones[1]}}" }""");
            Assert.Equal(ones[1], Assert.Single(byStream.GetProperty("islands").EnumerateArray()).GetProperty("stream").GetString());
        }
        finally
        {
            foreach (var kill in kills) kill.Shutdown();
        }
    }

    [Fact]
    public async Task The_Streams_Service_Is_Offered()
    {
        var system = ActorSystem.Create("streams-discover", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        var services = await Plugin(system).DiscoverAsync("akka://embedded", false, Ct);
        Assert.Contains(services, s => s.Name == StreamsMethods.ServiceName);
    }
}
