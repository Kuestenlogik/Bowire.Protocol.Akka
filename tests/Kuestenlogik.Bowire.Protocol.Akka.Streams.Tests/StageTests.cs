// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Streams;
using Akka.Streams.Dsl;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams.Tests;

/// <summary>
/// #107 — the stages of an island and who waits on whom, read inside the
/// island. Each stream is brought to a state it stays in before it is read.
/// </summary>
public sealed class StageTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static async Task<JsonElement> Stages(ActorSystem system, string island, string status = "OK")
    {
        var result = await IslandTests.Plugin(system).InvokeAsync("akka://embedded", StreamsMethods.ServiceName, StreamsMethods.StagesMethodName,
            [$$"""{ "island": "{{island}}" }"""], false, ct: Ct);
        Assert.True(result.Status == status, $"{result.Status}: {result.Response}");
        using var doc = JsonDocument.Parse(result.Response!);
        return doc.RootElement.Clone();
    }

    private static async Task<string> OnlyIsland(ActorSystem system) =>
        Assert.Single((await IslandTests.Call(system, StreamsMethods.IslandsMethodName, "{}")).GetProperty("islands").EnumerateArray())
            .GetProperty("path").GetString()!;

    /// <summary>
    /// For a stream with nothing flowing that could say it runs.
    /// Materializing returns before the island's actor exists; it answers
    /// Identify only after it was created and its PreStart set up the
    /// interpreter. Not for an island held up in a stage: it answers nothing.
    /// </summary>
    private static async Task<string> Running(ActorSystem system, string island)
    {
        var identity = await system.ActorSelection(island).Ask<ActorIdentity>(new Identify(null), cancellationToken: Ct);
        Assert.NotNull(identity.Subject);
        return island;
    }

    // By its type: Akka joins a stage's name from every Named around it.
    private static JsonElement Stage(JsonElement part, string type) =>
        part.GetProperty("stages").EnumerateArray().Single(s => s.GetProperty("type").GetString()!.StartsWith(type + "<", StringComparison.Ordinal));

    // The connection from one stage into another.
    private static string Between(JsonElement part, JsonElement from, JsonElement to) =>
        part.GetProperty("connections").EnumerateArray()
            .Single(c => c.TryGetProperty("from", out var f) && f.GetInt32() == from.GetProperty("id").GetInt32()
                && c.TryGetProperty("to", out var t) && t.GetInt32() == to.GetProperty("id").GetInt32())
            .GetProperty("state").GetString()!;

    [Fact]
    public async Task A_Stage_Waiting_For_Elements_That_Do_Not_Come_Shows_As_Waiting_On_Input()
    {
        var system = ActorSystem.Create("stages-input", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        using var materializer = system.Materializer(namePrefix: "harbor");
        var (never, done) = Source.Maybe<int>()
            .Select(x => x * 2).Named("double")
            .ToMaterialized(Sink.Ignore<int>().Named("drain"), Keep.Both)
            .Run(materializer);
        try
        {
            var graph = await Stages(system, await Running(system, await OnlyIsland(system)));
            var part = Assert.Single(graph.GetProperty("parts").EnumerateArray());
            var @double = Stage(part, "Select");
            var drain = Stage(part, "IgnoreSink");
            Assert.Equal(ConnectionStates.WaitingOnInput, Between(part, @double, drain));
            Assert.Contains("double", @double.GetProperty("name").GetString(), StringComparison.Ordinal);
            Assert.Contains("drain", drain.GetProperty("name").GetString(), StringComparison.Ordinal);
            // Source.Maybe is no graph stage: it feeds the island across its boundary.
            Assert.Equal(2, part.GetProperty("runningStages").GetInt32());
            Assert.Contains(part.GetProperty("connections").EnumerateArray(), c => !c.TryGetProperty("from", out _));
        }
        finally
        {
            never.TrySetResult(0);
            await done.WaitAsync(Ct);
        }
    }

    [Fact]
    public async Task A_Stage_Whose_Downstream_Does_Not_Ask_Shows_As_Waiting_On_Demand()
    {
        var system = ActorSystem.Create("stages-demand", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        using var materializer = system.Materializer(namePrefix: "harbor");
        // Nobody reads the channel: once it holds one element, the sink stops asking.
        var (kill, reader) = Source.Repeat(1)
            .ViaMaterialized(KillSwitches.Single<int>(), Keep.Right)
            .Select(x => x + 1).Named("plus-one")
            .ToMaterialized(ChannelSink.AsReader<int>(1, singleReader: true, BoundedChannelFullMode.Wait).Named("full"), Keep.Both)
            .Run(materializer);
        try
        {
            await reader.WaitToReadAsync(Ct);
            var graph = await Stages(system, await OnlyIsland(system));
            var part = Assert.Single(graph.GetProperty("parts").EnumerateArray());
            // Backpressure all the way up: no stage is asked for more.
            Assert.Equal(ConnectionStates.WaitingOnDemand, Between(part, Stage(part, "Select"), Stage(part, "ChannelReaderSink")));
            Assert.All(part.GetProperty("connections").EnumerateArray(), c => Assert.Equal(ConnectionStates.WaitingOnDemand, c.GetProperty("state").GetString()));
            Assert.Equal("full", Stage(part, "ChannelReaderSink").GetProperty("name").GetString());
        }
        finally
        {
            kill.Shutdown();
        }
    }

    [Fact]
    public async Task An_Island_Held_Up_In_A_Stage_Says_It_Did_Not_Answer()
    {
        // Declared first, so it is released after the system: the sink waits on it.
        using var gate = new ManualResetEventSlim(false);
        var system = ActorSystem.Create("stages-held", """
            akka.loglevel = WARNING
            bowire.akka.streams.answer-timeout = 200ms
            """);
        await using var systemEnds = system.TerminatesOnDispose();
        using var materializer = system.Materializer(namePrefix: "harbor");
        var holding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var done = Source.Single(1).RunForeach(_ =>
        {
            holding.TrySetResult();
            gate.Wait();
        }, materializer);
        await holding.Task.WaitAsync(Ct);

        var answer = await Stages(system, await OnlyIsland(system), StreamsMethods.Unavailable);
        Assert.Contains("did not answer", answer.GetProperty("reason").GetString(), StringComparison.Ordinal);

        gate.Set();
        await done.WaitAsync(Ct);
    }

    [Fact]
    public async Task Without_An_Island_The_Call_Is_Refused_And_An_Unknown_One_Is_Not_Found()
    {
        var system = ActorSystem.Create("stages-none", "akka.loglevel = WARNING");
        await using var systemEnds = system.TerminatesOnDispose();
        var result = await IslandTests.Plugin(system).InvokeAsync("akka://embedded", StreamsMethods.ServiceName, StreamsMethods.StagesMethodName, ["{}"], false, ct: Ct);
        Assert.Equal(StreamsMethods.InvalidArgument, result.Status);
        await Stages(system, "/user/StreamSupervisor-0/nothing-0-0-here", "NotFound");
    }

    [Theory]
    [InlineData(0, ConnectionStates.WaitingOnDemand)]
    [InlineData(1, ConnectionStates.WaitingOnDemand)]
    [InlineData(2, ConnectionStates.Pulling)]
    [InlineData(8, ConnectionStates.WaitingOnInput)]
    [InlineData(4, ConnectionStates.Pushing)]
    [InlineData(16 | 1, ConnectionStates.Closed)]
    [InlineData(32 | 8, ConnectionStates.Closed)]
    [InlineData(64 | 16, ConnectionStates.Failed)]
    public void A_Port_State_Reads_As_Who_Waits(int portState, string expected) =>
        Assert.Equal(expected, StageSnapshot.State(portState));
}
