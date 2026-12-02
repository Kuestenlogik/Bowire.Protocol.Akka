// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Reflection;
using Akka;
using Akka.Actor;
using Akka.Streams;
using Akka.Streams.Implementation.Fusing;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>
/// The stages of one async island and the state of each connection between
/// them (#107): who waits on demand, who waits on input. Akka.NET exposes
/// none of this; it lives in private fields of the island's
/// <see cref="ActorGraphInterpreter"/>, which only the island's own actor may
/// touch. So the snapshot is taken inside the island: an
/// <see cref="ActorGraphInterpreter.AsyncInput"/> message, the way a stage's
/// async callback runs, carries the code that reads it. Reflection only finds
/// the interpreter to send it to.
/// </summary>
/// <remarks>
/// Should a later Akka.NET name its fields otherwise, the snapshot says it is
/// not available rather than failing. Nothing in the island is changed: the
/// message runs no stage, it only reads.
/// </remarks>
internal static class StageSnapshot
{
    internal const string AnswerTimeoutKey = "bowire.akka.streams.answer-timeout";
    internal static readonly TimeSpan DefaultAnswerTimeout = TimeSpan.FromSeconds(5);

    private static readonly PropertyInfo? CellActor = typeof(ActorCell).GetProperty("Actor", BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public);
    private static readonly FieldInfo? Initial = typeof(ActorGraphInterpreter).GetField("_initial", BindingFlags.Instance | BindingFlags.NonPublic);
    private static readonly FieldInfo? Active = typeof(ActorGraphInterpreter).GetField("_activeInterpreters", BindingFlags.Instance | BindingFlags.NonPublic);

    internal const string Unreadable =
        "This version of Akka.Streams keeps its interpreter's state where Bowire does not know to look; the islands are still listed.";

    /// <summary>The stages of the island at <paramref name="island"/>, or why there are none.</summary>
    internal static async Task<(StageGraph? Graph, string? Reason)> TakeAsync(ExtendedActorSystem system, ActorRefWithCell island, CancellationToken ct)
    {
        if (CellActor is null || Initial is null || Active is null) return (null, Unreadable);
        if (island.Underlying is not ActorCell cell || CellActor.GetValue(cell) is not ActorGraphInterpreter interpreter) return (null, "The island is not running.");
        if (Initial.GetValue(interpreter) is not GraphInterpreterShell shell || !shell.IsInitialized) return (null, "The island has not started yet.");

        var timeout = system.Settings.Config.GetTimeSpan(AnswerTimeoutKey, DefaultAnswerTimeout, allowInfinite: false);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(timeout);
        var path = island.Path.ToStringWithoutAddress();

        // The message is handled for a stage that still runs; one that has
        // finished turns it away, so each is tried until one takes it.
        foreach (var logic in shell.Interpreter.Logics)
        {
            var taken = new TaskCompletionSource<StageGraph>(TaskCreationOptions.RunContinuationsAsynchronously);
            var handled = new TaskCompletionSource<Done>(TaskCreationOptions.RunContinuationsAsynchronously);
            island.Tell(new ActorGraphInterpreter.AsyncInput(shell, logic, null!, handled, _ =>
            {
                try { taken.TrySetResult(Read(path, interpreter)); }
                catch (Exception ex) when (ex is not OutOfMemoryException) { taken.TrySetException(ex); }
            }), ActorRefs.NoSender);
            try
            {
                var first = await Task.WhenAny(taken.Task, handled.Task).WaitAsync(deadline.Token).ConfigureAwait(false);
                if (first == taken.Task || taken.Task.IsCompleted) return (await taken.Task.ConfigureAwait(false), null);
                // Handled without running: that stage has finished. The next one.
                if (handled.Task.IsFaulted || handled.Task.IsCompletedSuccessfully) continue;
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return (null, $"The island did not answer within {timeout.TotalSeconds:0.#} s: it is busy or stuck in a stage.");
            }
        }
        return (null, "Every stage of the island has finished.");
    }

    // On the island's own thread: its interpreters as they are right now.
    private static StageGraph Read(string path, ActorGraphInterpreter interpreter)
    {
        var shells = ((IEnumerable<GraphInterpreterShell>)Active!.GetValue(interpreter)!).ToList();
        var parts = new List<StageGraphPart>(shells.Count);
        for (var s = 0; s < shells.Count; s++)
        {
            var graph = shells[s].Interpreter;
            var assembly = graph.Assembly;
            var stages = new List<StreamStage>(graph.Logics.Length);
            for (var i = 0; i < graph.Logics.Length; i++)
            {
                var known = i < assembly.Stages.Length;
                stages.Add(new StreamStage(
                    Id: i,
                    Name: known ? Name(assembly.OriginalAttributes[i], assembly.Stages[i]) : "boundary",
                    Type: TypeName(known ? assembly.Stages[i].GetType() : graph.Logics[i].GetType())));
            }
            var connections = graph.Connections
                .Where(c => c is not null)
                .Select(c => new StageConnection(
                    Id: c.Id,
                    From: c.OutOwnerId < 0 ? null : c.OutOwnerId,
                    To: c.InOwnerId < 0 ? null : c.InOwnerId,
                    State: State(c.PortState)))
                .ToList();
            parts.Add(new StageGraphPart(s, graph.RunningStagesCount, stages, connections));
        }
        return new StageGraph(path, DateTime.UtcNow, parts);
    }

    private static string Name(Attributes attributes, object stage)
    {
        var name = attributes.GetNameOrDefault(null!);
        return string.IsNullOrEmpty(name) ? stage.ToString() ?? stage.GetType().Name : name;
    }

    /// <summary>
    /// What a connection's port state says: <c>waiting-on-demand</c> while
    /// downstream has not asked for the next element (upstream is
    /// backpressured), <c>waiting-on-input</c> while it asked and upstream has
    /// not delivered, <c>pulling</c> or <c>pushing</c> while that is under
    /// way, <c>closed</c> or <c>failed</c> once it ended.
    /// </summary>
    internal static string State(int portState)
    {
        if ((portState & GraphInterpreter.InFailed) != 0) return ConnectionStates.Failed;
        if ((portState & (GraphInterpreter.InClosed | GraphInterpreter.OutClosed)) != 0) return ConnectionStates.Closed;
        if ((portState & GraphInterpreter.Pulling) != 0) return ConnectionStates.Pulling;
        if ((portState & GraphInterpreter.Pushing) != 0) return ConnectionStates.Pushing;
        if ((portState & GraphInterpreter.OutReady) != 0) return ConnectionStates.WaitingOnInput;
        return ConnectionStates.WaitingOnDemand;
    }

    // Select`2 rather than Select`2[[System.Int32, ...]]: what a reader recognises.
    private static string TypeName(Type type)
    {
        var name = type.Name;
        var tick = name.IndexOf('`', StringComparison.Ordinal);
        if (tick < 0 || !type.IsGenericType) return name;
        return $"{name[..tick]}<{string.Join(", ", type.GetGenericArguments().Select(TypeName))}>";
    }
}
