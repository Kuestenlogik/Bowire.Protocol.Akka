// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>A page of <c>Streams/Islands</c> (#107), in path order.</summary>
/// <param name="Islands">The islands on this page.</param>
/// <param name="NextPageToken">Where the next page starts: the path of the last island on this one; null on the last.</param>
public sealed record IslandPage(IReadOnlyList<StreamIsland> Islands, string? NextPageToken);

/// <summary>One async island of a running stream: the part of a graph one actor runs.</summary>
/// <param name="Path">The island's actor.</param>
/// <param name="Supervisor">The stream supervisor it runs under, which the materializers of a system may share.</param>
/// <param name="Stream">The materialized stream it belongs to: the materializer's name prefix and the stream's number (e.g. harbor-0).</param>
/// <param name="Island">Its number within the stream.</param>
/// <param name="Name">The actor's name, as Akka built it.</param>
/// <param name="Backlog">Boundary events from neighbouring islands waiting in its mailbox.</param>
public sealed record StreamIsland(string Path, string Supervisor, string Stream, int Island, string Name, int Backlog);

/// <summary>The stages of one async island and the state of the connections between them (#107).</summary>
/// <param name="Island">The island's actor.</param>
/// <param name="Timestamp">When the snapshot was taken, inside the island.</param>
/// <param name="Parts">
/// The island's interpreters: the graph it was started with, and any that
/// stages such as FlatMapConcat fused into it since.
/// </param>
public sealed record StageGraph(string Island, DateTime Timestamp, IReadOnlyList<StageGraphPart> Parts);

/// <summary>One interpreter of an island.</summary>
/// <param name="Part">Its number within the island.</param>
/// <param name="RunningStages">How many of its stages still run.</param>
/// <param name="Stages">Its stages, by id.</param>
/// <param name="Connections">The connections between them; a missing end is the island's boundary.</param>
public sealed record StageGraphPart(int Part, int RunningStages, IReadOnlyList<StreamStage> Stages, IReadOnlyList<StageConnection> Connections);

/// <summary>One stage of a running graph.</summary>
/// <param name="Id">Its id within its interpreter.</param>
/// <param name="Name">Its name as Akka keeps it: one given with <c>Named</c> in front of the operator's (double-select).</param>
/// <param name="Type">The stage's type.</param>
public sealed record StreamStage(int Id, string Name, string Type);

/// <summary>A connection from one stage's outlet to another's inlet.</summary>
/// <param name="Id">Its id within its interpreter.</param>
/// <param name="From">The stage that pushes into it; null at the island's boundary.</param>
/// <param name="To">The stage that pulls from it; null at the island's boundary.</param>
/// <param name="State">One of <see cref="ConnectionStates"/>.</param>
public sealed record StageConnection(int Id, int? From, int? To, string State);

/// <summary>The states of a <see cref="StageConnection"/>.</summary>
public static class ConnectionStates
{
    /// <summary>Downstream has not asked for the next element: upstream is backpressured.</summary>
    public const string WaitingOnDemand = "waiting-on-demand";

    /// <summary>Downstream asked and upstream has not delivered: downstream waits for it.</summary>
    public const string WaitingOnInput = "waiting-on-input";

    /// <summary>A request for an element is on its way upstream.</summary>
    public const string Pulling = "pulling";

    /// <summary>An element is on its way downstream.</summary>
    public const string Pushing = "pushing";

    /// <summary>The connection completed or was cancelled.</summary>
    public const string Closed = "closed";

    /// <summary>The connection failed.</summary>
    public const string Failed = "failed";
}

/// <summary>Why a <c>Streams</c> method has nothing to show.</summary>
/// <param name="Reason">What is missing.</param>
public sealed record StreamsUnavailable(string Reason);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(IslandPage))]
[JsonSerializable(typeof(StageGraph))]
[JsonSerializable(typeof(StreamsUnavailable))]
internal sealed partial class StreamsJson : JsonSerializerContext;
