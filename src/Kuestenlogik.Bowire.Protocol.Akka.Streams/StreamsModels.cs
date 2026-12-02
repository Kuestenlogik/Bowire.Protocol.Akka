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

/// <summary>A page of <c>Streams/Meters</c> (#107), in the order the meters started.</summary>
/// <param name="Meters">The meters on this page.</param>
/// <param name="NextPageToken">Where the next page starts: the id of the last meter on this one; null on the last.</param>
public sealed record MeterPage(IReadOnlyList<MeterInfo> Meters, string? NextPageToken);

/// <summary>A running meter and what it has seen since its stream started.</summary>
/// <param name="Id">Its number, in the order meters started.</param>
/// <param name="Name">The name the host gave it.</param>
/// <param name="Island">The island it runs in, as <c>Islands</c> names it.</param>
/// <param name="Started">When its stream was materialized.</param>
/// <param name="Elements">Elements passed through.</param>
/// <param name="WaitedOnInputMs">Time spent asked for an element and waiting for upstream to deliver it.</param>
/// <param name="WaitedOnDemandMs">Time spent with an element passed on and waiting for downstream to ask again: backpressure.</param>
public sealed record MeterInfo(long Id, string Name, string? Island, DateTime Started, long Elements, double WaitedOnInputMs, double WaitedOnDemandMs);

/// <summary>One report of <c>Streams/Rates</c>: every meter over the last interval.</summary>
/// <param name="Timestamp">When the interval ended.</param>
/// <param name="Meters">The meters, in the order they started.</param>
public sealed record MeterRates(DateTime Timestamp, IReadOnlyList<MeterRate> Meters);

/// <summary>A meter over one interval.</summary>
/// <param name="Id">The meter's number.</param>
/// <param name="Name">Its name.</param>
/// <param name="Island">Its island.</param>
/// <param name="ElementsPerSecond">Elements passed through per second.</param>
/// <param name="Elements">Elements passed through since its stream started.</param>
/// <param name="WaitingOnInput">The share of the interval spent waiting for upstream, 0 to 1.</param>
/// <param name="WaitingOnDemand">The share of the interval spent waiting for downstream to ask, 0 to 1: backpressure.</param>
public sealed record MeterRate(long Id, string Name, string? Island, double ElementsPerSecond, long Elements, double WaitingOnInput, double WaitingOnDemand);

/// <summary>A meter's stream started, completed, failed, was cancelled or torn down.</summary>
/// <param name="Timestamp">When.</param>
/// <param name="Id">The meter's number.</param>
/// <param name="Name">Its name.</param>
/// <param name="Island">Its island.</param>
/// <param name="Phase">One of <see cref="MeterPhases"/>.</param>
/// <param name="Elements">Elements passed through until then.</param>
/// <param name="Reason">Why it failed or was cancelled, where it says.</param>
public sealed record MeterEvent(DateTime Timestamp, long Id, string Name, string? Island, string Phase, long Elements, string? Reason);

/// <summary>Why a <c>Streams</c> method has nothing to show.</summary>
/// <param name="Reason">What is missing.</param>
public sealed record StreamsUnavailable(string Reason);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(IslandPage))]
[JsonSerializable(typeof(StageGraph))]
[JsonSerializable(typeof(MeterPage))]
[JsonSerializable(typeof(MeterRates))]
[JsonSerializable(typeof(MeterEvent))]
[JsonSerializable(typeof(StreamsUnavailable))]
internal sealed partial class StreamsJson : JsonSerializerContext;
