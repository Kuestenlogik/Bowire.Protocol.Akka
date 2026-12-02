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

/// <summary>Why a <c>Streams</c> method has nothing to show.</summary>
/// <param name="Reason">What is missing.</param>
public sealed record StreamsUnavailable(string Reason);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(IslandPage))]
[JsonSerializable(typeof(StreamsUnavailable))]
internal sealed partial class StreamsJson : JsonSerializerContext;
