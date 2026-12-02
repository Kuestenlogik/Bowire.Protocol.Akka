// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka.Persistence;

/// <summary>A page of <c>Persistence/PersistenceIds</c> (#106), in ordinal order.</summary>
/// <param name="PersistenceIds">The ids on this page.</param>
/// <param name="NextPageToken">Where the next page starts: the last id of this one; null on the last.</param>
public sealed record PersistenceIdPage(IReadOnlyList<string> PersistenceIds, string? NextPageToken);

/// <summary>A page of events, of one persistence id or of one tag (#106).</summary>
/// <param name="Events">The events on this page, in the journal's order.</param>
/// <param name="NextPageToken">
/// Where the next page starts, and where a followed stream resumes: the last
/// event's sequence number for a persistence id, its offset for a tag; null on the last page.
/// </param>
public sealed record EventPage(IReadOnlyList<PersistedEvent> Events, string? NextPageToken);

/// <summary>One event in the journal.</summary>
/// <param name="PersistenceId">Whose event it is.</param>
/// <param name="SequenceNr">Its place among the events of its persistence id.</param>
/// <param name="Offset">Its place in the journal as a whole, as the read journal counts it; the cursor of a tag.</param>
/// <param name="EventType">The event's type.</param>
/// <param name="Text">The event's text, shortened.</param>
/// <param name="Event">The event as JSON, rendered as the tap renders a message's payload.</param>
/// <param name="Timestamp">When it was written; null where the journal keeps no time.</param>
/// <param name="Tags">Its tags.</param>
public sealed record PersistedEvent(
    string PersistenceId,
    long SequenceNr,
    string? Offset,
    string EventType,
    string? Text,
    JsonElement? Event,
    DateTime? Timestamp,
    IReadOnlyList<string> Tags);

/// <summary>The latest snapshot of a persistence id (#106).</summary>
/// <param name="PersistenceId">Whose snapshot it is.</param>
/// <param name="Found">Whether there is one.</param>
/// <param name="SequenceNr">The sequence number of the last event it includes.</param>
/// <param name="Timestamp">When it was taken.</param>
/// <param name="SnapshotType">The snapshot's type.</param>
/// <param name="Text">The snapshot's text, shortened.</param>
/// <param name="Snapshot">The snapshot as JSON, rendered as the tap renders a message's payload.</param>
public sealed record SnapshotAnswer(
    string PersistenceId,
    bool Found,
    long? SequenceNr,
    DateTime? Timestamp,
    string? SnapshotType,
    string? Text,
    JsonElement? Snapshot);

/// <summary>A step in the recovery of a persistent actor, as its tap mailbox saw it (#106).</summary>
/// <param name="Timestamp">When the message behind it arrived in the actor's mailbox.</param>
/// <param name="Path">The persistent actor.</param>
/// <param name="Phase">One of <see cref="RecoveryPhases"/>.</param>
/// <param name="PersistenceId">The persistence id, once a snapshot or an event named it.</param>
/// <param name="SnapshotSequenceNr">The sequence number of the snapshot it started from; null without one.</param>
/// <param name="Replayed">How many events were replayed.</param>
/// <param name="HighestSequenceNr">The highest sequence number in the journal, which recovery ended at.</param>
/// <param name="DurationMs">From the start to here; null when the stream joined after the start.</param>
/// <param name="Reason">Why it failed.</param>
public sealed record RecoveryEvent(
    DateTime Timestamp,
    string Path,
    string Phase,
    string? PersistenceId = null,
    long? SnapshotSequenceNr = null,
    long? Replayed = null,
    long? HighestSequenceNr = null,
    double? DurationMs = null,
    string? Reason = null);

/// <summary>The phases of a <see cref="RecoveryEvent"/>.</summary>
public static class RecoveryPhases
{
    /// <summary>The actor got its recovery permit or its snapshot answer: recovery is under way.</summary>
    public const string Started = "started";

    /// <summary>The journal said it replayed everything.</summary>
    public const string Completed = "completed";

    /// <summary>Loading the snapshot or replaying the events failed.</summary>
    public const string Failed = "failed";
}

/// <summary>Why a <c>Persistence</c> method has nothing to show.</summary>
/// <param name="Reason">What is missing.</param>
public sealed record PersistenceUnavailable(string Reason);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(PersistenceIdPage))]
[JsonSerializable(typeof(EventPage))]
[JsonSerializable(typeof(PersistedEvent))]
[JsonSerializable(typeof(SnapshotAnswer))]
[JsonSerializable(typeof(RecoveryEvent))]
[JsonSerializable(typeof(PersistenceUnavailable))]
internal sealed partial class PersistenceJson : JsonSerializerContext;
