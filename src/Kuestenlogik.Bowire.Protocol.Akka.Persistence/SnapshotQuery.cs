// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Akka.Persistence;

namespace Kuestenlogik.Bowire.Protocol.Akka.Persistence;

/// <summary>
/// The latest snapshot of a persistence id (#106), asked of the snapshot
/// store as a recovering actor asks it: a load, never a save or a delete.
/// </summary>
/// <remarks>
/// The store is the one named in <c>bowire.akka.persistence.snapshot-store</c>,
/// or the system's default; it has <c>bowire.akka.persistence.answer-timeout</c>
/// (default 5 s) to answer.
/// </remarks>
internal static class SnapshotQuery
{
    internal const string SnapshotStoreKey = "bowire.akka.persistence.snapshot-store";
    internal const string AnswerTimeoutKey = "bowire.akka.persistence.answer-timeout";
    internal static readonly TimeSpan DefaultAnswerTimeout = TimeSpan.FromSeconds(5);

    internal static async Task<SnapshotAnswer> LatestAsync(ExtendedActorSystem system, string persistenceId, PayloadFormat payload, CancellationToken ct)
    {
        var config = system.Settings.Config;
        var pluginId = config.GetString(SnapshotStoreKey, null);
        var timeout = config.GetTimeSpan(AnswerTimeoutKey, DefaultAnswerTimeout, allowInfinite: false);
        var store = global::Akka.Persistence.Persistence.Instance.Apply(system).SnapshotStoreFor(string.IsNullOrWhiteSpace(pluginId) ? null : pluginId);
        var answer = await store.Ask<object>(
            new LoadSnapshot(persistenceId, SnapshotSelectionCriteria.Latest, long.MaxValue), timeout, ct).ConfigureAwait(false);
        return answer switch
        {
            LoadSnapshotResult { Snapshot: { } selected } => new SnapshotAnswer(
                PersistenceId: persistenceId,
                Found: true,
                SequenceNr: selected.Metadata.SequenceNr,
                Timestamp: selected.Metadata.Timestamp == DateTime.MinValue ? null : DateTime.SpecifyKind(selected.Metadata.Timestamp, DateTimeKind.Utc),
                SnapshotType: selected.Snapshot?.GetType().FullName,
                Text: JournalQueries.Text(selected.Snapshot),
                Snapshot: PayloadRenderer.Render(system, selected.Snapshot, payload)),
            LoadSnapshotResult => new SnapshotAnswer(persistenceId, false, null, null, null, null, null),
            LoadSnapshotFailed failed => throw new InvalidOperationException($"The snapshot store could not load the snapshot: {failed.Cause?.Message}", failed.Cause),
            _ => throw new InvalidOperationException($"The snapshot store answered {answer.GetType().Name}."),
        };
    }
}
