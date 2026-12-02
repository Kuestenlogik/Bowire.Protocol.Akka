// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.RegularExpressions;
using System.Threading.Channels;
using Akka.Persistence;

namespace Kuestenlogik.Bowire.Protocol.Akka.Persistence;

/// <summary>
/// The recovery of persistent actors as their tap mailboxes see it (#106):
/// the permit or the snapshot answer that starts it, the events replayed, and
/// the journal's word that it is done or the failure that ends it. Only
/// actors on the tap mailbox are seen, which serves persistent actors since
/// #138.
/// </summary>
/// <remarks>
/// Every message counted here arrives in the actor's mailbox from the
/// recovery permitter, the snapshot store or the journal, so the times are
/// when they arrived. The duration runs from the first of them to the last.
/// </remarks>
internal sealed class RecoveryWatch
{
    // The permit is Akka's own message, not public; known by its type.
    private static readonly Type? PermitGranted = typeof(Eventsourced).Assembly.GetType("Akka.Persistence.RecoveryPermitGranted");

    private readonly Regex[] _paths;
    private readonly Dictionary<string, Open> _open = new(StringComparer.Ordinal);
    private readonly Channel<RecoveryEvent> _events = Channel.CreateBounded<RecoveryEvent>(new BoundedChannelOptions(1024)
    {
        FullMode = BoundedChannelFullMode.DropOldest,
        SingleReader = true,
    });

    private sealed class Open(DateTime started)
    {
        public DateTime Started { get; } = started;
        public string? PersistenceId { get; set; }
        public long? SnapshotSequenceNr { get; set; }
        public long Replayed { get; set; }
    }

    internal RecoveryWatch(string[] paths) => _paths = [.. paths.Select(Patterns.Compile)];

    internal ChannelReader<RecoveryEvent> Events => _events.Reader;

    internal static bool Wants(object message) =>
        message is ReplayedMessage or RecoverySuccess or LoadSnapshotResult or LoadSnapshotFailed or ReplayMessagesFailure
        || message.GetType() == PermitGranted;

    internal void Seen(string path, object message, DateTime at)
    {
        if (_paths.Length > 0 && !Matches(path)) return;
        lock (_open)
        {
            _open.TryGetValue(path, out var open);
            switch (message)
            {
                case ReplayedMessage replayed:
                    if (open is null) return;
                    open.Replayed++;
                    open.PersistenceId ??= replayed.Persistent.PersistenceId;
                    return;
                case RecoverySuccess success:
                    _open.Remove(path);
                    Write(new RecoveryEvent(at, path, RecoveryPhases.Completed,
                        PersistenceId: open?.PersistenceId,
                        SnapshotSequenceNr: open?.SnapshotSequenceNr,
                        Replayed: open?.Replayed,
                        HighestSequenceNr: success.HighestSequenceNr,
                        DurationMs: open is null ? null : (at - open.Started).TotalMilliseconds));
                    return;
                case LoadSnapshotFailed or ReplayMessagesFailure:
                    _open.Remove(path);
                    var cause = message is LoadSnapshotFailed f ? f.Cause : ((ReplayMessagesFailure)message).Cause;
                    Write(new RecoveryEvent(at, path, RecoveryPhases.Failed,
                        PersistenceId: open?.PersistenceId,
                        DurationMs: open is null ? null : (at - open.Started).TotalMilliseconds,
                        Reason: $"{(message is LoadSnapshotFailed ? "Loading the snapshot" : "Replaying the events")} failed: {cause?.Message}"));
                    return;
            }
            // The permit, or the snapshot answer: the start, unless already started.
            if (open is null)
            {
                open = new Open(at);
                _open[path] = open;
                Write(new RecoveryEvent(at, path, RecoveryPhases.Started));
            }
            if (message is LoadSnapshotResult { Snapshot: { } snapshot })
            {
                open.SnapshotSequenceNr = snapshot.Metadata.SequenceNr;
                open.PersistenceId ??= snapshot.Metadata.PersistenceId;
            }
        }
    }

    private bool Matches(string path)
    {
        try { return Patterns.MatchesPath(_paths, path); }
        catch (RegexMatchTimeoutException) { return false; }
    }

    private void Write(RecoveryEvent e) => _events.Writer.TryWrite(e);
}
