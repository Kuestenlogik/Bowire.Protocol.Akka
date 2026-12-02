// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Persistence.Query;
using Akka.Streams;
using Akka.Streams.Dsl;

namespace Kuestenlogik.Bowire.Protocol.Akka.Persistence;

/// <summary>
/// The journal as Akka.Persistence.Query reads it (#106): its persistence
/// ids, the events of one id by sequence number and those of one tag by
/// offset, a page at a time or followed live from the same cursor. Nothing is
/// written, deleted or replayed into an actor.
/// </summary>
/// <remarks>
/// The read journal is the one the host names in
/// <c>bowire.akka.persistence.read-journal</c>, the plugin id it would pass
/// to <c>PersistenceQuery.ReadJournalFor</c> itself, e.g.
/// <c>akka.persistence.query.journal.sql</c>. Each call runs its query on a
/// materializer of its own and shuts it down when done, which ends a followed
/// query too.
/// </remarks>
internal static class JournalQueries
{
    internal const string ReadJournalKey = "bowire.akka.persistence.read-journal";

    internal const string NotConfiguredReason =
        $"No read journal is named: set {ReadJournalKey} in the host's configuration to the plugin id of its read journal (e.g. akka.persistence.query.journal.sql).";

    // Enough of an event's text to know it again; the JSON carries the rest.
    private const int TextLength = 200;

    /// <summary>The configured read journal, or why there is none.</summary>
    internal static IReadJournal? ReadJournal(ActorSystem system, out string? reason)
    {
        var id = system.Settings.Config.GetString(ReadJournalKey, null);
        if (string.IsNullOrWhiteSpace(id))
        {
            reason = NotConfiguredReason;
            return null;
        }
        try
        {
            reason = null;
            return PersistenceQuery.Get(system).ReadJournalFor<IReadJournal>(id);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            reason = $"The read journal {id} is not available: {ex.Message}";
            return null;
        }
    }

    internal static string Unsupported(IReadJournal journal, string what) =>
        $"The read journal {journal.GetType().Name} does not offer {what}.";

    /// <summary>
    /// One page of persistence ids in ordinal order, after the token. The
    /// journal lists them in no promised order, so each page reads them all
    /// and sorts them: the token, the last id of the page, is a position in
    /// that order whatever comes or goes between two pages.
    /// </summary>
    internal static async Task<PersistenceIdPage> PersistenceIdsAsync(ActorSystem system, ICurrentPersistenceIdsQuery journal, PersistenceRequest request, CancellationToken ct)
    {
        using var materializer = system.Materializer(namePrefix: "bowire-persistence");
        var all = await journal.CurrentPersistenceIds().RunWith(Sink.Seq<string>(), materializer).WaitAsync(ct).ConfigureAwait(false);
        var after = request.PageToken;
        var page = all
            .Where(id => after is null || string.CompareOrdinal(id, after) > 0)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .Take(request.PageSize + 1)
            .ToList();
        var more = page.Count > request.PageSize;
        if (more) page.RemoveAt(page.Count - 1);
        return new PersistenceIdPage(page, more ? page[^1] : null);
    }

    /// <summary>
    /// One page of the events of a persistence id, by sequence number from
    /// after the token, which is the sequence number of the last event of the
    /// previous page.
    /// </summary>
    internal static async Task<EventPage> EventsAsync(ExtendedActorSystem system, ICurrentEventsByPersistenceIdQuery journal, string persistenceId, PersistenceRequest request, CancellationToken ct)
    {
        using var materializer = system.Materializer(namePrefix: "bowire-persistence");
        var from = SequenceAfter(request.PageToken) + 1;
        var envelopes = await journal.CurrentEventsByPersistenceId(persistenceId, from, long.MaxValue)
            .Take(request.PageSize + 1)
            .RunWith(Sink.Seq<EventEnvelope>(), materializer)
            .WaitAsync(ct).ConfigureAwait(false);
        var events = envelopes.Take(request.PageSize).Select(e => Describe(system, e, request.Payload)).ToList();
        var more = envelopes.Count > request.PageSize;
        return new EventPage(events, more ? events[^1].SequenceNr.ToString(CultureInfo.InvariantCulture) : null);
    }

    /// <summary>One page of the events of a tag, by offset from after the token.</summary>
    internal static async Task<EventPage> TaggedAsync(ExtendedActorSystem system, ICurrentEventsByTagQuery journal, string tag, PersistenceRequest request, CancellationToken ct)
    {
        using var materializer = system.Materializer(namePrefix: "bowire-persistence");
        var envelopes = await journal.CurrentEventsByTag(tag, OffsetAfter(request.PageToken))
            .Take(request.PageSize + 1)
            .RunWith(Sink.Seq<EventEnvelope>(), materializer)
            .WaitAsync(ct).ConfigureAwait(false);
        var events = envelopes.Take(request.PageSize).Select(e => Describe(system, e, request.Payload)).ToList();
        var more = envelopes.Count > request.PageSize;
        return new EventPage(events, more ? events[^1].Offset : null);
    }

    /// <summary>The events of a persistence id from after the token on, and those still to come.</summary>
    internal static IAsyncEnumerable<PersistedEvent> FollowEvents(ExtendedActorSystem system, IEventsByPersistenceIdQuery journal, string persistenceId, PersistenceRequest request, CancellationToken ct) =>
        Follow(system, journal.EventsByPersistenceId(persistenceId, SequenceAfter(request.PageToken) + 1, long.MaxValue), request.Payload, ct);

    /// <summary>The events of a tag from after the token on, and those still to come.</summary>
    internal static IAsyncEnumerable<PersistedEvent> FollowTagged(ExtendedActorSystem system, IEventsByTagQuery journal, string tag, PersistenceRequest request, CancellationToken ct) =>
        Follow(system, journal.EventsByTag(tag, OffsetAfter(request.PageToken)), request.Payload, ct);

    private static async IAsyncEnumerable<PersistedEvent> Follow(
        ExtendedActorSystem system, Source<EventEnvelope, global::Akka.NotUsed> source, PayloadFormat payload, [EnumeratorCancellation] CancellationToken ct)
    {
        // The query waits on the reader: it reads no further ahead than the
        // channel holds, and the materializer's shutdown ends it.
        using var materializer = system.Materializer(namePrefix: "bowire-persistence");
        var reader = source.RunWith(ChannelSink.AsReader<EventEnvelope>(64, singleReader: true, BoundedChannelFullMode.Wait), materializer);
        await foreach (var envelope in reader.ReadAllAsync(ct).ConfigureAwait(false))
        {
            yield return Describe(system, envelope, payload);
        }
    }

    // A sequence-number token; anything else starts at the beginning.
    internal static long SequenceAfter(string? token) =>
        long.TryParse(token, NumberStyles.None, CultureInfo.InvariantCulture, out var after) ? after : 0;

    // An offset token as the journal wrote it: a sequence number, or a
    // time-based UUID; anything else starts at the beginning.
    internal static Offset OffsetAfter(string? token)
    {
        if (long.TryParse(token, NumberStyles.None, CultureInfo.InvariantCulture, out var sequence)) return Offset.Sequence(sequence);
        if (Guid.TryParse(token, out var uuid)) return Offset.TimeBasedUuid(uuid);
        return Offset.NoOffset();
    }

    private static string? OffsetText(Offset offset) => offset switch
    {
        Sequence s => s.Value.ToString(CultureInfo.InvariantCulture),
        TimeBasedUuid u => u.Value.ToString(),
        _ => null,
    };

    internal static PersistedEvent Describe(ExtendedActorSystem system, EventEnvelope envelope, PayloadFormat payload)
    {
        var @event = envelope.Event;
        return new PersistedEvent(
            PersistenceId: envelope.PersistenceId,
            SequenceNr: envelope.SequenceNr,
            Offset: OffsetText(envelope.Offset),
            EventType: @event?.GetType().FullName ?? "<null>",
            Text: Text(@event),
            Event: PayloadRenderer.Render(system, @event, payload),
            Timestamp: When(envelope.Timestamp),
            Tags: envelope.Tags ?? []);
    }

    // Akka's journals stamp an event with DateTime.UtcNow.Ticks; none is 0.
    internal static DateTime? When(long ticks) =>
        ticks > 0 && ticks <= DateTime.MaxValue.Ticks ? new DateTime(ticks, DateTimeKind.Utc) : null;

    internal static string? Text(object? value)
    {
        try
        {
            var text = value?.ToString();
            return text is { Length: > TextLength } ? text[..TextLength] + "…" : text;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }
}
