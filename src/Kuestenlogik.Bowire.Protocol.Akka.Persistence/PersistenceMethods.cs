// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Akka.Actor;
using Akka.Persistence.Query;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Persistence;

/// <summary>
/// The <c>Persistence</c> service (#106): the journal's persistence ids, the
/// events of one id and of one tag a page at a time or followed live from the
/// same cursor, the latest snapshot of an id, and the recovery of persistent
/// actors as it happens. Read-only.
/// </summary>
internal static class PersistenceMethods
{
    internal const string ServiceName = "Persistence";
    internal const string PersistenceIdsMethodName = "PersistenceIds";
    internal const string EventsMethodName = "Events";
    internal const string FollowEventsMethodName = "FollowEvents";
    internal const string TaggedMethodName = "Tagged";
    internal const string FollowTaggedMethodName = "FollowTagged";
    internal const string SnapshotMethodName = "Snapshot";
    internal const string RecoveriesMethodName = "Recoveries";

    internal const string InvalidArgument = "InvalidArgument";

    internal static bool IsPersistence(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            Method(PersistenceIdsMethodName, streaming: false, "PersistenceIdsRequest", "PersistenceIdPage",
                [PageSize(1, "Ids"), PageToken(2, "The nextPageToken of the previous page, to go on from there.")],
                "The persistence ids in the journal, in ordinal order. Needs bowire.akka.persistence.read-journal."),
            Method(EventsMethodName, streaming: false, "EventsRequest", "EventPage",
                [PersistenceIdField(1), PageSize(2, "Events"), PageToken(3, "The sequence number to go on after: the nextPageToken of the previous page."), PayloadFormatField(4)],
                "The events of one persistence id by sequence number, with type, JSON, time and tags; the nextPageToken also resumes FollowEvents."),
            Method(FollowEventsMethodName, streaming: true, "FollowEventsRequest", "PersistedEvent",
                [PersistenceIdField(1), PageToken(2, "The sequence number to go on after: an Events page's nextPageToken or a followed event's sequenceNr; none for the first event."), PayloadFormatField(3)],
                "The events of one persistence id from after the token, then each new one as it is written."),
            Method(TaggedMethodName, streaming: false, "TaggedRequest", "EventPage",
                [TagField(1), PageSize(2, "Events"), PageToken(3, "The offset to go on after: the nextPageToken of the previous page."), PayloadFormatField(4)],
                "The events with one tag in journal order, where the read journal offers it; the nextPageToken also resumes FollowTagged."),
            Method(FollowTaggedMethodName, streaming: true, "FollowTaggedRequest", "PersistedEvent",
                [TagField(1), PageToken(2, "The offset to go on after: a Tagged page's nextPageToken or a followed event's offset; none for the first event."), PayloadFormatField(3)],
                "The events with one tag from after the token, then each new one as it is written."),
            Method(SnapshotMethodName, streaming: false, "SnapshotRequest", "SnapshotAnswer",
                [PersistenceIdField(1), PayloadFormatField(2)],
                "The latest snapshot of one persistence id: its sequence number, time, type and JSON."),
            Method(RecoveriesMethodName, streaming: true, "RecoveriesRequest", "RecoveryEvent",
                [new BowireFieldInfo("paths", 1, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                {
                    Description = "Only persistent actors matching one of these; * for any characters, full path or from /user on (e.g. /user/ship-*).",
                }],
                "The recovery of persistent actors on the tap mailbox as it happens: started, then completed with the events replayed, the sequence number reached and how long it took, or failed and why."),
        ]);

    private static BowireMethodInfo Method(string name, bool streaming, string input, string output, List<BowireFieldInfo> fields, string summary) =>
        new(
            Name: name,
            FullName: $"{ServiceName}/{name}",
            ClientStreaming: false,
            ServerStreaming: streaming,
            InputType: new BowireMessageInfo(input, $"{ServiceName}.{input}", fields),
            OutputType: new BowireMessageInfo(output, $"{ServiceName}.{output}", []),
            MethodType: streaming ? "ServerStreaming" : "Unary")
        {
            Summary = summary,
        };

    private static BowireFieldInfo PersistenceIdField(int number) =>
        new("persistenceId", number, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
        {
            Description = "The persistence id.",
        };

    private static BowireFieldInfo TagField(int number) =>
        new("tag", number, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
        {
            Description = "The tag.",
        };

    private static BowireFieldInfo PageSize(int number, string what) =>
        new("pageSize", number, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
        {
            Description = $"{what} per page (1-{PersistenceRequest.MaxPageSize}, default {PersistenceRequest.DefaultPageSize}).",
        };

    private static BowireFieldInfo PageToken(int number, string description) =>
        new("pageToken", number, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
        {
            Description = description,
        };

    private static BowireFieldInfo PayloadFormatField(int number) =>
        new("payloadFormat", number, "enum", "optional", IsMap: false, IsRepeated: false, MessageType: null,
            EnumValues: [.. Enum.GetValues<PayloadFormat>().Select(f => new BowireEnumValue(BowireAkkaProtocol.PayloadFormatName(f), (int)f))])
        {
            Description = "How the event or snapshot comes as JSON, as in the tap: auto (default), properties, fields, akka, or none.",
        };

    internal static async Task<InvokeResult> InvokeAsync(ExtendedActorSystem system, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        var request = PersistenceRequest.Read(jsonMessages);
        var watch = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            switch (method)
            {
                case SnapshotMethodName:
                    if (request.PersistenceId is not { } snapshotOf) return Invalid("persistenceId is required.");
                    var snapshot = await SnapshotQuery.LatestAsync(system, snapshotOf, request.Payload, ct).ConfigureAwait(false);
                    return Ok(JsonSerializer.Serialize(snapshot, PersistenceJson.Default.SnapshotAnswer), watch, "found", snapshot.Found ? "true" : "false");
                case EventsMethodName when request.PersistenceId is null:
                    return Invalid("persistenceId is required.");
                case TaggedMethodName when request.Tag is null:
                    return Invalid("tag is required.");
                case PersistenceIdsMethodName or EventsMethodName or TaggedMethodName:
                    break;
                default:
                    return new InvokeResult(null, 0, "NotFound",
                        new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = $"{ServiceName}/{method} is not a unary method." });
            }

            if (JournalQueries.ReadJournal(system, out var reason) is not { } journal) return NotConfigured(reason!);
            switch (method)
            {
                case PersistenceIdsMethodName:
                    if (journal is not ICurrentPersistenceIdsQuery ids) return NotConfigured(JournalQueries.Unsupported(journal, "the current persistence ids"));
                    var idPage = await JournalQueries.PersistenceIdsAsync(system, ids, request, ct).ConfigureAwait(false);
                    return Ok(JsonSerializer.Serialize(idPage, PersistenceJson.Default.PersistenceIdPage), watch, "ids", Count(idPage.PersistenceIds.Count));
                case EventsMethodName:
                    if (journal is not ICurrentEventsByPersistenceIdQuery events) return NotConfigured(JournalQueries.Unsupported(journal, "the events of a persistence id"));
                    var page = await JournalQueries.EventsAsync(system, events, request.PersistenceId!, request, ct).ConfigureAwait(false);
                    return Ok(JsonSerializer.Serialize(page, PersistenceJson.Default.EventPage), watch, "events", Count(page.Events.Count));
                default:
                    if (journal is not ICurrentEventsByTagQuery tagged) return NotConfigured(JournalQueries.Unsupported(journal, "events by tag"));
                    var tagPage = await JournalQueries.TaggedAsync(system, tagged, request.Tag!, request, ct).ConfigureAwait(false);
                    return Ok(JsonSerializer.Serialize(tagPage, PersistenceJson.Default.EventPage), watch, "events", Count(tagPage.Events.Count));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            return new InvokeResult(
                Response: JsonSerializer.Serialize(new PersistenceUnavailable(ex.Message), PersistenceJson.Default.PersistenceUnavailable),
                DurationMs: watch.ElapsedMilliseconds,
                Status: BowireStreamErrorKinds.Server,
                Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
        }
    }

    internal static async IAsyncEnumerable<string> StreamAsync(
        ExtendedActorSystem system, string method, IReadOnlyList<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        var request = PersistenceRequest.Read(jsonMessages);
        if (string.Equals(method, RecoveriesMethodName, StringComparison.Ordinal))
        {
            await foreach (var recovery in RecoveriesAsync(system, request, ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(recovery, PersistenceJson.Default.RecoveryEvent);
            }
            yield break;
        }
        if (!string.Equals(method, FollowEventsMethodName, StringComparison.Ordinal)
            && !string.Equals(method, FollowTaggedMethodName, StringComparison.Ordinal)) yield break;

        var byId = string.Equals(method, FollowEventsMethodName, StringComparison.Ordinal);
        if (byId ? request.PersistenceId is null : request.Tag is null)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.Refused, byId ? "persistenceId is required." : "tag is required.");
            yield break;
        }
        if (JournalQueries.ReadJournal(system, out var reason) is not { } journal)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, reason!);
            yield break;
        }
        IAsyncEnumerable<PersistedEvent> events;
        if (byId)
        {
            if (journal is not IEventsByPersistenceIdQuery query)
            {
                yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, JournalQueries.Unsupported(journal, "live events of a persistence id"));
                yield break;
            }
            events = JournalQueries.FollowEvents(system, query, request.PersistenceId!, request, ct);
        }
        else
        {
            if (journal is not IEventsByTagQuery query)
            {
                yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, JournalQueries.Unsupported(journal, "live events by tag"));
                yield break;
            }
            events = JournalQueries.FollowTagged(system, query, request.Tag!, request, ct);
        }

        await using var e = events.GetAsyncEnumerator(ct);
        while (true)
        {
            string frame;
            string? failure = null;
            try
            {
                if (!await e.MoveNextAsync().ConfigureAwait(false)) yield break;
                frame = JsonSerializer.Serialize(e.Current, PersistenceJson.Default.PersistedEvent);
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
            {
                frame = string.Empty;
                failure = ex.Message;
            }
            if (failure is not null)
            {
                // The query failed in the journal: the last frame says so.
                yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.Server, failure);
                yield break;
            }
            yield return frame;
        }
    }

    private static async IAsyncEnumerable<RecoveryEvent> RecoveriesAsync(ExtendedActorSystem system, PersistenceRequest request, [EnumeratorCancellation] CancellationToken ct)
    {
        var extension = BowireAkkaExtensionProvider.Instance.Apply(system);
        var watch = new RecoveryWatch(request.Paths);
        var observer = extension.StartObserving(RecoveryWatch.Wants, watch.Seen);
        try
        {
            await foreach (var e in watch.Events.ReadAllAsync(ct).ConfigureAwait(false))
            {
                yield return e;
            }
        }
        finally
        {
            extension.StopObserving(observer);
        }
    }

    private static string Count(int n) => n.ToString(CultureInfo.InvariantCulture);

    private static InvokeResult Ok(string response, System.Diagnostics.Stopwatch watch, string key, string value) => new(
        Response: response,
        DurationMs: watch.ElapsedMilliseconds,
        Status: "OK",
        Metadata: new Dictionary<string, string>(StringComparer.Ordinal) { [key] = value });

    private static InvokeResult NotConfigured(string reason) => new(
        Response: JsonSerializer.Serialize(new PersistenceUnavailable(reason), PersistenceJson.Default.PersistenceUnavailable),
        DurationMs: 0,
        Status: BowireStreamErrorKinds.NotConfigured,
        Metadata: new Dictionary<string, string>(StringComparer.Ordinal));

    private static InvokeResult Invalid(string reason) => new(
        Response: JsonSerializer.Serialize(new PersistenceUnavailable(reason), PersistenceJson.Default.PersistenceUnavailable),
        DurationMs: 0,
        Status: InvalidArgument,
        Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
}
