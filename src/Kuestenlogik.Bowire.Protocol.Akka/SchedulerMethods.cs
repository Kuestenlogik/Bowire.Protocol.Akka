// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using Akka.Actor;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The <c>Scheduler</c> service (#108): <c>Scheduled</c>, the messages
/// scheduled through the system scheduler and still to be sent, a page at a
/// time. Needs <see cref="BowireScheduler"/> as the host's scheduler.
/// </summary>
internal static class SchedulerMethods
{
    internal const string ServiceName = "Scheduler";
    internal const string ScheduledMethodName = "Scheduled";

    internal const int DefaultPageSize = 100;
    internal const int MaxPageSize = 1000;

    // Enough of a message's text to know it again, not a payload dump.
    private const int MessageTextLength = 200;

    internal static readonly string UnavailableReason =
        $"The scheduler keeps what it scheduled to itself. Set akka.scheduler.implementation = \"{typeof(BowireScheduler).FullName}, {typeof(BowireScheduler).Assembly.GetName().Name}\" in the host's configuration to see it.";

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: ScheduledMethodName,
                FullName: $"{ServiceName}/{ScheduledMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("ScheduledRequest", $"{ServiceName}.ScheduledRequest",
                [
                    new BowireFieldInfo("paths", 1, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                    {
                        Description = "Only messages to a recipient matching one of these; * for any characters, full path or from /user on (e.g. /user/dock-*).",
                    },
                    new BowireFieldInfo("messageTypes", 2, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                    {
                        Description = "Only messages of a type matching one of these; full or simple type name, * for any characters.",
                    },
                    new BowireFieldInfo("pageSize", 3, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"Messages per page (1-{MaxPageSize}, default {DefaultPageSize}).",
                    },
                    new BowireFieldInfo("pageToken", 4, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = "The nextPageToken of the previous page, to go on from there.",
                    },
                ]),
                OutputType: new BowireMessageInfo("ScheduledPage", $"{ServiceName}.ScheduledPage", []),
                MethodType: "Unary")
            {
                Summary = "The messages scheduled through the system scheduler and still to be sent, in the order they were scheduled: recipient, type, when due, how often they repeat and have fired. Needs akka.scheduler.implementation set to Bowire's scheduler.",
            },
        ]);

    internal static bool IsScheduler(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal readonly record struct Request(string[] Paths, string[] MessageTypes, int PageSize, long? After);

    /// <summary>The request's filters and page; what is missing or wrong takes the default.</summary>
    internal static Request ReadRequest(List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        var none = new Request([], [], DefaultPageSize, null);
        if (string.IsNullOrWhiteSpace(body)) return none;
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return none;
            var pageSize = root.TryGetProperty("pageSize", out var s) && s.ValueKind == JsonValueKind.Number && s.TryGetInt32(out var sv) && sv > 0
                ? Math.Min(sv, MaxPageSize)
                : DefaultPageSize;
            long? after = root.TryGetProperty("pageToken", out var t) && t.ValueKind == JsonValueKind.String
                && long.TryParse(t.GetString(), NumberStyles.None, CultureInfo.InvariantCulture, out var tv) ? tv : null;
            return new Request(
                Patterns.Clean(RequestBody.Strings(root, "paths")),
                Patterns.Clean(RequestBody.Strings(root, "messageTypes")),
                pageSize,
                after);
        }
        catch (JsonException)
        {
            return none;
        }
    }

    /// <summary>
    /// A page of what is scheduled, from after the token on. The token is the
    /// sequence number of the last message on the page: a position in the
    /// order they were scheduled, never an offset.
    /// </summary>
    internal static ScheduledPage Page(BowireScheduler scheduler, Request request)
    {
        var paths = request.Paths.Select(Patterns.Compile).ToArray();
        var types = request.MessageTypes.Select(Patterns.Compile).ToArray();
        var page = new List<ScheduledMessage>(Math.Min(request.PageSize, 64));
        long? last = null;
        var more = false;
        foreach (var entry in scheduler.Pending())
        {
            if (request.After is { } after && entry.Id <= after) continue;
            var recipient = Recipient(entry.Receiver);
            var type = entry.Message.GetType().FullName ?? entry.Message.GetType().Name;
            if (!Matches(paths, recipient) || !Patterns.MatchesType(types, type)) continue;
            if (page.Count == request.PageSize)
            {
                more = true;
                break;
            }
            page.Add(new ScheduledMessage(
                Id: entry.Id,
                Recipient: recipient,
                MessageType: type,
                Message: Text(entry.Message),
                ScheduledAt: entry.ScheduledAt,
                Due: entry.Due,
                IntervalMs: entry.Interval?.TotalMilliseconds,
                Fired: entry.Times));
            last = entry.Id;
        }
        return new ScheduledPage(page, more ? last?.ToString(CultureInfo.InvariantCulture) : null, scheduler.NotRecorded);
    }

    private static bool Matches(Regex[] paths, string recipient)
    {
        try { return Patterns.MatchesPath(paths, recipient); }
        catch (RegexMatchTimeoutException) { return false; }
    }

    internal static InvokeResult Scheduled(ActorSystem system, List<string> jsonMessages)
    {
        if (system.Scheduler is not BowireScheduler scheduler)
        {
            return new InvokeResult(
                Response: JsonSerializer.Serialize(new SchedulerUnavailable(UnavailableReason), SchedulerJson.Default.SchedulerUnavailable),
                DurationMs: 0,
                Status: BowireStreamErrorKinds.NotConfigured,
                Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
        }
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var page = Page(scheduler, ReadRequest(jsonMessages));
        return new InvokeResult(
            Response: JsonSerializer.Serialize(page, SchedulerJson.Default.ScheduledPage),
            DurationMs: watch.ElapsedMilliseconds,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["scheduled"] = page.Messages.Count.ToString(CultureInfo.InvariantCulture),
            });
    }

    // The recipient's path with its address, as the tap names actors.
    private static string Recipient(ICanTell receiver) => receiver switch
    {
        IActorRef actor => actor.Path.ToString(),
        ActorSelection selection => selection.PathString,
        _ => receiver.GetType().FullName ?? receiver.GetType().Name,
    };

    private static string? Text(object message)
    {
        try
        {
            var text = message.ToString();
            return text is { Length: > MessageTextLength } ? text[..MessageTextLength] + "…" : text;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }
}

/// <summary>A page of <c>Scheduler/Scheduled</c> (#108), in the order the messages were scheduled.</summary>
/// <param name="Messages">The scheduled messages on this page.</param>
/// <param name="NextPageToken">Where the next page starts; null on the last.</param>
/// <param name="NotRecorded">Tells scheduled while the records were full, so not listed.</param>
public sealed record ScheduledPage(IReadOnlyList<ScheduledMessage> Messages, string? NextPageToken, long NotRecorded);

/// <summary>One message scheduled to be sent.</summary>
/// <param name="Id">Its sequence number, in the order messages were scheduled.</param>
/// <param name="Recipient">Who gets it: an actor's path, or an actor selection's.</param>
/// <param name="MessageType">The message's type; an actor timer's message shows as Akka's timer wrapper, its text naming the key.</param>
/// <param name="Message">The message's text, shortened.</param>
/// <param name="ScheduledAt">When it was scheduled.</param>
/// <param name="Due">When it is sent next.</param>
/// <param name="IntervalMs">How often it repeats; null for a one-off.</param>
/// <param name="Fired">How often it was sent so far.</param>
public sealed record ScheduledMessage(
    long Id,
    string Recipient,
    string MessageType,
    string? Message,
    DateTime ScheduledAt,
    DateTime Due,
    double? IntervalMs,
    long Fired);

/// <summary>Why <c>Scheduler/Scheduled</c> has nothing to show.</summary>
/// <param name="Reason">What the host has to set.</param>
public sealed record SchedulerUnavailable(string Reason);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(ScheduledPage))]
[JsonSerializable(typeof(SchedulerUnavailable))]
internal sealed partial class SchedulerJson : JsonSerializerContext;
