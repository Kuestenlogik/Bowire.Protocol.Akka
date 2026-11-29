// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Runtime.CompilerServices;
using System.Text.Json;
using Akka.Event;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>The <c>Log</c> service (#102): <c>Events</c>, the actor system's own log events as they are logged.</summary>
internal static class LogMethods
{
    internal const string ServiceName = "Log";
    internal const string EventsMethodName = "Events";

    internal static BowireServiceInfo Service(string package, LogLevel systemLevel) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: EventsMethodName,
                FullName: $"{ServiceName}/{EventsMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("LogRequest", $"{ServiceName}.LogRequest",
                [
                    new BowireFieldInfo("minLevel", 1, "enum", "optional", IsMap: false, IsRepeated: false, MessageType: null,
                        EnumValues: [.. Enum.GetValues<LogLevel>().Select(l => new BowireEnumValue(LogTap.NameOf(l), (int)l))])
                    {
                        Description = $"The lowest level to show (default Debug). The actor system logs from {LogTap.NameOf(systemLevel)} up; below that nothing is published.",
                    },
                    new BowireFieldInfo("sources", 2, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                    {
                        Description = "Only events whose log source or logging type matches one of these; * for any characters (e.g. /user/dock-*, Cluster*).",
                    },
                    new BowireFieldInfo("paths", 3, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                    {
                        Description = "Only events logged by an actor matching one of these; full path or from /user on.",
                    },
                ]),
                OutputType: new BowireMessageInfo("LogEntry", $"{ServiceName}.LogEntry", []),
                MethodType: "ServerStreaming")
            {
                Summary = "The actor system's log events as they are logged: level, source, message, exception. The host's akka.loglevel decides what is published.",
            },
        ]);

    internal static bool IsLog(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    /// <summary>The filter a request asks for; a body that is not a JSON object asks for everything.</summary>
    internal static LogFilter? ReadRequest(List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return null;
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return null;
            var level = LogLevel.DebugLevel;
            if (root.TryGetProperty("minLevel", out var l))
            {
                if (l.ValueKind == JsonValueKind.String && LogTap.Parse(l.GetString()) is { } named) level = named;
                else if (l.ValueKind == JsonValueKind.Number && l.TryGetInt32(out var n) && Enum.IsDefined((LogLevel)n)) level = (LogLevel)n;
            }
            var filter = new LogFilter(level, RequestBody.Strings(root, "sources"), RequestBody.Strings(root, "paths"));
            return filter.IsEmpty ? null : filter;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>The log events from now on, until cancelled.</summary>
    internal static async IAsyncEnumerable<string> EventsAsync(
        LogTap log, List<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        var reader = log.Subscribe(ReadRequest(jsonMessages), out var token);
        try
        {
            await foreach (var entry in reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(entry, LogJson.Default.LogEntry);
            }
        }
        finally
        {
            log.Unsubscribe(token);
        }
    }
}
