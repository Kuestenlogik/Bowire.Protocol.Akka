// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The <c>Lifecycle</c> service (#101): <c>Events</c>, the actors starting,
/// stopping, restarting and resuming as they do, and <c>Restarts</c>, which
/// actors restarted how often.
/// </summary>
internal static class LifecycleMethods
{
    internal const string ServiceName = "Lifecycle";
    internal const string EventsMethodName = "Events";
    internal const string RestartsMethodName = "Restarts";

    private const int DefaultTop = 50;

    private const string TelemetryNote = " Needs akka.actor.telemetry.enabled = on in the host's configuration.";

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: EventsMethodName,
                FullName: $"{ServiceName}/{EventsMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("LifecycleRequest", $"{ServiceName}.LifecycleRequest", FilterFields()),
                OutputType: new BowireMessageInfo("LifecycleEvent", $"{ServiceName}.LifecycleEvent", []),
                MethodType: "ServerStreaming")
            {
                Summary = "Actors started, stopped, restarted and resumed, with the supervisor's directive and the exception behind it." + TelemetryNote,
            },
            new BowireMethodInfo(
                Name: RestartsMethodName,
                FullName: $"{ServiceName}/{RestartsMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("RestartsRequest", $"{ServiceName}.RestartsRequest",
                [
                    .. FilterFields(),
                    new BowireFieldInfo("top", 3, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"Only this many, the most restarted actors; 0 for all (default {DefaultTop}).",
                    },
                ]),
                OutputType: new BowireMessageInfo("ActorRestarts", $"{ServiceName}.ActorRestarts", []),
                MethodType: "Unary")
            {
                Summary = "The actors restarted since the plugin started, most restarts first, with the latest exception." + TelemetryNote,
            },
        ]);

    private static List<BowireFieldInfo> FilterFields() =>
    [
        new BowireFieldInfo("paths", 1, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
        {
            Description = "Only actors matching one of these; * for any characters, full path or from /user on (e.g. /user/dock-*).",
        },
        new BowireFieldInfo("actorTypes", 2, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
        {
            Description = "Only actors of a type matching one of these; full or simple type name, * for any characters (e.g. Dock*).",
        },
    ];

    internal static bool IsLifecycle(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    /// <summary>The filter and the top-N a request asks for; a body that is not a JSON object asks for everything.</summary>
    internal static (LifecycleFilter? Filter, int Top) ReadRequest(List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return (null, DefaultTop);
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return (null, DefaultTop);
            var filter = new LifecycleFilter(RequestBody.Strings(root, "paths"), RequestBody.Strings(root, "actorTypes"));
            var top = root.TryGetProperty("top", out var t) && t.TryGetInt32(out var tv) && tv >= 0 ? tv : DefaultTop;
            return (filter.IsEmpty ? null : filter, top);
        }
        catch (JsonException)
        {
            return (null, DefaultTop);
        }
    }

    internal static InvokeResult Restarts(LifecycleTracker tracker, List<string> jsonMessages)
    {
        if (!tracker.Start())
        {
            return new InvokeResult(
                Response: JsonSerializer.Serialize(new LifecycleUnavailable(LifecycleTracker.UnavailableReason), LifecycleJson.Default.LifecycleUnavailable),
                DurationMs: 0,
                Status: BowireStreamErrorKinds.NotConfigured,
                Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
        }
        var (filter, top) = ReadRequest(jsonMessages);
        var restarts = tracker.Restarts(filter, top);
        return new InvokeResult(
            Response: JsonSerializer.Serialize([.. restarts], LifecycleJson.Default.ListActorRestarts),
            DurationMs: 0,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["actors"] = restarts.Count.ToString(CultureInfo.InvariantCulture),
            });
    }

    /// <summary>
    /// The events from now on until cancelled; where the system does not
    /// publish them, one frame that says why, and the end.
    /// </summary>
    internal static async IAsyncEnumerable<string> EventsAsync(
        LifecycleTracker tracker, List<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        var reader = tracker.Subscribe(ReadRequest(jsonMessages).Filter, out var token);
        if (reader is null)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, LifecycleTracker.UnavailableReason);
            yield break;
        }
        try
        {
            await foreach (var e in reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(e, LifecycleJson.Default.LifecycleEvent);
            }
        }
        finally
        {
            tracker.Unsubscribe(token);
        }
    }
}

/// <summary>Reading request bodies, the same way for every method.</summary>
internal static class RequestBody
{
    /// <summary>An array of strings, or a single string for one value; anything else is none.</summary>
    internal static List<string> Strings(JsonElement root, string name)
    {
        if (!root.TryGetProperty(name, out var v)) return [];
        return v.ValueKind switch
        {
            JsonValueKind.String => [v.GetString()!],
            JsonValueKind.Array => [.. v.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!)],
            _ => [],
        };
    }
}
