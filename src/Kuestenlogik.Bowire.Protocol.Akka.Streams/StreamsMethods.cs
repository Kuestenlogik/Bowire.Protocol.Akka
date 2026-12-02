// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Akka.Actor;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>
/// The <c>Streams</c> service (#107): the running materialized streams, by
/// materializer and async island.
/// </summary>
internal static class StreamsMethods
{
    internal const string ServiceName = "Streams";
    internal const string IslandsMethodName = "Islands";
    internal const string StagesMethodName = "Stages";
    internal const string MetersMethodName = "Meters";
    internal const string RatesMethodName = "Rates";
    internal const string EventsMethodName = "Events";

    internal static bool IsStreams(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            Method(IslandsMethodName, streaming: false, "IslandsRequest", "IslandPage",
            [
                new BowireFieldInfo("stream", 1, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = "Only the islands of one stream (e.g. harbor-0), or of every stream of a materializer by its name prefix (harbor).",
                },
                new BowireFieldInfo("pageSize", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = $"Islands per page (1-{StreamsRequest.MaxPageSize}, default {StreamsRequest.DefaultPageSize}).",
                },
                new BowireFieldInfo("pageToken", 3, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = "The nextPageToken of the previous page, to go on from there.",
                },
            ],
            "The running streams: each async island of a materialized graph, the stream it belongs to, and the boundary events waiting in front of it."),
            Method(StagesMethodName, streaming: false, "StagesRequest", "StageGraph",
            [
                new BowireFieldInfo("island", 1, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = "The island, by the path Islands gives it.",
                },
            ],
            "The stages of one island and, per connection between them, whether it waits on demand (upstream backpressured) or on input, taken inside the island."),
            Method(MetersMethodName, streaming: false, "MetersRequest", "MeterPage",
            [
                Names(1),
                new BowireFieldInfo("pageSize", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = $"Meters per page (1-{StreamsRequest.MaxPageSize}, default {StreamsRequest.DefaultPageSize}).",
                },
                new BowireFieldInfo("pageToken", 3, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = "The nextPageToken of the previous page, to go on from there.",
                },
            ],
            "The running meters the host put into its graphs with BowireStreams.Meter: elements passed through, and time spent waiting on input and on demand since their stream started."),
            Method(RatesMethodName, streaming: true, "RatesRequest", "MeterRates",
            [
                Names(1),
                new BowireFieldInfo("intervalMs", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                {
                    Description = $"How often a report comes, in milliseconds ({StreamsRequest.MinIntervalMs}-{StreamsRequest.MaxIntervalMs}, default {StreamsRequest.DefaultIntervalMs}).",
                },
            ],
            "Per interval, each meter's elements per second and the share of the interval it waited on input and on demand (backpressure)."),
            Method(EventsMethodName, streaming: true, "EventsRequest", "MeterEvent", [Names(1)],
            "The meters' streams starting, completing, failing (with why), being cancelled or torn down, as it happens."),
        ]);

    private static BowireFieldInfo Names(int number) =>
        new("names", number, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
        {
            Description = "Only meters with a name matching one of these; * for any characters.",
        };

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

    internal static Task<InvokeResult> InvokeAsync(ExtendedActorSystem system, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        var request = StreamsRequest.Read(jsonMessages);
        if (string.Equals(method, IslandsMethodName, StringComparison.Ordinal))
        {
            var watch = System.Diagnostics.Stopwatch.StartNew();
            var page = Islands.Page(system, request);
            return Task.FromResult(new InvokeResult(
                Response: JsonSerializer.Serialize(page, StreamsJson.Default.IslandPage),
                DurationMs: watch.ElapsedMilliseconds,
                Status: "OK",
                Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["islands"] = page.Islands.Count.ToString(CultureInfo.InvariantCulture),
                }));
        }
        if (string.Equals(method, StagesMethodName, StringComparison.Ordinal)) return StagesAsync(system, request, ct);
        if (string.Equals(method, MetersMethodName, StringComparison.Ordinal))
        {
            var meters = Meters.Page(system, request);
            return Task.FromResult(new InvokeResult(
                Response: JsonSerializer.Serialize(meters, StreamsJson.Default.MeterPage),
                DurationMs: 0,
                Status: "OK",
                Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["meters"] = meters.Meters.Count.ToString(CultureInfo.InvariantCulture),
                }));
        }
        return Task.FromResult(new InvokeResult(null, 0, "NotFound",
            new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = $"{ServiceName}/{method} is not a unary method." }));
    }

    internal const string InvalidArgument = "InvalidArgument";
    internal const string Unavailable = "Unavailable";

    private static async Task<InvokeResult> StagesAsync(ExtendedActorSystem system, StreamsRequest request, CancellationToken ct)
    {
        if (request.Island is not { } path) return Failed(InvalidArgument, "island is required: a path as Islands gives it.");
        var island = Islands.All(system).Select(x => x.Island)
            .FirstOrDefault(i => string.Equals(i.Path.ToStringWithoutAddress(), path, StringComparison.Ordinal));
        if (island is null) return Failed("NotFound", $"No island runs at {path}.");
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var (graph, reason) = await StageSnapshot.TakeAsync(system, island, ct).ConfigureAwait(false);
        if (graph is null) return Failed(Unavailable, reason!);
        return new InvokeResult(
            Response: JsonSerializer.Serialize(graph, StreamsJson.Default.StageGraph),
            DurationMs: watch.ElapsedMilliseconds,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["stages"] = graph.Parts.Sum(p => p.Stages.Count).ToString(CultureInfo.InvariantCulture),
            });
    }

    private static InvokeResult Failed(string status, string reason) => new(
        Response: JsonSerializer.Serialize(new StreamsUnavailable(reason), StreamsJson.Default.StreamsUnavailable),
        DurationMs: 0,
        Status: status,
        Metadata: new Dictionary<string, string>(StringComparer.Ordinal));

    internal static async IAsyncEnumerable<string> StreamAsync(
        ExtendedActorSystem system, string method, IReadOnlyList<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        var request = StreamsRequest.Read(jsonMessages);
        if (string.Equals(method, RatesMethodName, StringComparison.Ordinal))
        {
            await foreach (var report in Meters.RatesAsync(system, request, ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(report, StreamsJson.Default.MeterRates);
            }
        }
        else if (string.Equals(method, EventsMethodName, StringComparison.Ordinal))
        {
            await foreach (var e in Meters.EventsAsync(system, request, ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(e, StreamsJson.Default.MeterEvent);
            }
        }
    }
}
