// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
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

    internal static Task<InvokeResult> InvokeAsync(ExtendedActorSystem system, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        _ = ct;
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
        return Task.FromResult(new InvokeResult(null, 0, "NotFound",
            new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = $"{ServiceName}/{method} is not a unary method." }));
    }

    internal static IAsyncEnumerable<string> StreamAsync(ExtendedActorSystem system, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        _ = (system, method, jsonMessages, ct);
        return AsyncEnumerable.Empty<string>();
    }
}
