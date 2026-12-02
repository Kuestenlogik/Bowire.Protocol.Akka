// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>
/// What a call of the <c>Streams</c> service asks for (#107); what is missing
/// or wrong takes the default.
/// </summary>
internal readonly record struct StreamsRequest(string? Stream, string? Island, int PageSize, string? PageToken, string[] Names, int IntervalMs)
{
    internal const int DefaultPageSize = 100;
    internal const int MaxPageSize = 1000;
    internal const int DefaultIntervalMs = 2000;
    internal const int MinIntervalMs = 100;
    internal const int MaxIntervalMs = 60_000;

    internal static StreamsRequest Read(IReadOnlyList<string> jsonMessages)
    {
        var none = new StreamsRequest(null, null, DefaultPageSize, null, [], DefaultIntervalMs);
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return none;
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return none;
            var pageSize = root.TryGetProperty("pageSize", out var s) && s.ValueKind == JsonValueKind.Number && s.TryGetInt32(out var sv) && sv > 0
                ? Math.Min(sv, MaxPageSize)
                : DefaultPageSize;
            var interval = root.TryGetProperty("intervalMs", out var i) && i.ValueKind == JsonValueKind.Number && i.TryGetInt32(out var iv)
                ? Math.Clamp(iv, MinIntervalMs, MaxIntervalMs)
                : DefaultIntervalMs;
            return new StreamsRequest(Text(root, "stream"), Text(root, "island"), pageSize, Text(root, "pageToken"),
                Patterns.Clean(RequestBody.Strings(root, "names")), interval);
        }
        catch (JsonException)
        {
            return none;
        }
    }

    private static string? Text(JsonElement root, string name) =>
        root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(v.GetString())
            ? v.GetString()!.Trim()
            : null;
}
