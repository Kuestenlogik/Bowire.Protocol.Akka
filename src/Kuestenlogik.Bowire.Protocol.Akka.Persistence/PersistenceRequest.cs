// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;

namespace Kuestenlogik.Bowire.Protocol.Akka.Persistence;

/// <summary>
/// What a call of the <c>Persistence</c> service asks for (#106); what is
/// missing or wrong takes the default.
/// </summary>
internal readonly record struct PersistenceRequest(
    string? PersistenceId,
    string? Tag,
    int PageSize,
    string? PageToken,
    PayloadFormat Payload,
    string[] Paths)
{
    internal const int DefaultPageSize = 100;
    internal const int MaxPageSize = 1000;

    internal static PersistenceRequest Read(IReadOnlyList<string> jsonMessages)
    {
        var none = new PersistenceRequest(null, null, DefaultPageSize, null, PayloadFormat.Auto, []);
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
            // The events are the point here, so they come as JSON unless the
            // request says otherwise, in the tap's terms (#30).
            var payload = root.TryGetProperty("payloadFormat", out _)
                ? BowireAkkaProtocol.ReadPayloadFormat([body])
                : PayloadFormat.Auto;
            return new PersistenceRequest(
                Text(root, "persistenceId"),
                Text(root, "tag"),
                pageSize,
                Text(root, "pageToken"),
                payload,
                Patterns.Clean(RequestBody.Strings(root, "paths")));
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
