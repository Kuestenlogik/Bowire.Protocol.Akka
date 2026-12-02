// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Text.Json;
using Kuestenlogik.Bowire.Models;
using Kuestenlogik.Bowire.Semantics;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The <c>Tree</c> service (#100): <c>Children</c>, an actor's children a
/// page at a time. How the tree changes is <c>Lifecycle/Events</c> with a
/// pattern for the subtree; the tree adds no second stream of the same events.
/// </summary>
internal static class TreeMethods
{
    internal const string ServiceName = "Tree";
    internal const string ChildrenMethodName = "Children";

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: ChildrenMethodName,
                FullName: $"{ServiceName}/{ChildrenMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("ChildrenRequest", $"{ServiceName}.ChildrenRequest",
                [
                    new BowireFieldInfo("path", 1, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = "The actor whose children to list: /user, /system, /user/dock-1, or / for the two guardians (default /user).",
                    },
                    new BowireFieldInfo("pageSize", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"Children per page (1-{ActorTree.MaxPageSize}, default {ActorTree.DefaultPageSize}).",
                    },
                    new BowireFieldInfo("pageToken", 3, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = "The nextPageToken of the previous page, to go on from there.",
                    },
                ]),
                OutputType: new BowireMessageInfo("ActorTreePage", $"{ServiceName}.ActorTreePage", []),
                MethodType: "Unary")
            {
                Summary = "An actor's children in name order, each with its type, child count, mailbox depth, restarts, and whether it is tapped and may be told.",
            },
        ]);

    internal static bool IsTree(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    /// <summary>A <c>Children</c> answer's nodes are the actor tree, so its view mounts on them.</summary>
    internal static IEnumerable<Annotation> SchemaHints(string serviceId, string methodId)
    {
        if (!IsTree(serviceId) || !string.Equals(methodId, ChildrenMethodName, StringComparison.Ordinal)) yield break;
        yield return new Annotation(
            new AnnotationKey(serviceId, methodId, AnnotationKey.Wildcard, "$.nodes"),
            new SemanticTag(ActorTreeExtension.Kind),
            AnnotationSource.Plugin);
    }

    /// <summary>Path, page size and token from the request body; what is missing or wrong takes the default.</summary>
    internal static (string Path, int PageSize, string? PageToken) ReadRequest(List<string> jsonMessages)
    {
        var path = "/user";
        var pageSize = ActorTree.DefaultPageSize;
        string? token = null;
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return (path, pageSize, token);
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return (path, pageSize, token);
            if (root.TryGetProperty("path", out var p) && p.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(p.GetString()))
                path = p.GetString()!;
            if (root.TryGetProperty("pageSize", out var s) && s.TryGetInt32(out var sv) && sv > 0)
                pageSize = Math.Min(sv, ActorTree.MaxPageSize);
            if (root.TryGetProperty("pageToken", out var t) && t.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(t.GetString()))
                token = t.GetString();
        }
        catch (JsonException)
        {
            // A body that is not JSON asks for the default page.
        }
        return (path, pageSize, token);
    }

    internal static InvokeResult Children(ActorTree tree, List<string> jsonMessages)
    {
        var (path, pageSize, token) = ReadRequest(jsonMessages);
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var page = tree.Children(path, pageSize, token);
        var metadata = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["children"] = page.Nodes.Count.ToString(CultureInfo.InvariantCulture),
        };
        return new InvokeResult(
            Response: JsonSerializer.Serialize(page, TreeJson.Default.ActorTreePage),
            DurationMs: watch.ElapsedMilliseconds,
            // No such actor is an answer, not a failure of the call.
            Status: page.Parent is null ? "NotFound" : "OK",
            Metadata: metadata);
    }
}
