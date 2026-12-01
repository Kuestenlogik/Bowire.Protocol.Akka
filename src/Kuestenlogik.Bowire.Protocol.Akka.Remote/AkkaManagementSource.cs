// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Nodes;
using Akka.Cluster;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote;

/// <summary>
/// #131 — an Akka.Management endpoint as the server URL
/// (<c>http://10.0.0.5:8558</c>). Akka.Management for .NET serves
/// <c>/cluster-client/receptionist</c>, <c>/remote/address</c> and
/// <c>/bootstrap/seed-nodes</c>: the first tells the CLI where to connect,
/// the last becomes <c>Cluster/SeedNodes</c>. Read-only.
/// </summary>
internal sealed record AkkaManagementSource(Uri BaseUri, string Query)
{
    internal const string ClusterService = "Cluster";
    internal const string SeedNodesMethodName = "SeedNodes";

    private static readonly HttpClient Http = new() { Timeout = TimeSpan.FromSeconds(5) };

    /// <summary>An http(s) URL, with the base path Akka.Management may be configured with; the query (<c>?clientHost=</c>) is kept for the connection.</summary>
    internal static AkkaManagementSource? TryParse(string? url)
    {
        if (string.IsNullOrWhiteSpace(url)) return null;
        var q = url.IndexOf('?', StringComparison.Ordinal);
        var address = q < 0 ? url : url[..q];
        if (!Uri.TryCreate(address.TrimEnd('/') + "/", UriKind.Absolute, out var uri)
            || (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps)) return null;
        return new AkkaManagementSource(uri, q < 0 ? "" : url[(q + 1)..]);
    }

    /// <summary>The receptionist's node as a contact-point URL, with this URL's query.</summary>
    internal async Task<string> ContactUrlAsync(CancellationToken ct)
    {
        using var doc = await GetAsync("cluster-client/receptionist", ct).ConfigureAwait(false);
        var path = doc.RootElement.TryGetProperty("ReceptionistPath", out var p) ? p.GetString() : null;
        var at = path?.IndexOf("/system/", StringComparison.Ordinal) ?? -1;
        if (at <= 0)
            throw new InvalidOperationException($"Akka.Management at {BaseUri} named no ClusterClient receptionist.");
        return path![..at] + (Query.Length > 0 ? "?" + Query : "");
    }

    /// <summary>
    /// The bootstrap's view of the seed nodes: the node answering and up to
    /// five members that are joining, up or weakly up.
    /// </summary>
    internal async Task<string> SeedNodesAsync(CancellationToken ct)
    {
        using var doc = await GetAsync("bootstrap/seed-nodes", ct).ConfigureAwait(false);
        var root = doc.RootElement;
        var nodes = new JsonArray();
        if (root.TryGetProperty("Nodes", out var list) && list.ValueKind == JsonValueKind.Array)
        {
            foreach (var n in list.EnumerateArray())
            {
                nodes.Add(new JsonObject
                {
                    ["address"] = Address(n.GetProperty("Node")),
                    ["uid"] = n.TryGetProperty("NodeUid", out var uid) ? uid.GetInt64() : null,
                    ["status"] = n.TryGetProperty("Status", out var s) && s.ValueKind == JsonValueKind.Number ? StatusName((MemberStatus)s.GetInt32()) : null,
                    ["roles"] = new JsonArray([.. (n.TryGetProperty("Roles", out var r) && r.ValueKind == JsonValueKind.Array
                        ? r.EnumerateArray().Select(e => (JsonNode?)JsonValue.Create(e.GetString()))
                        : [])]),
                });
            }
        }
        return new JsonObject
        {
            ["selfNode"] = root.TryGetProperty("SelfNode", out var self) ? Address(self) : null,
            ["seedNodes"] = nodes,
        }.ToJsonString();
    }

    private async Task<JsonDocument> GetAsync(string route, CancellationToken ct)
    {
        using var response = await Http.GetAsync(new Uri(BaseUri, route), ct).ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
            throw new InvalidOperationException($"Akka.Management at {BaseUri} answered {(int)response.StatusCode} on /{route}.");
        await using var body = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        return await JsonDocument.ParseAsync(body, cancellationToken: ct).ConfigureAwait(false);
    }

    private static string? Address(JsonElement a) =>
        a.ValueKind != JsonValueKind.Object ? null
        : $"{a.GetProperty("Protocol").GetString()}://{a.GetProperty("System").GetString()}@{a.GetProperty("Host").GetString()}:{a.GetProperty("Port").GetInt32()}";

    // The names Cluster/Members uses.
    private static string StatusName(MemberStatus status) => status switch
    {
        MemberStatus.Joining => "joining",
        MemberStatus.Up => "up",
        MemberStatus.WeaklyUp => "weakly-up",
        MemberStatus.Leaving => "leaving",
        MemberStatus.Exiting => "exiting",
        MemberStatus.Down => "down",
        MemberStatus.Removed => "removed",
        _ => status.ToString(),
    };

    internal static bool IsSeedNodes(string service, string method) =>
        string.Equals(service, ClusterService, StringComparison.Ordinal) && string.Equals(method, SeedNodesMethodName, StringComparison.Ordinal);

    /// <summary>Add Cluster/SeedNodes to the host's Cluster service, or as a Cluster service of its own.</summary>
    internal static List<BowireServiceInfo> WithSeedNodes(List<BowireServiceInfo> services, string package)
    {
        var method = new BowireMethodInfo(
            Name: SeedNodesMethodName,
            FullName: $"{ClusterService}/{SeedNodesMethodName}",
            ClientStreaming: false,
            ServerStreaming: false,
            InputType: new BowireMessageInfo("SeedNodesRequest", $"{ClusterService}.SeedNodesRequest", []),
            OutputType: new BowireMessageInfo("SeedNodes", $"{ClusterService}.SeedNodes", []),
            MethodType: "Unary")
        {
            Summary = "The seed nodes Akka.Management's cluster bootstrap reports: the node answering and up to five members that are joining, up or weakly up, with roles and status. Read from /bootstrap/seed-nodes.",
        };
        var cluster = services.FindIndex(s => s.Name == ClusterService);
        if (cluster >= 0)
        {
            services[cluster] = services[cluster] with { Methods = [.. services[cluster].Methods, method] };
            return services;
        }
        return [.. services, new BowireServiceInfo(Name: ClusterService, Package: package, Methods: [method])];
    }
}
