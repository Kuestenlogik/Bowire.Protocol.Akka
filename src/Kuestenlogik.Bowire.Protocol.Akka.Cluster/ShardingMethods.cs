// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// The <c>Sharding</c> service (#112): <c>Regions</c>, the entity types this
/// node runs sharding for, with every node's shards and the entities in each,
/// and <c>Tell</c>, a message to one entity through its shard region, under
/// the host's Tell policy.
/// </summary>
internal static class ShardingMethods
{
    internal const string ServiceName = "Sharding";
    internal const string RegionsMethodName = "Regions";
    internal const string TellMethodName = "Tell";

    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(5);

    internal static bool IsSharding(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: RegionsMethodName,
                FullName: $"{ServiceName}/{RegionsMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("RegionsRequest", $"{ServiceName}.RegionsRequest",
                [
                    Field("typeNames", 1, "string", repeated: true, "Only these entity types; none for every type this node runs sharding for."),
                    Field("entityIds", 2, "bool", repeated: false, "Also list the entity ids of this node's shards (default false)."),
                    Field("timeoutMs", 3, "int32", repeated: false, "How long to wait for the regions' answers (default 5000)."),
                ]),
                OutputType: new BowireMessageInfo("ShardingState", $"{ServiceName}.ShardingState", []),
                MethodType: "Unary")
            {
                Summary = "The entity types this node runs sharding for: which node holds which shard, how many entities each shard has, and whether entities are remembered.",
            },
            new BowireMethodInfo(
                Name: TellMethodName,
                FullName: $"{ServiceName}/{TellMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("EntityTell", $"{ServiceName}.EntityTell",
                [
                    Field("typeName", 1, "string", repeated: false, "The entity type, as sharding was started with."),
                    Field("entityId", 2, "string", repeated: false, "The entity's id."),
                    Field("messageType", 3, "string", repeated: false, "A message type the host's Tell policy allows, by full name."),
                    Field("message", 4, "string", repeated: false, "The message as JSON."),
                ]),
                OutputType: new BowireMessageInfo("EntityTold", $"{ServiceName}.EntityTold", []),
                MethodType: "Unary")
            {
                Summary = "Send a message to one entity through its shard region, as a ShardingEnvelope (which Akka.NET routes with any message extractor). Needs a Tell policy whose paths allow the entity (e.g. /system/sharding/orders/*) and the message type.",
            },
            ShardingEvents.Method(),
        ]);

    private static BowireFieldInfo Field(string name, int number, string type, bool repeated, string description) =>
        new(name, number, type, repeated ? "repeated" : "optional", IsMap: false, IsRepeated: repeated, MessageType: null, EnumValues: null)
        {
            Description = description,
        };

    internal static async Task<InvokeResult> RegionsAsync(ActorSystem system, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system)) return Refused(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
        var (typeNames, withIds, timeout) = ReadRegionsRequest(jsonMessages);
        var sharding = ClusterSharding.Get(system);
        var self = global::Akka.Cluster.Cluster.Get(system).SelfAddress;
        var types = new List<ShardedType>();
        foreach (var typeName in sharding.ShardTypeNames.Order(StringComparer.Ordinal))
        {
            if (typeNames.Count > 0 && !typeNames.Contains(typeName)) continue;
            var region = sharding.ShardRegion(typeName);
            var stats = await region.Ask<ClusterShardingStats>(new GetClusterShardingStats(timeout), timeout, ct).ConfigureAwait(false);
            var local = await region.Ask<CurrentShardRegionState>(GetShardRegionState.Instance, timeout, ct).ConfigureAwait(false);
            var localIds = local.Shards.ToDictionary(s => s.ShardId, s => s.EntityIds, StringComparer.Ordinal);
            var nodes = stats.Regions
                .OrderBy(r => r.Key.ToString(), StringComparer.Ordinal)
                .Select(r => new ShardedNode(
                    Address: r.Key.ToString(),
                    Shards: [.. r.Value.Stats
                        .OrderBy(s => s.Key, StringComparer.Ordinal)
                        .Select(s => new ShardInfo(
                            ShardId: s.Key,
                            Entities: s.Value,
                            EntityIds: withIds && r.Key == self && localIds.TryGetValue(s.Key, out var ids) ? [.. ids.Order(StringComparer.Ordinal)] : null))],
                    FailedShards: r.Value.Failed.Count == 0 ? null : [.. r.Value.Failed.Order(StringComparer.Ordinal)]))
                .ToList();
            types.Add(new ShardedType(typeName, sharding.Settings.RememberEntities, nodes));
        }
        return new InvokeResult(
            Response: JsonSerializer.Serialize(new ShardingState(self.ToString(), types), ShardingJson.Default.ShardingState),
            DurationMs: 0,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["types"] = types.Count.ToString(CultureInfo.InvariantCulture),
                ["entities"] = types.Sum(t => t.Nodes.Sum(n => n.Shards.Sum(s => s.Entities))).ToString(CultureInfo.InvariantCulture),
            });
    }

    private static (HashSet<string> TypeNames, bool EntityIds, TimeSpan Timeout) ReadRegionsRequest(IReadOnlyList<string> jsonMessages)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        var ids = false;
        var timeout = DefaultTimeout;
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return (names, ids, timeout);
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return (names, ids, timeout);
            foreach (var n in RequestBody.Strings(root, "typeNames")) names.Add(n);
            if (root.TryGetProperty("entityIds", out var e) && e.ValueKind is JsonValueKind.True) ids = true;
            if (root.TryGetProperty("timeoutMs", out var t) && t.TryGetInt32(out var ms) && ms > 0) timeout = TimeSpan.FromMilliseconds(ms);
        }
        catch (JsonException)
        {
            // A body that is not JSON asks for everything.
        }
        return (names, ids, timeout);
    }

    /// <summary>
    /// One message to one entity, through its shard region. Allowed only
    /// where the host's Tell policy allows the entity's path
    /// (<c>/system/sharding/{type}/{shard}/{id}</c>, the shard as <c>*</c>) and
    /// the message type; every tell is logged like the others.
    /// </summary>
    internal static InvokeResult Tell(ActorSystem system, IReadOnlyList<string> jsonMessages)
    {
        if (!ClusterMethods.RunsCluster(system)) return Refused(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
        if (system is not ExtendedActorSystem ext) return Refused("Error", "The actor system is not an extended one.");
        var extension = BowireAkkaExtensionProvider.Instance.Apply(ext);
        var policy = extension.TellPolicy;
        if (policy is null) return Refused("PermissionDenied", "Tell is off: the host has not enabled a Tell policy.");

        string? typeName, entityId, messageType;
        JsonElement message;
        try
        {
            using var doc = JsonDocument.Parse(jsonMessages is { Count: > 0 } ? jsonMessages[0] : "{}");
            var root = doc.RootElement;
            typeName = Text(root, "typeName");
            entityId = Text(root, "entityId");
            messageType = Text(root, "messageType");
            message = root.TryGetProperty("message", out var m)
                ? (m.ValueKind == JsonValueKind.String ? JsonDocument.Parse(m.GetString()!).RootElement.Clone() : m.Clone())
                : default;
        }
        catch (JsonException ex)
        {
            return Refused("InvalidArgument", "The request is not valid JSON: " + ex.Message);
        }
        if (string.IsNullOrEmpty(typeName) || string.IsNullOrEmpty(entityId) || string.IsNullOrEmpty(messageType))
            return Refused("InvalidArgument", "typeName, entityId and messageType are required.");

        var sharding = ClusterSharding.Get(system);
        if (!sharding.ShardTypeNames.Contains(typeName))
            return Refused("NotFound", $"This node runs no sharding for '{typeName}'.");
        var path = $"/system/sharding/{typeName}/*/{entityId}";
        if (!policy.AllowsPath(path))
            return Refused("PermissionDenied", $"The Tell policy does not allow {path}.");
        if (!policy.MessageTypes.ContainsKey(messageType))
            return Refused("PermissionDenied", $"The Tell policy does not allow the message type {messageType}.");

        object? read;
        try
        {
            read = policy.Read(messageType, message);
        }
        catch (JsonException ex)
        {
            return Refused("InvalidArgument", $"The message does not read as {messageType}: {ex.Message}");
        }
        if (read is null) return Refused("InvalidArgument", $"The message reads as no {messageType}.");

        var region = sharding.ShardRegion(typeName);
        region.Tell(new ShardingEnvelope(entityId, read), ActorRefs.NoSender);
        extension.AuditTell(new TellTarget(system.ActorSelection(region.Path), path, read));
        return new InvokeResult(
            Response: JsonSerializer.Serialize(new EntityTold(typeName, entityId, messageType), ShardingJson.Default.EntityTold),
            DurationMs: 0,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
    }

    private static string? Text(JsonElement root, string name) =>
        root.ValueKind == JsonValueKind.Object && root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static InvokeResult Refused(string status, string reason) => new(
        Response: JsonSerializer.Serialize(new ClusterUnavailable(reason), ShardingJson.Default.ClusterUnavailable),
        DurationMs: 0,
        Status: status,
        Metadata: new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = reason });
}

/// <summary>The answer of <c>Sharding/Regions</c>.</summary>
internal sealed record ShardingState(string Self, IReadOnlyList<ShardedType> Types);

/// <summary>One entity type and where its shards are.</summary>
/// <param name="TypeName">The type name sharding was started with.</param>
/// <param name="RememberEntities">Whether entities are remembered (akka.cluster.sharding.remember-entities): restarted after a rebalance or crash.</param>
/// <param name="Nodes">Every node's shards of this type.</param>
internal sealed record ShardedType(string TypeName, bool RememberEntities, IReadOnlyList<ShardedNode> Nodes);

/// <summary>A node's shards of one type.</summary>
internal sealed record ShardedNode(string Address, IReadOnlyList<ShardInfo> Shards, IReadOnlyList<string>? FailedShards);

/// <summary>A shard: how many entities it has, and on the observing node, which.</summary>
internal sealed record ShardInfo(string ShardId, int Entities, IReadOnlyList<string>? EntityIds);

/// <summary>What <c>Sharding/Tell</c> sent.</summary>
internal sealed record EntityTold(string TypeName, string EntityId, string MessageType);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(ShardingState))]
[JsonSerializable(typeof(EntityTold))]
[JsonSerializable(typeof(ClusterUnavailable))]
internal sealed partial class ShardingJson : JsonSerializerContext;
