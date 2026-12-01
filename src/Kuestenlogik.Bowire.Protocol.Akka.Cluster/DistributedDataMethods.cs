// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using Akka.Actor;
using Akka.DistributedData;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// The <c>DistributedData</c> service (#115), read-only: <c>Keys</c>, the keys
/// of the replicator; <c>Get</c>, a key's value with its CRDT type and a
/// readable rendering, from this node's replica or with a read consistency;
/// <c>Changes</c>, a key's changes as they arrive at this node.
/// </summary>
internal static class DistributedDataMethods
{
    internal const string ServiceName = "DistributedData";
    internal const string KeysMethodName = "Keys";
    internal const string GetMethodName = "Get";
    internal const string ChangesMethodName = "Changes";

    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(5);

    internal static bool IsDistributedData(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: KeysMethodName,
                FullName: $"{ServiceName}/{KeysMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("KeysRequest", $"{ServiceName}.KeysRequest", []),
                OutputType: new BowireMessageInfo("Keys", $"{ServiceName}.Keys", []),
                MethodType: "Unary")
            {
                Summary = "The keys the replicator holds.",
            },
            new BowireMethodInfo(
                Name: GetMethodName,
                FullName: $"{ServiceName}/{GetMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("GetRequest", $"{ServiceName}.GetRequest",
                [
                    Field("key", 1, "string", "The key's id."),
                    Field("consistency", 2, "string", "local (this node's replica, default), majority, all, or a number n to read from n replicas."),
                    Field("timeoutMs", 3, "int32", "How long a read from other nodes may take (default 5000)."),
                ]),
                OutputType: new BowireMessageInfo("ReplicatedValue", $"{ServiceName}.ReplicatedValue", []),
                MethodType: "Unary")
            {
                Summary = "A key's value: its CRDT type and a readable rendering, from this node's replica or read with a consistency across nodes.",
            },
            new BowireMethodInfo(
                Name: ChangesMethodName,
                FullName: $"{ServiceName}/{ChangesMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("ChangesRequest", $"{ServiceName}.ChangesRequest", [Field("key", 1, "string", "The key's id.")]),
                OutputType: new BowireMessageInfo("ReplicatedValue", $"{ServiceName}.ReplicatedValue", []),
                MethodType: "ServerStreaming")
            {
                Summary = "A key's value each time it changes on this node, starting with the current one.",
            },
        ]);

    private static BowireFieldInfo Field(string name, int number, string type, string description) =>
        new(name, number, type, "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null) { Description = description };

    internal static async Task<InvokeResult> KeysAsync(ActorSystem system, CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system)) return Answer(BowireStreamErrorKinds.NotConfigured, Reason(ClusterMethods.UnavailableReason));
        var keys = await DistributedData.Get(system).GetKeysAsync(ct).ConfigureAwait(false);
        var sorted = keys.Order(StringComparer.Ordinal).ToList();
        var array = new JsonArray([.. sorted.Select(k => (JsonNode)JsonValue.Create(k)!)]);
        return Answer("OK", array, new Dictionary<string, string>(StringComparer.Ordinal) { ["keys"] = sorted.Count.ToString(CultureInfo.InvariantCulture) });
    }

    internal static async Task<InvokeResult> GetAsync(ActorSystem system, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system) || system is not ExtendedActorSystem ext)
            return Answer(BowireStreamErrorKinds.NotConfigured, Reason(ClusterMethods.UnavailableReason));
        var request = Read(jsonMessages);
        var key = Text(request, "key");
        if (string.IsNullOrEmpty(key)) return Answer("InvalidArgument", Reason("A key is required."));
        var timeout = request?["timeoutMs"] is JsonValue t && t.TryGetValue<int>(out var ms) && ms > 0 ? TimeSpan.FromMilliseconds(ms) : DefaultTimeout;
        var (consistency, name) = Consistency(Text(request, "consistency"), timeout);
        if (consistency is null) return Answer("InvalidArgument", Reason("consistency is local, majority, all, or a number of replicas."));

        var replicator = DistributedData.Get(system).Replicator;
        var answer = await replicator.Ask<IGetResponse>(Dsl.Get(new AnyKey(key), consistency), timeout + TimeSpan.FromSeconds(1), ct).ConfigureAwait(false);
        return answer switch
        {
            GetSuccess success => Answer("OK", Value(ext, key, success.Data, name)),
            NotFound => Answer("NotFound", Reason($"No value for '{key}'.")),
            GetFailure => Answer("DeadlineExceeded", Reason($"The read with consistency {name} did not complete within {timeout.TotalSeconds:0.###} s.")),
            _ => Answer("Error", Reason(answer.GetType().Name)),
        };
    }

    /// <summary>A key's value each time it changes, until cancelled.</summary>
    internal static async IAsyncEnumerable<string> ChangesAsync(
        ActorSystem system, IReadOnlyList<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system) || system is not ExtendedActorSystem ext)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
            yield break;
        }
        var key = Text(Read(jsonMessages), "key");
        if (string.IsNullOrEmpty(key))
        {
            yield return BowireStreamErrorEnvelope.Frame("InvalidArgument", "A key is required.");
            yield break;
        }
        var channel = Channel.CreateUnbounded<IReplicatedData>(new UnboundedChannelOptions { SingleReader = true });
        var replicator = DistributedData.Get(system).Replicator;
        var subscriber = system.ActorOf(Props.Create(() => new ChangesSubscriber(channel.Writer)));
        var subscription = Dsl.Subscribe(new AnyKey(key), subscriber);
        replicator.Tell(subscription);
        try
        {
            await foreach (var data in channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                yield return Value(ext, key, data, "local").ToJsonString();
            }
        }
        finally
        {
            replicator.Tell(Dsl.Unsubscribe(new AnyKey(key), subscriber));
            system.Stop(subscriber);
        }
    }

    private static (IReadConsistency? Consistency, string Name) Consistency(string? text, TimeSpan timeout) => text?.Trim().ToUpperInvariant() switch
    {
        null or "" or "LOCAL" => (ReadLocal.Instance, "local"),
        "MAJORITY" => (new ReadMajority(timeout), "majority"),
        "ALL" => (new ReadAll(timeout), "all"),
        var n when int.TryParse(n, NumberStyles.Integer, CultureInfo.InvariantCulture, out var count) && count > 0 => (new ReadFrom(count, timeout), n),
        _ => (null, ""),
    };

    // ---- rendering ----

    /// <summary>The value as an answer: key, CRDT type, and a readable rendering.</summary>
    internal static JsonObject Value(ExtendedActorSystem system, string key, IReplicatedData data, string consistency) => new()
    {
        ["key"] = key,
        ["crdtType"] = CrdtTypeName(data.GetType()),
        ["consistency"] = consistency,
        ["value"] = Render(system, data),
    };

    // GSet`1[System.String] -> GSet<String>.
    private static string CrdtTypeName(Type type) => type.IsGenericType
        ? type.Name[..type.Name.IndexOf('`', StringComparison.Ordinal)] + "<" + string.Join(", ", type.GetGenericArguments().Select(CrdtTypeName)) + ">"
        : type.Name;

    /// <summary>
    /// A CRDT as what it holds: a counter its number, a flag its state, a set
    /// its elements, a register its value (with who wrote it when), a map its
    /// entries, each rendered the same way. The generic CRDTs are read through
    /// their public properties; trimmed and AOT hosts are #120.
    /// </summary>
    private static JsonNode? Render(ExtendedActorSystem system, object? data)
    {
        switch (data)
        {
            case null: return null;
            case Flag flag: return JsonValue.Create(flag.Enabled);
            case GCounter g: return JsonValue.Create(g.Value.ToString(CultureInfo.InvariantCulture));
            case PNCounter p: return JsonValue.Create(p.Value.ToString(CultureInfo.InvariantCulture));
            case string s: return JsonValue.Create(s);
            // Counters count in BigInteger and ulong; as text, so no reader
            // loses digits.
            case System.Numerics.BigInteger big: return JsonValue.Create(big.ToString(CultureInfo.InvariantCulture));
            case ulong u: return JsonValue.Create(u.ToString(CultureInfo.InvariantCulture));
            case long l: return JsonValue.Create(l.ToString(CultureInfo.InvariantCulture));
            case int i: return JsonValue.Create(i);
            case bool b: return JsonValue.Create(b);
            case double d: return JsonValue.Create(d);
        }
        var type = data.GetType();
        if (type.IsGenericType && type.Name.StartsWith("LWWRegister`", StringComparison.Ordinal))
        {
            return new JsonObject
            {
                ["value"] = Render(system, type.GetProperty("Value")?.GetValue(data)),
                ["updatedBy"] = type.GetProperty("UpdatedBy")?.GetValue(data)?.ToString(),
                ["timestamp"] = JsonValue.Create(type.GetProperty("Timestamp")?.GetValue(data) is long ts ? ts : 0L),
            };
        }
        if (type.GetProperty("Entries")?.GetValue(data) is IEnumerable entries)
        {
            var map = new JsonObject();
            foreach (var entry in entries)
            {
                var entryType = entry.GetType();
                var k = entryType.GetProperty("Key")?.GetValue(entry)?.ToString() ?? "";
                map[k] = Render(system, entryType.GetProperty("Value")?.GetValue(entry));
            }
            return map;
        }
        if (type.GetProperty("Elements")?.GetValue(data) is IEnumerable elements) return Items(system, elements);
        if (data is IReplicatedData && data is IEnumerable enumerable) return Items(system, enumerable);
        // Anything else is an element value: the payload renderer's best.
        return PayloadRenderer.Render(system, data, PayloadFormat.Auto) is { } rendered
            ? JsonNode.Parse(rendered.GetRawText())
            : JsonValue.Create(data.ToString());
    }

    private static JsonArray Items(ExtendedActorSystem system, IEnumerable items)
    {
        var rendered = items.Cast<object?>().Select(i => Render(system, i)).ToList();
        // Sorted by their text, so two reads of the same set compare equal.
        return new JsonArray([.. rendered.OrderBy(n => n?.ToJsonString(), StringComparer.Ordinal)]);
    }

    // ---- plumbing ----

    private static JsonObject? Read(IReadOnlyList<string> jsonMessages)
    {
        try
        {
            return JsonNode.Parse(jsonMessages is { Count: > 0 } && !string.IsNullOrWhiteSpace(jsonMessages[0]) ? jsonMessages[0] : "{}") as JsonObject;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string? Text(JsonObject? obj, string name) =>
        obj?[name] is JsonValue v && v.TryGetValue<string>(out var s) ? s : null;

    private static JsonObject Reason(string reason) => new() { ["reason"] = reason };

    private static InvokeResult Answer(string status, JsonNode body, Dictionary<string, string>? metadata = null) => new(
        Response: body.ToJsonString(),
        DurationMs: 0,
        Status: status,
        Metadata: metadata ?? new Dictionary<string, string>(StringComparer.Ordinal));
}

/// <summary>A key for any value: the replicator matches keys by id alone.</summary>
internal sealed class AnyKey(string id) : Key<IReplicatedData>(id);

/// <summary>A key's changes, into one stream.</summary>
internal sealed class ChangesSubscriber : ReceiveActor
{
    public ChangesSubscriber(ChannelWriter<IReplicatedData> writer) =>
        Receive<Changed>(c => { if (c.Data is IReplicatedData data) writer.TryWrite(data); });
}
