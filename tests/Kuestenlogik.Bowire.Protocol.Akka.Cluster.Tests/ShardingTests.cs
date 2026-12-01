// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Configuration;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>
/// #112 — sharding across two in-process nodes: which node holds which shard
/// with how many entities, and a message to one entity through its region,
/// allowed only by the host's Tell policy.
/// </summary>
public sealed class ShardingTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _nodes = [];
    private readonly string _run = Guid.NewGuid().ToString("N")[..8];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes) await node.Terminate();
    }

    private async Task<ActorSystem> Node(ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString("""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            """).WithFallback(ClusterSharding.DefaultConfig());
        var system = ActorSystem.Create("Shards", config);
        _nodes.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        await ClusterSharding.Get(system).StartAsync("orders", entityId => Props.Create(() => new OrderEntity(entityId)),
            ClusterShardingSettings.Create(system), new EnvelopeExtractor());
        return system;
    }

    private static JsonElement Body(Kuestenlogik.Bowire.InvokeResult r) => JsonDocument.Parse(r.Response!).RootElement;

    [Fact]
    public async Task Regions_Show_Every_Nodes_Shards_With_Their_Entities()
    {
        var a = await Node();
        await Node(seed: a);
        var region = ClusterSharding.Get(a).ShardRegion("orders");
        // Each entity answers its first message: the handshake that it exists.
        for (var i = 0; i < 6; i++)
            await region.Ask<string>(new ShardingEnvelope($"o-{i}", new Ping("hello")), TimeSpan.FromSeconds(20), Ct);

        var result = await ShardingMethods.RegionsAsync(a, ["""{ "entityIds": true }"""], Ct);

        Assert.Equal("OK", result.Status);
        var type = Assert.Single(Body(result).GetProperty("types").EnumerateArray());
        Assert.Equal("orders", type.GetProperty("typeName").GetString());
        Assert.False(type.GetProperty("rememberEntities").GetBoolean());
        var shards = type.GetProperty("nodes").EnumerateArray().SelectMany(n => n.GetProperty("shards").EnumerateArray()).ToList();
        Assert.Equal(6, shards.Sum(s => s.GetProperty("entities").GetInt32()));
        // This node's shards carry their entity ids; another node's only the count.
        var self = AkkaCluster.Get(a).SelfAddress.ToString();
        var local = type.GetProperty("nodes").EnumerateArray().FirstOrDefault(n => n.GetProperty("address").GetString() == self);
        if (local.ValueKind == JsonValueKind.Object)
            Assert.All(local.GetProperty("shards").EnumerateArray(), s => Assert.True(s.TryGetProperty("entityIds", out _)));
        Assert.Equal("6", result.Metadata["entities"]);
    }

    [Fact]
    public async Task Tell_Reaches_One_Entity_When_The_Policy_Allows_It()
    {
        var a = await Node();
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)a)
            .EnableTell(TellPolicy.For(["/system/sharding/orders/*"], OrderJson.Default.Ping));
        var entityId = "o-tell-" + _run;
        var received = OrderEntity.Expect(entityId);

        var result = ShardingMethods.Tell(a, [$$"""{ "typeName": "orders", "entityId": "{{entityId}}", "messageType": "{{typeof(Ping).FullName}}", "message": { "text": "ahoy" } }"""]);

        Assert.Equal("OK", result.Status);
        Assert.Equal("ahoy", await received.WaitAsync(TimeSpan.FromSeconds(20), Ct));
    }

    [Theory]
    [InlineData(null, "Tell is off")]
    [InlineData("/user/*", "does not allow /system/sharding/orders/*/")]
    public async Task Tell_Is_Refused_Without_A_Policy_That_Allows_The_Entity(string? path, string reason)
    {
        var a = await Node();
        if (path is not null)
            BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)a).EnableTell(TellPolicy.For([path], OrderJson.Default.Ping));

        var result = ShardingMethods.Tell(a, [$$"""{ "typeName": "orders", "entityId": "o-1", "messageType": "{{typeof(Ping).FullName}}", "message": {} }"""]);

        Assert.Equal("PermissionDenied", result.Status);
        Assert.Contains(reason, result.Metadata["error"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Type_This_Node_Does_Not_Shard_Is_Named()
    {
        var a = await Node();
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)a)
            .EnableTell(TellPolicy.For(["/system/sharding/*"], OrderJson.Default.Ping));

        var result = ShardingMethods.Tell(a, [$$"""{ "typeName": "invoices", "entityId": "i-1", "messageType": "{{typeof(Ping).FullName}}" }"""]);

        Assert.Equal("NotFound", result.Status);
    }
}

internal sealed record Ping(string Text);

/// <summary>
/// An extractor for the host's own messages; Akka.NET unwraps a
/// ShardingEnvelope before any extractor sees it.
/// </summary>
internal sealed class EnvelopeExtractor() : HashCodeMessageExtractor(10)
{
    public override string? EntityId(object message) => null;
}

[JsonSerializable(typeof(Ping))]
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
internal sealed partial class OrderJson : JsonSerializerContext;

/// <summary>An entity that answers its sender and reports what it was told.</summary>
internal sealed class OrderEntity : ReceiveActor
{
    private static readonly ConcurrentDictionary<string, TaskCompletionSource<string>> s_expected = new(StringComparer.Ordinal);

    public static Task<string> Expect(string entityId) =>
        s_expected.GetOrAdd(entityId, _ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously)).Task;

    public OrderEntity(string entityId)
    {
        Receive<Ping>(p =>
        {
            if (s_expected.TryGetValue(entityId, out var tcs)) tcs.TrySetResult(p.Text);
            if (!Sender.IsNobody()) Sender.Tell(entityId);
        });
    }
}
