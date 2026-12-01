// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Globalization;
using System.Runtime.CompilerServices;
using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Cluster.Tools.PublishSubscribe;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// #128 — the shard coordinator's decisions as events: wrap the allocation
/// strategy a host starts sharding with, and every allocation and every
/// rebalance the coordinator decides is published for <c>Sharding/Events</c>
/// on every node. The host's strategy decides as before; the wrapper only
/// writes down what it decided.
/// </summary>
/// <example>
/// <code>
/// var strategy = BowireShardAllocation.Observe(system, "orders",
///     ClusterSharding.Get(system).DefaultShardAllocationStrategy(settings));
/// await ClusterSharding.Get(system).StartAsync("orders", props, settings, extractor, strategy, handOffMessage);
/// </code>
/// </example>
public static class BowireShardAllocation
{
    /// <summary>The PubSub topic the coordinator's events go out on.</summary>
    public const string Topic = "bowire-sharding";

    private static readonly ConditionalWeakTable<ActorSystem, ConcurrentDictionary<string, bool>> s_observed = new();

    /// <summary>
    /// <paramref name="inner"/>, with its decisions for <paramref name="typeName"/>
    /// published as <see cref="BowireShardingEvent"/>s on the PubSub topic
    /// <see cref="Topic"/>.
    /// </summary>
    public static IShardAllocationStrategy Observe(ActorSystem system, string typeName, IShardAllocationStrategy inner)
    {
        ArgumentNullException.ThrowIfNull(system);
        ArgumentException.ThrowIfNullOrEmpty(typeName);
        ArgumentNullException.ThrowIfNull(inner);
        s_observed.GetOrCreateValue(system)[typeName] = true;
        // The wrapper carries exactly the start interface the host's strategy
        // has: the coordinator calls one or the other, and a wrapper that
        // offered both would leave a strategy that needs the actor system
        // unstarted.
        return inner switch
        {
            IActorSystemDependentAllocationStrategy => new ObservingSystemDependentStrategy(system, typeName, inner),
            IStartableAllocationStrategy => new ObservingStartableStrategy(system, typeName, inner),
            _ => new ObservingAllocationStrategy(system, typeName, inner),
        };
    }

    /// <summary>The entity types this node started sharding for with an observed strategy.</summary>
    internal static IReadOnlyCollection<string> ObservedTypes(ActorSystem system) =>
        s_observed.TryGetValue(system, out var types) ? [.. types.Keys] : [];
}

/// <summary>One decision of the shard coordinator, as it goes out on the PubSub topic.</summary>
/// <param name="TypeName">The entity type.</param>
/// <param name="Kind"><c>allocated</c>, <c>rebalance-started</c> or <c>handed-off</c>.</param>
/// <param name="ShardId">The shard.</param>
/// <param name="From">The node the shard moves away from, for a rebalance.</param>
/// <param name="To">The node the shard is allocated to.</param>
/// <param name="Coordinator">The node whose coordinator decided.</param>
/// <param name="At">When, ISO 8601 UTC.</param>
public sealed record BowireShardingEvent(string TypeName, string Kind, string ShardId, string? From, string? To, string Coordinator, string At);

/// <summary>Decides as <c>inner</c> does and publishes what was decided.</summary>
internal class ObservingAllocationStrategy(ActorSystem system, string typeName, IShardAllocationStrategy inner)
    : IShardAllocationStrategy
{
    protected IShardAllocationStrategy Inner => inner;

    // A shard on its way: the node it left, until the coordinator allocates
    // it again. Touched only from the coordinator's actor, one call at a time.
    private readonly Dictionary<string, string?> _handingOff = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string?> _movedFrom = new(StringComparer.Ordinal);

    public async Task<IActorRef> AllocateShard(IActorRef requester, string shardId, IImmutableDictionary<IActorRef, IImmutableList<string>> currentShardAllocations)
    {
        var region = await inner.AllocateShard(requester, shardId, currentShardAllocations).ConfigureAwait(false);
        string? from;
        if (_handingOff.Remove(shardId, out var leaving))
        {
            // The coordinator allocates a rebalanced shard again as soon as
            // its handoff is done, often before the next Rebalance call would
            // see it: the allocation is where the handoff ends.
            from = leaving;
            Emit("handed-off", shardId, from, null);
        }
        else
        {
            from = _movedFrom.Remove(shardId, out var moved) ? moved : null;
        }
        Emit("allocated", shardId, from, Node(region));
        return region;
    }

    public async Task<IImmutableSet<string>> Rebalance(IImmutableDictionary<IActorRef, IImmutableList<string>> currentShardAllocations, IImmutableSet<string> rebalanceInProgress)
    {
        // A handoff is over once the coordinator no longer counts it in
        // progress; the allocation that follows names where the shard went.
        foreach (var shard in _handingOff.Keys.Where(s => !rebalanceInProgress.Contains(s)).ToList())
        {
            _movedFrom[shard] = _handingOff[shard];
            _handingOff.Remove(shard);
            Emit("handed-off", shard, _movedFrom[shard], null);
        }

        var chosen = await inner.Rebalance(currentShardAllocations, rebalanceInProgress).ConfigureAwait(false);
        foreach (var shard in chosen.Where(s => !_handingOff.ContainsKey(s)))
        {
            var from = currentShardAllocations.FirstOrDefault(kv => kv.Value.Contains(shard)).Key;
            _handingOff[shard] = from is null ? null : Node(from);
            Emit("rebalance-started", shard, _handingOff[shard], null);
        }
        return chosen;
    }

    private string Self => global::Akka.Cluster.Cluster.Get(system).SelfAddress.ToString();

    // A region's node: its address, or this node for a local region.
    private string Node(IActorRef region) => region.Path.Address.HasLocalScope ? Self : region.Path.Address.ToString();

    private void Emit(string kind, string shardId, string? from, string? to) =>
        DistributedPubSub.Get(system).Mediator.Tell(new Publish(BowireShardAllocation.Topic, new BowireShardingEvent(
            typeName, kind, shardId, from, to, Self, DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture))));
}

/// <summary>For a strategy that needs the actor system when the coordinator starts it.</summary>
internal sealed class ObservingSystemDependentStrategy(ActorSystem system, string typeName, IShardAllocationStrategy inner)
    : ObservingAllocationStrategy(system, typeName, inner), IActorSystemDependentAllocationStrategy
{
    public void Start(ActorSystem actorSystem) => ((IActorSystemDependentAllocationStrategy)Inner).Start(actorSystem);
}

/// <summary>For a strategy the coordinator starts before using it.</summary>
internal sealed class ObservingStartableStrategy(ActorSystem system, string typeName, IShardAllocationStrategy inner)
    : ObservingAllocationStrategy(system, typeName, inner), IStartableAllocationStrategy
{
    public void Start() => ((IStartableAllocationStrategy)Inner).Start();
}
