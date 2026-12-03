// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Kuestenlogik.Bowire.Models;
using Kuestenlogik.Bowire.Semantics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// #111 — the cluster views as services of the <c>akka</c> protocol. Added to
/// the host with <see cref="BowireAkkaClusterServiceCollectionExtensions.AddBowireAkkaCluster"/>.
/// </summary>
public sealed class BowireAkkaClusterServices : IBowireAkkaServices
{
    /// <inheritdoc />
    public IEnumerable<BowireServiceInfo> Services(ActorSystem system, string package)
    {
        ArgumentNullException.ThrowIfNull(system);
        // Listed on a system without a cluster too: the methods then say why
        // they have nothing to show, which is the answer to "is this a
        // cluster at all?".
        yield return ClusterMethods.Service(package);
        yield return ShardingMethods.Service(package);
        yield return PubSubMethods.Service(package);
        yield return DistributedDataMethods.Service(package);
        yield return SingletonMethods.Service(package);
        yield return SplitBrainMethods.Service(package);
    }

    /// <inheritdoc />
    public bool Offers(string service) => ClusterMethods.IsCluster(service) || ShardingMethods.IsSharding(service) || PubSubMethods.IsPubSub(service)
        || DistributedDataMethods.IsDistributedData(service)
        || SingletonMethods.IsSingletons(service) || SplitBrainMethods.IsSplitBrain(service);

    /// <inheritdoc />
    /// <remarks>A <c>Cluster/Members</c> answer's members, so the members view (#127) mounts on them.</remarks>
    public IEnumerable<Annotation> SchemaHints(string service, string method)
    {
        if (!ClusterMethods.IsCluster(service) || !string.Equals(method, ClusterMethods.MembersMethodName, StringComparison.Ordinal)) yield break;
        yield return new Annotation(
            new AnnotationKey(service, method, AnnotationKey.Wildcard, "$.members"),
            new SemanticTag(ClusterMembersExtension.Kind),
            AnnotationSource.Plugin);
    }

    /// <inheritdoc />
    public Task<InvokeResult> InvokeAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(system);
        if (ShardingMethods.IsSharding(service))
        {
            if (string.Equals(method, ShardingMethods.RegionsMethodName, StringComparison.Ordinal))
                return ShardingMethods.RegionsAsync(system, jsonMessages, ct);
            if (string.Equals(method, ShardingMethods.TellMethodName, StringComparison.Ordinal))
                return Task.FromResult(ShardingMethods.Tell(system, jsonMessages));
        }
        else if (SingletonMethods.IsSingletons(service))
        {
            if (string.Equals(method, SingletonMethods.WhereMethodName, StringComparison.Ordinal))
                return SingletonMethods.WhereAsync(system, ct);
        }
        else if (SplitBrainMethods.IsSplitBrain(service))
        {
            if (string.Equals(method, SplitBrainMethods.StrategyMethodName, StringComparison.Ordinal))
                return Task.FromResult(SplitBrainMethods.Strategy(system));
        }
        else if (DistributedDataMethods.IsDistributedData(service))
        {
            if (string.Equals(method, DistributedDataMethods.KeysMethodName, StringComparison.Ordinal))
                return DistributedDataMethods.KeysAsync(system, ct);
            if (string.Equals(method, DistributedDataMethods.GetMethodName, StringComparison.Ordinal))
                return DistributedDataMethods.GetAsync(system, jsonMessages, ct);
        }
        else if (PubSubMethods.IsPubSub(service))
        {
            if (string.Equals(method, PubSubMethods.TopicsMethodName, StringComparison.Ordinal))
                return PubSubMethods.TopicsAsync(system, ct);
            if (string.Equals(method, PubSubMethods.PublishMethodName, StringComparison.Ordinal))
                return Task.FromResult(PubSubMethods.Publish(system, jsonMessages));
        }
        else if (string.Equals(method, ClusterMethods.MembersMethodName, StringComparison.Ordinal))
            return Task.FromResult(ClusterMethods.Members(system, jsonMessages));
        else if (ClusterMethods.IsCluster(service) && string.Equals(method, ClusterDown.MethodName, StringComparison.Ordinal))
            return Task.FromResult(ClusterDown.Down(system, jsonMessages));
        return Task.FromResult(new InvokeResult(
            Response: null, DurationMs: 0, Status: "NotFound",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = $"{service}/{method} is not a unary method." }));
    }

    /// <inheritdoc />
    public IAsyncEnumerable<string> StreamAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(system);
        if (ClusterMethods.IsCluster(service) && string.Equals(method, ClusterMethods.EventsMethodName, StringComparison.Ordinal))
            return ClusterMethods.EventsAsync(system, jsonMessages, ct);
        if (SingletonMethods.IsSingletons(service) && string.Equals(method, SingletonMethods.EventsMethodName, StringComparison.Ordinal))
            return SingletonMethods.EventsAsync(system, ct);
        if (SplitBrainMethods.IsSplitBrain(service) && string.Equals(method, SplitBrainMethods.EventsMethodName, StringComparison.Ordinal))
            return SplitBrainMethods.EventsAsync(system, ct);
        if (DistributedDataMethods.IsDistributedData(service) && string.Equals(method, DistributedDataMethods.ChangesMethodName, StringComparison.Ordinal))
            return DistributedDataMethods.ChangesAsync(system, jsonMessages, ct);
        if (ShardingMethods.IsSharding(service) && string.Equals(method, ShardingEvents.MethodName, StringComparison.Ordinal))
            return ShardingEvents.StreamAsync(system, jsonMessages, ct);
        if (PubSubMethods.IsPubSub(service) && string.Equals(method, PubSubMethods.SubscribeMethodName, StringComparison.Ordinal))
            return PubSubMethods.SubscribeAsync(system, jsonMessages, ct);
        return AsyncEnumerable.Empty<string>();
    }
}

/// <summary>Adding the cluster views to a host.</summary>
public static class BowireAkkaClusterServiceCollectionExtensions
{
    /// <summary>
    /// Add the <c>Cluster</c> service (members, events) to the akka protocol.
    /// The host's actor system has to run Akka.Cluster for them to show
    /// anything; on one that does not, they say so.
    /// </summary>
    public static IServiceCollection AddBowireAkkaCluster(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IBowireAkkaServices, BowireAkkaClusterServices>());
        return services;
    }
}
