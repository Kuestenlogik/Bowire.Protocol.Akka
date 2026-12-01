// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Kuestenlogik.Bowire.Models;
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
    }

    /// <inheritdoc />
    public bool Offers(string service) => ClusterMethods.IsCluster(service) || ShardingMethods.IsSharding(service);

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
        else if (string.Equals(method, ClusterMethods.MembersMethodName, StringComparison.Ordinal))
            return Task.FromResult(ClusterMethods.Members(system, jsonMessages));
        return Task.FromResult(new InvokeResult(
            Response: null, DurationMs: 0, Status: "NotFound",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = $"{service}/{method} is not a unary method." }));
    }

    /// <inheritdoc />
    public IAsyncEnumerable<string> StreamAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(system);
        return ClusterMethods.IsCluster(service) && string.Equals(method, ClusterMethods.EventsMethodName, StringComparison.Ordinal)
            ? ClusterMethods.EventsAsync(system, jsonMessages, ct)
            : AsyncEnumerable.Empty<string>();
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
