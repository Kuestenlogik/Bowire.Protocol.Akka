// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Kuestenlogik.Bowire.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Kuestenlogik.Bowire.Protocol.Akka.Persistence;

/// <summary>
/// #106 — the persistence inspector as a service of the <c>akka</c> protocol.
/// Added to the host with <see cref="BowireAkkaPersistenceServiceCollectionExtensions.AddBowireAkkaPersistence"/>.
/// </summary>
public sealed class BowireAkkaPersistenceServices : IBowireAkkaServices
{
    /// <inheritdoc />
    public IEnumerable<BowireServiceInfo> Services(ActorSystem system, string package)
    {
        ArgumentNullException.ThrowIfNull(system);
        // Listed without a read journal too: the journal methods then say
        // what to set, and the snapshot and recovery methods work anyway.
        yield return PersistenceMethods.Service(package);
    }

    /// <inheritdoc />
    public bool Offers(string service) => PersistenceMethods.IsPersistence(service);

    /// <inheritdoc />
    public Task<InvokeResult> InvokeAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(system);
        return PersistenceMethods.InvokeAsync((ExtendedActorSystem)system, method, jsonMessages, ct);
    }

    /// <inheritdoc />
    public IAsyncEnumerable<string> StreamAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(system);
        return PersistenceMethods.StreamAsync((ExtendedActorSystem)system, method, jsonMessages, ct);
    }
}

/// <summary>Adding the persistence inspector to a host.</summary>
public static class BowireAkkaPersistenceServiceCollectionExtensions
{
    /// <summary>
    /// Add the <c>Persistence</c> service to the akka protocol. Its journal
    /// methods read through the read journal named in
    /// <c>bowire.akka.persistence.read-journal</c>; the snapshot comes from
    /// the snapshot store, and recovery from the tap mailbox of persistent actors.
    /// </summary>
    public static IServiceCollection AddBowireAkkaPersistence(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IBowireAkkaServices, BowireAkkaPersistenceServices>());
        return services;
    }
}
