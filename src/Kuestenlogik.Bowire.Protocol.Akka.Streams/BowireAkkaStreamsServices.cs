// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Kuestenlogik.Bowire.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>
/// #107 — the Akka.Streams views as a service of the <c>akka</c> protocol.
/// Added to the host with <see cref="BowireAkkaStreamsServiceCollectionExtensions.AddBowireAkkaStreams"/>.
/// </summary>
public sealed class BowireAkkaStreamsServices : IBowireAkkaServices
{
    /// <inheritdoc />
    public IEnumerable<BowireServiceInfo> Services(ActorSystem system, string package)
    {
        ArgumentNullException.ThrowIfNull(system);
        yield return StreamsMethods.Service(package);
    }

    /// <inheritdoc />
    public bool Offers(string service) => StreamsMethods.IsStreams(service);

    /// <inheritdoc />
    public Task<InvokeResult> InvokeAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(system);
        return StreamsMethods.InvokeAsync((ExtendedActorSystem)system, method, jsonMessages, ct);
    }

    /// <inheritdoc />
    public IAsyncEnumerable<string> StreamAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(system);
        return StreamsMethods.StreamAsync((ExtendedActorSystem)system, method, jsonMessages, ct);
    }
}

/// <summary>Adding the Akka.Streams views to a host.</summary>
public static class BowireAkkaStreamsServiceCollectionExtensions
{
    /// <summary>Add the <c>Streams</c> service to the akka protocol.</summary>
    public static IServiceCollection AddBowireAkkaStreams(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IBowireAkkaServices, BowireAkkaStreamsServices>());
        return services;
    }
}
