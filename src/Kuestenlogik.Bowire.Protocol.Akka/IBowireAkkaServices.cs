// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Kuestenlogik.Bowire.Models;
using Kuestenlogik.Bowire.Semantics;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// Services another package adds to the <c>akka</c> protocol (#111): the
/// cluster views of <c>Kuestenlogik.Bowire.Protocol.Akka.Cluster</c>, which
/// need Akka.Cluster where this package needs Akka alone. Registered in the
/// host's service collection; the plugin reads every registration when it
/// starts and lists, invokes and streams their services beside its own.
/// </summary>
public interface IBowireAkkaServices
{
    /// <summary>The services this adds for <paramref name="system"/>, under <paramref name="package"/>.</summary>
    IEnumerable<BowireServiceInfo> Services(ActorSystem system, string package);

    /// <summary>Whether <paramref name="service"/> is one of this contribution's.</summary>
    bool Offers(string service);

    /// <summary>A unary call of one of its methods.</summary>
    Task<InvokeResult> InvokeAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct);

    /// <summary>A server-streaming call of one of its methods; nothing for a method that does not stream.</summary>
    IAsyncEnumerable<string> StreamAsync(ActorSystem system, string service, string method, IReadOnlyList<string> jsonMessages, CancellationToken ct);

    /// <summary>
    /// What the fields of one of its methods' answers mean, said to Bowire as
    /// the plugin's schema hints: a view that mounts on an answer, say. None
    /// by default.
    /// </summary>
    IEnumerable<Annotation> SchemaHints(string service, string method) => [];
}
