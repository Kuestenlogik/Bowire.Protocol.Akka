// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Akka.Actor.Setup;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Testing;

/// <summary>
/// Akka's xunit TestKit with the systems a test starts next to <c>Sys</c> (#159).
/// </summary>
/// <remarks>
/// The TestKit creates <c>Sys</c> from the class's configuration and ends it in
/// <c>DisposeAsync</c> without holding a thread. A test that needs another
/// configuration or a second system takes it from <see cref="Another(string, Config?)"/>;
/// it ends with <c>Sys</c>, the same way. <c>ActorSystem.Dispose</c> would block
/// on the shutdown, which runs on the thread pool (#147).
/// </remarks>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Maintainability", "CA1515",
    Justification = "xunit test classes are public and derive from it; a public type cannot derive from an internal one. https://learn.microsoft.com/dotnet/fundamentals/code-analysis/quality-rules/ca1515")]
public abstract class AkkaTestKit : global::Akka.TestKit.Xunit.TestKit
{
    private readonly List<ActorSystem> _others = [];

    /// <summary>The class's system, named <paramref name="name"/>, from <paramref name="config"/>.</summary>
    protected AkkaTestKit(string name, Config? config = null) : base(config ?? Config.Empty, name) { }

    /// <summary>The class's system, named <paramref name="name"/>, from <paramref name="setup"/>.</summary>
    protected AkkaTestKit(string name, ActorSystemSetup setup) : base(setup, name) { }

    /// <summary>A system next to <c>Sys</c>, ended with it.</summary>
    protected ActorSystem Another(string name, Config? config = null) =>
        Keep(config is null ? ActorSystem.Create(name) : ActorSystem.Create(name, config));

    /// <summary>A system next to <c>Sys</c> from <paramref name="setup"/>, ended with it.</summary>
    protected ActorSystem Another(string name, ActorSystemSetup setup) => Keep(ActorSystem.Create(name, setup));

    private ActorSystem Keep(ActorSystem system)
    {
        lock (_others) _others.Add(system);
        return system;
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            ActorSystem[] others;
            lock (_others) others = [.. _others];
            foreach (var other in others) await other.Terminate();
        }
        finally
        {
            await base.DisposeAsync();
            GC.SuppressFinalize(this);
        }
    }
}
