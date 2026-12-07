// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka.Testing;

/// <summary>
/// Ends a test's actor system without holding a thread while it shuts down (#147).
/// </summary>
/// <remarks>
/// <c>ActorSystem.Dispose</c> blocks on <c>Terminate().Wait()</c>. The shutdown
/// it waits for runs on the thread pool, so a parallel suite with many systems
/// disposing at once can starve the pool for minutes. <c>await using</c> with
/// this handle waits for the same termination without taking a thread.
/// </remarks>
internal static class ActorSystemTermination
{
    /// <summary>A handle whose asynchronous disposal terminates <paramref name="system"/>.</summary>
    public static Termination TerminatesOnDispose(this ActorSystem system) => new(system);

    internal readonly struct Termination(ActorSystem system) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await system.Terminate().ConfigureAwait(false);
            // Terminated already: Dispose has nothing left to wait for.
            system.Dispose();
        }
    }
}
