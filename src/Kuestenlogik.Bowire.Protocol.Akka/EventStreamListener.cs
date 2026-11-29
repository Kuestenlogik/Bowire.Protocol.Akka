// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// A system actor that hands what the event stream sends it to a callback,
/// one message at a time, and the subscriptions it holds. Shared by the
/// lifecycle (#101) and log (#102) views, each with its own.
/// </summary>
/// <remarks>
/// Created on first need, never in the extension's constructor: in the
/// global-default mode that runs before the system can host an actor (#33).
/// The callback must not throw and must not log through the actor system,
/// which would feed the log view its own failures.
/// </remarks>
internal sealed class EventStreamListener
{
    private readonly ExtendedActorSystem _system;
    private readonly IActorRef _actor;

    private EventStreamListener(ExtendedActorSystem system, IActorRef actor)
    {
        _system = system;
        _actor = actor;
    }

    /// <summary>Spawn the listener under <c>/system/<paramref name="name"/></c>.</summary>
    internal static EventStreamListener Spawn(ExtendedActorSystem system, string name, Action<object> handler) =>
        new(system, system.SystemActorOf(Props.Create(() => new Listener(handler)), name));

    /// <summary>Events of <paramref name="type"/> reach the callback once this returns.</summary>
    internal void Subscribe(Type type) => _system.EventStream.Subscribe(_actor, type);

    internal void Unsubscribe(Type type) => _system.EventStream.Unsubscribe(_actor, type);

    /// <summary>A message of the caller's own, handled in turn with the events.</summary>
    internal void Tell(object message) => _actor.Tell(message);

#pragma warning disable CA1812 // Instantiated by Akka via Props.Create
    private sealed class Listener(Action<object> handler) : UntypedActor
    {
        protected override void OnReceive(object message)
        {
            try
            {
                handler(message);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Diagnostics must never take the actor system down, and a
                // failure logged from here would come back as a log event.
            }
        }
    }
#pragma warning restore CA1812
}
