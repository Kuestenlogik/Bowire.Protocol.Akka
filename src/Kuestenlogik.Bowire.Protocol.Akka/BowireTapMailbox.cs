// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Diagnostics;
using Akka.Actor;
using Akka.Configuration;
using Akka.Dispatch;
using Akka.Dispatch.MessageQueues;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// Custom Akka.NET <see cref="MailboxType"/> that wraps the standard
/// unbounded message queue and reports every enqueue to
/// <see cref="BowireAkkaExtension"/>. Opt-in by either:
/// <list type="bullet">
///   <item>
///     Globally — set <c>akka.actor.default-mailbox.mailbox-type</c> to
///     this type's assembly-qualified name; every actor created after
///     that uses the tap.
///   </item>
///   <item>
///     Per-actor — define a custom mailbox section in HOCON
///     (<c>akka.actor.bowire-tap = { mailbox-type = "..." }</c>) and
///     attach it via <c>props.WithMailbox("akka.actor.bowire-tap")</c>.
///   </item>
/// </list>
/// Its queue is deque-based, so it serves actors with a stash too, persistent
/// actors among them (#138). In the global mode Akka gives an actor that
/// needs a deque a mailbox of its own unless
/// <c>akka.actor.mailbox.requirements</c> maps
/// <c>"Akka.Dispatch.IUnboundedDequeBasedMessageQueueSemantics"</c> to a
/// section with this mailbox type.
/// </summary>
public sealed class BowireTapMailbox : MailboxType, IProducesMessageQueue<UnboundedDequeMessageQueue>
{
    /// <summary>Standard MailboxType ctor — Akka resolves it via reflection.</summary>
    public BowireTapMailbox(Settings settings, Config config) : base(settings, config) { }

    /// <inheritdoc />
    public override IMessageQueue Create(IActorRef? owner, ActorSystem? system) =>
        new BowireTapMessageQueue(owner, system);
}

/// <summary>
/// An unbounded message queue that taps every enqueue into the system's
/// <see cref="BowireAkkaExtension"/>, and, while somebody wants it, how long
/// each message waited and how long its actor took (#103).
/// </summary>
/// <remarks>
/// <para>
/// It holds its own <see cref="ConcurrentQueue{T}"/> rather than wrapping
/// <see cref="UnboundedMessageQueue"/>, because that one keeps its queue
/// private and the mailbox view (#28) has to look at the head without taking
/// anything off it. Akka's <see cref="UnboundedMessageQueue"/> is exactly this
/// queue and these five members, so delivery behaves the same.
/// </para>
/// <para>
/// What an actor unstashes goes back in front of the queue, on a stack only
/// the actor's own thread touches, as in Akka's deque queue (#138). It was
/// tapped when it first arrived and is not tapped again.
/// </para>
/// <para>
/// The handling of a message ends where the mailbox next turns to its queue
/// on the same thread: Akka's run loop dequeues, invokes the actor, and then
/// either dequeues again or, at the dispatcher's throughput limit, asks
/// <see cref="HasMessages"/> before it gives the thread back. Either call
/// closes the message in flight. A call from another thread is not the run
/// loop and closes nothing.
/// </para>
/// </remarks>
internal sealed class BowireTapMessageQueue : IMessageQueue, IUnboundedDequeBasedMessageQueueSemantics
{
    // While somebody wants timings, a message is queued inside this, with the
    // time it was enqueued. Otherwise the queue holds the envelope as Akka's
    // own does: a wider slot for every message would cost even when nobody
    // looks, and the benchmark showed it (#103).
    private sealed record Timed(object? Message, long EnqueuedAt);

    // The message being handled: dequeued, its actor not yet done with it.
    private sealed record InFlight(Envelope Envelope, long WaitTicks, long DequeuedAt, int Thread);

    private readonly ConcurrentQueue<Envelope> _queue = new();
    // Unstashed messages, the next first. Only the actor's thread pushes and
    // takes; the lock is for the mailbox view, which copies it from another
    // thread. Taken on unstash and when looking, never for a message that
    // was not stashed: those find the count at zero.
    private readonly Stack<Envelope> _prepended = new();
    private readonly BowireAkkaExtension? _extension;
    private readonly string _ownerPath;
    private InFlight? _inFlight;

    public BowireTapMessageQueue(IActorRef? owner, ActorSystem? system)
    {
        _ownerPath = owner?.Path?.ToString() ?? "<unattached>";
        // ActorSystem can be null when Akka calls Create for capability
        // probing during dispatcher resolution. The mailbox still has to
        // produce a queue — fall through with no extension; we'll skip
        // the tap on subsequent enqueues for that probe.
        if (system is ExtendedActorSystem ext)
        {
            _extension = BowireAkkaExtensionProvider.Instance.Apply(ext);
            // A queue with an owner is a real mailbox; one without is Akka
            // probing the mailbox type and never holds a message.
            if (owner is not null) _extension.RegisterMailbox(_ownerPath, this);
        }
    }

    /// <summary>Absolute path of the actor this mailbox belongs to.</summary>
    internal string OwnerPath => _ownerPath;

    /// <inheritdoc />
    public bool HasMessages
    {
        get
        {
            if (_inFlight is not null) Finish();
            return _prepended.Count > 0 || !_queue.IsEmpty;
        }
    }

    /// <inheritdoc />
    public int Count => _prepended.Count + _queue.Count;

    /// <summary>
    /// The first <paramref name="count"/> queued envelopes, oldest first,
    /// without taking them off. Enumerating a <see cref="ConcurrentQueue{T}"/>
    /// reads a moment-in-time snapshot: the actor goes on dequeuing, and
    /// nothing it receives is reordered or missed.
    /// </summary>
    internal List<Envelope> Peek(int count)
    {
        var head = new List<Envelope>(Math.Min(count, 64));
        if (count <= 0) return head;
        Envelope[] unstashed;
        lock (_prepended) unstashed = _prepended.ToArray();
        foreach (var first in unstashed)
        {
            head.Add(first);
            if (head.Count >= count) return head;
        }
        foreach (var queued in _queue)
        {
            head.Add(Unwrap(queued));
            if (head.Count >= count) break;
        }
        return head;
    }

    /// <inheritdoc />
    public void Enqueue(IActorRef receiver, Envelope envelope)
    {
        // Hot path: short-circuit when nobody's listening so the tap
        // costs one volatile read per message in steady state.
        if (_extension is { HasSubscribers: true })
        {
            try
            {
                _extension.PublishEnqueue(_ownerPath, envelope);
            }
            catch
            {
                // The tap must never break message delivery. Swallow
                // anything that goes wrong while marshalling and let
                // the inner queue do its job.
            }
        }
        _queue.Enqueue(_extension is { WantsTimings: true }
            ? new Envelope(new Timed(envelope.Message, Stopwatch.GetTimestamp()), envelope.Sender)
            : envelope);
    }

    /// <inheritdoc />
    public void EnqueueFirst(Envelope envelope)
    {
        lock (_prepended) _prepended.Push(envelope);
    }

    private static Envelope Unwrap(Envelope queued) =>
        queued.Message is Timed timed ? new Envelope(timed.Message, queued.Sender) : queued;

    /// <inheritdoc />
    public bool TryDequeue(out Envelope envelope)
    {
        if (_inFlight is not null) Finish();
        if (_prepended.Count > 0)
        {
            lock (_prepended) envelope = _prepended.Pop();
            return true;
        }
        if (!_queue.TryDequeue(out envelope)) return false;
        if (envelope.Message is not Timed timed) return true;

        envelope = new Envelope(timed.Message, envelope.Sender);
        // Timed when it was enqueued; still wanted now, or the timing is dropped.
        if (_extension is { WantsTimings: true })
        {
            var now = Stopwatch.GetTimestamp();
            _inFlight = new InFlight(envelope, now - timed.EnqueuedAt, now, Environment.CurrentManagedThreadId);
        }
        return true;
    }

    /// <summary>Close the message in flight, when this is the thread handling it.</summary>
    private void Finish()
    {
        var done = _inFlight;
        if (done is null || done.Thread != Environment.CurrentManagedThreadId) return;
        _inFlight = null;
        try
        {
            _extension?.PublishTiming(_ownerPath, done.Envelope,
                Stopwatch.GetElapsedTime(0, done.WaitTicks).TotalMilliseconds,
                Stopwatch.GetElapsedTime(done.DequeuedAt).TotalMilliseconds);
        }
        catch
        {
            // As on enqueue: the tap never breaks delivery.
        }
    }

    /// <inheritdoc />
    public void CleanUp(IActorRef owner, IMessageQueue deadletters)
    {
        // The actor is gone: its mailbox leaves the view, and whatever was
        // still queued goes to dead letters, as with Akka's own queue.
        _inFlight = null;
        _extension?.UnregisterMailbox(_ownerPath, this);
        Envelope[] unstashed;
        lock (_prepended)
        {
            unstashed = _prepended.ToArray();
            _prepended.Clear();
        }
        foreach (var first in unstashed)
        {
            deadletters.Enqueue(owner, first);
        }
        while (_queue.TryDequeue(out var queued))
        {
            deadletters.Enqueue(owner, Unwrap(queued));
        }
    }
}