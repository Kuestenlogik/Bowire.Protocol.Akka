// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using Akka.Actor;
using Akka.Configuration;
using Akka.Dispatch;
using Akka.Event;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// #108 — Akka's own scheduler, with the messages scheduled through it kept
/// in view: recipient, type, when it is due, how often it repeats. Akka's
/// scheduler keeps its registrations to itself, so a host that wants them
/// seen opts in, as with the tap mailbox:
/// <code>akka.scheduler.implementation = "Kuestenlogik.Bowire.Protocol.Akka.BowireScheduler, Kuestenlogik.Bowire.Protocol.Akka"</code>
/// </summary>
/// <remarks>
/// <para>
/// Every call goes to Akka's <see cref="HashedWheelTimerScheduler"/>, built
/// from the same configuration; timing, cancellation and shutdown are its.
/// What this adds is a record per scheduled tell, taken when it is scheduled
/// and updated when it fires: a one-off leaves when it fired or was
/// cancelled, a repeating one when it was cancelled. Scheduled actions carry
/// no message and are not recorded.
/// </para>
/// <para>
/// The records are bounded by <c>bowire.akka.scheduler.max-entries</c>
/// (default 10000); once full, a further tell is scheduled as always and
/// counted as not recorded.
/// </para>
/// </remarks>
public sealed class BowireScheduler : SchedulerBase, IDateTimeOffsetNowTimeProvider, IDisposable
{
    /// <summary>How many scheduled tells are kept when the configuration names no other number.</summary>
    public const int DefaultMaxEntries = 10_000;

    private readonly HashedWheelTimerScheduler _inner;
    private readonly ConcurrentDictionary<long, ScheduledEntry> _entries = new();
    private readonly int _maxEntries;
    private long _sequence;
    private long _notRecorded;

    /// <summary>Called by Akka with the system's configuration, as for its own scheduler.</summary>
    public BowireScheduler(Config scheduler, ILoggingAdapter log) : base(scheduler, log)
    {
        _inner = new HashedWheelTimerScheduler(scheduler, log);
        var max = DefaultMaxEntries;
        try
        {
            if (scheduler.HasPath("bowire.akka.scheduler.max-entries"))
                max = scheduler.GetInt("bowire.akka.scheduler.max-entries", DefaultMaxEntries);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            log.Warning("Bowire: bowire.akka.scheduler.max-entries could not be read ({0}); keeping {1}.", ex.Message, DefaultMaxEntries);
        }
        _maxEntries = Math.Max(0, max);
    }

    /// <inheritdoc />
    protected override DateTimeOffset TimeNow => ((ITimeProvider)_inner).Now;

    /// <inheritdoc />
    public override TimeSpan MonotonicClock => _inner.MonotonicClock;

    /// <inheritdoc />
    public override TimeSpan HighResMonotonicClock => _inner.HighResMonotonicClock;

    /// <summary>Scheduled tells not recorded because the records were full.</summary>
    internal long NotRecorded => Interlocked.Read(ref _notRecorded);

    /// <summary>The bound on the records.</summary>
    internal int MaxEntries => _maxEntries;

    /// <inheritdoc />
    protected override void InternalScheduleTellOnce(TimeSpan delay, ICanTell receiver, object message, IActorRef sender, ICancelable cancelable)
    {
        ITellScheduler inner = _inner;
        var target = Observe(delay, null, receiver, message, cancelable);
        if (cancelable is null) inner.ScheduleTellOnce(delay, target, message, sender);
        else inner.ScheduleTellOnce(delay, target, message, sender, cancelable);
    }

    /// <inheritdoc />
    protected override void InternalScheduleTellRepeatedly(TimeSpan initialDelay, TimeSpan interval, ICanTell receiver, object message, IActorRef sender, ICancelable cancelable)
    {
        ITellScheduler inner = _inner;
        var target = Observe(initialDelay, interval, receiver, message, cancelable);
        if (cancelable is null) inner.ScheduleTellRepeatedly(initialDelay, interval, target, message, sender);
        else inner.ScheduleTellRepeatedly(initialDelay, interval, target, message, sender, cancelable);
    }

    /// <inheritdoc />
    protected override void InternalScheduleOnce(TimeSpan delay, Action action, ICancelable cancelable)
    {
        IActionScheduler inner = _inner;
        if (cancelable is null) inner.ScheduleOnce(delay, action);
        else inner.ScheduleOnce(delay, action, cancelable);
    }

    /// <inheritdoc />
    protected override void InternalScheduleOnce(TimeSpan delay, IRunnable action, ICancelable cancelable)
    {
        var inner = _inner;
        if (cancelable is null) inner.ScheduleOnce(delay, action);
        else inner.ScheduleOnce(delay, action, cancelable);
    }

    /// <inheritdoc />
    protected override void InternalScheduleRepeatedly(TimeSpan initialDelay, TimeSpan interval, Action action, ICancelable cancelable)
    {
        IActionScheduler inner = _inner;
        if (cancelable is null) inner.ScheduleRepeatedly(initialDelay, interval, action);
        else inner.ScheduleRepeatedly(initialDelay, interval, action, cancelable);
    }

    /// <inheritdoc />
    protected override void InternalScheduleRepeatedly(TimeSpan initialDelay, TimeSpan interval, IRunnable action, ICancelable cancelable)
    {
        var inner = _inner;
        if (cancelable is null) inner.ScheduleRepeatedly(initialDelay, interval, action);
        else inner.ScheduleRepeatedly(initialDelay, interval, action, cancelable);
    }

    /// <summary>Stops Akka's scheduler underneath.</summary>
    public void Dispose() => _inner.Dispose();

    // The record of one scheduled tell, and the receiver the inner scheduler
    // tells instead: it notes the firing and passes the message on unchanged.
    private ICanTell Observe(TimeSpan delay, TimeSpan? interval, ICanTell receiver, object message, ICancelable? cancelable)
    {
        if (_entries.Count >= _maxEntries)
        {
            Sweep();
            if (_entries.Count >= _maxEntries)
            {
                Interlocked.Increment(ref _notRecorded);
                return receiver;
            }
        }
        var now = DateTime.UtcNow;
        var entry = new ScheduledEntry(Interlocked.Increment(ref _sequence), receiver, message, now, now + delay, interval, cancelable);
        _entries[entry.Id] = entry;
        return new Observed(this, entry, receiver);
    }

    /// <summary>Drop what will not fire any more: cancelled, and one-offs that fired.</summary>
    internal void Sweep()
    {
        foreach (var (id, entry) in _entries)
        {
            if (entry.Over) _entries.TryRemove(id, out _);
        }
    }

    /// <summary>The scheduled tells still to fire, in the order they were scheduled.</summary>
    internal IEnumerable<ScheduledEntry> Pending()
    {
        Sweep();
        return _entries.Values.Where(e => !e.Over).OrderBy(e => e.Id);
    }

    private sealed class Observed(BowireScheduler owner, ScheduledEntry entry, ICanTell receiver) : ICanTell
    {
        public void Tell(object message, IActorRef sender)
        {
            entry.Fired();
            if (entry.Interval is null) owner._entries.TryRemove(entry.Id, out _);
            receiver.Tell(message, sender);
        }
    }
}

/// <summary>One tell scheduled through <see cref="BowireScheduler"/>.</summary>
internal sealed class ScheduledEntry(long id, ICanTell receiver, object message, DateTime scheduledAt, DateTime due, TimeSpan? interval, ICancelable? cancelable)
{
    private long _fired;
    private long _dueTicks = due.Ticks;

    public long Id { get; } = id;
    public ICanTell Receiver { get; } = receiver;
    public object Message { get; } = message;
    public DateTime ScheduledAt { get; } = scheduledAt;
    public TimeSpan? Interval { get; } = interval;
    public long Times => Interlocked.Read(ref _fired);
    public DateTime Due => new(Interlocked.Read(ref _dueTicks), DateTimeKind.Utc);
    public bool Cancelled => cancelable?.IsCancellationRequested == true;

    /// <summary>Cancelled, or a one-off that fired.</summary>
    public bool Over => Cancelled || (Interval is null && Times > 0);

    public void Fired()
    {
        Interlocked.Increment(ref _fired);
        if (Interval is { } every) Interlocked.Exchange(ref _dueTicks, (DateTime.UtcNow + every).Ticks);
    }
}
