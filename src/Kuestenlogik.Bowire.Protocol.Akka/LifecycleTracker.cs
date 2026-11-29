// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Text.RegularExpressions;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Event;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// Which lifecycle events one reader wants (#101): by actor path and by actor
/// type, with the tap's patterns (see <see cref="Patterns"/>).
/// </summary>
public sealed class LifecycleFilter
{
    private readonly Regex[] _paths;
    private readonly Regex[] _types;

    /// <summary>Only actors matching one of these; empty for any.</summary>
    public IReadOnlyList<string> Paths { get; }

    /// <summary>Only actors of a type matching one of these; empty for any.</summary>
    public IReadOnlyList<string> ActorTypes { get; }

    /// <summary>Build a filter; blank patterns are ignored.</summary>
    public LifecycleFilter(IEnumerable<string>? paths = null, IEnumerable<string>? actorTypes = null)
    {
        Paths = Patterns.Clean(paths);
        ActorTypes = Patterns.Clean(actorTypes);
        _paths = [.. Paths.Select(Patterns.Compile)];
        _types = [.. ActorTypes.Select(Patterns.Compile)];
    }

    /// <summary>True when the filter lets everything through.</summary>
    public bool IsEmpty => _paths.Length == 0 && _types.Length == 0;

    /// <summary>Whether an actor with this path and type passes.</summary>
    public bool Matches(string path, string actorType)
    {
        try
        {
            return Patterns.MatchesPath(_paths, path) && Patterns.MatchesType(_types, actorType);
        }
        catch (RegexMatchTimeoutException)
        {
            return false;
        }
    }
}

/// <summary>
/// Actors starting, stopping, restarting and resuming (#101), read from the
/// actor system's own telemetry and its supervisors' failure log.
/// </summary>
/// <remarks>
/// <para>
/// Akka.NET publishes <see cref="ActorStarted"/>, <see cref="ActorStopped"/>
/// and <see cref="ActorRestarted"/> on the event stream for every actor when
/// the host sets <c>akka.actor.telemetry.enabled = on</c>. That is the host's
/// choice; the plugin never changes the actor system's configuration, and
/// without it the lifecycle calls say so instead of showing an empty stream.
/// </para>
/// <para>
/// A restart is counted from the moment the plugin starts in a host: restarts
/// are rare, and a count that starts only when somebody looks would be empty
/// exactly when it is asked for. Starts, stops and the supervisors' failure
/// log, which come far more often, are subscribed only while somebody watches.
/// </para>
/// <para>
/// The directive comes from the supervisor's failure log, which Akka writes
/// before it acts on the failure: a warning for Resume, an error for Restart
/// or Stop. A restart says which one it was by itself; the error is kept for
/// the actor until its stop or restart arrives, so a stop the supervisor
/// ordered carries its directive and exception. A strategy with its logging
/// switched off leaves stops without one.
/// </para>
/// </remarks>
public sealed class LifecycleTracker
{
    /// <summary>How many actors' restarts are remembered; a further actor is not counted.</summary>
    internal const int MaxTrackedActors = 10_000;

    private static readonly Type[] s_watchedTypes = [typeof(ActorStarted), typeof(ActorStopped), typeof(Error), typeof(Warning)];

    private readonly ExtendedActorSystem _system;
    private readonly object _lock = new();
    private readonly List<Subscriber> _subscribers = [];
    private readonly ConcurrentDictionary<string, ActorRestarts> _restarts = new(StringComparer.Ordinal);
    // Written and read only by the listener actor: a supervisor's error for an
    // actor whose stop or restart has not arrived yet.
    private readonly Dictionary<string, ActorFailure> _pendingFailures = new(StringComparer.Ordinal);
    private IActorRef? _listener;

    private sealed record Subscriber(Channel<LifecycleEvent> Channel, LifecycleFilter? Filter);

    internal LifecycleTracker(ExtendedActorSystem system) => _system = system;

    /// <summary>Whether the actor system publishes the events this needs: <c>akka.actor.telemetry.enabled = on</c>.</summary>
    public bool IsAvailable => _system.Settings.EmitActorTelemetry;

    /// <summary>What to tell somebody who asks while <see cref="IsAvailable"/> is false.</summary>
    public const string UnavailableReason =
        "Lifecycle events need Akka's actor telemetry: set akka.actor.telemetry.enabled = on in the host's configuration.";

    /// <summary>
    /// Start counting restarts, once; true when the system publishes what is
    /// needed. Called when the plugin starts in a host and before every
    /// lifecycle call.
    /// </summary>
    public bool Start()
    {
        if (!IsAvailable) return false;
        lock (_lock)
        {
            if (_listener is not null) return true;
            try
            {
                var listener = _system.SystemActorOf(Props.Create(() => new Listener(this)), "bowire-lifecycle-listener");
                _system.EventStream.Subscribe(listener, typeof(ActorRestarted));
                _listener = listener;
                return true;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Retried on the next call; a failure is said, not swallowed.
                _system.Log.Warning("Bowire: lifecycle events are not available ({0}: {1}).", ex.GetType().Name, ex.Message);
                return false;
            }
        }
    }

    /// <summary>
    /// A fresh reader of the lifecycle events from now on, or null when the
    /// system does not publish them. The events are subscribed when the call
    /// returns. Pass the token to <see cref="Unsubscribe"/> when done.
    /// </summary>
    public ChannelReader<LifecycleEvent>? Subscribe(LifecycleFilter? filter, out object? token)
    {
        token = null;
        if (!Start()) return null;
        var channel = Channel.CreateBounded<LifecycleEvent>(new BoundedChannelOptions(capacity: 1024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
            SingleWriter = true,
        });
        var subscriber = new Subscriber(channel, filter is { IsEmpty: false } ? filter : null);
        lock (_lock)
        {
            _subscribers.Add(subscriber);
            if (_subscribers.Count == 1)
            {
                foreach (var type in s_watchedTypes) _system.EventStream.Subscribe(_listener!, type);
            }
        }
        token = subscriber;
        return channel.Reader;
    }

    /// <summary>Tear-down counterpart to <see cref="Subscribe"/>; the last reader gone, starts and stops are no longer subscribed.</summary>
    public void Unsubscribe(object? token)
    {
        if (token is not Subscriber subscriber) return;
        lock (_lock)
        {
            if (!_subscribers.Remove(subscriber)) return;
            if (_subscribers.Count == 0 && _listener is { } listener)
            {
                foreach (var type in s_watchedTypes) _system.EventStream.Unsubscribe(listener, type);
                // The listener forgets the failures it was holding, in its own turn.
                listener.Tell(ForgetPending.Instance);
            }
        }
        subscriber.Channel.Writer.TryComplete();
    }

    /// <summary>The actors restarted since counting started, most restarts first.</summary>
    /// <param name="filter">Only actors it lets through; null for all.</param>
    /// <param name="top">At most this many; 0 for all.</param>
    public IReadOnlyList<ActorRestarts> Restarts(LifecycleFilter? filter, int top)
    {
        var ordered = _restarts.Values
            .Where(r => filter is null || filter.Matches(r.Path, r.ActorType))
            .OrderByDescending(r => r.Restarts)
            .ThenByDescending(r => r.LastRestart)
            .ThenBy(r => r.Path, StringComparer.Ordinal);
        return [.. top > 0 ? ordered.Take(top) : ordered];
    }

    /// <summary>The restart count of one actor, 0 when it never restarted; for the actor tree (#100).</summary>
    public long RestartsOf(string path) => _restarts.TryGetValue(path, out var r) ? r.Restarts : 0;

    // Everything below runs on the listener actor, one event at a time.

    private void OnStarted(ActorStarted started) =>
        Emit(new LifecycleEvent(LifecycleKinds.Started, started.Subject.Path.ToString(), TypeName(started), DateTime.UtcNow));

    private void OnStopped(ActorStopped stopped)
    {
        var path = stopped.Subject.Path.ToString();
        var failure = _pendingFailures.Remove(path, out var f) ? f : null;
        Emit(new LifecycleEvent(LifecycleKinds.Stopped, path, TypeName(stopped), DateTime.UtcNow,
            Directive: failure is null ? null : "Stop", Failure: failure));
    }

    private void OnRestarted(ActorRestarted restarted)
    {
        var path = restarted.Subject.Path.ToString();
        var type = TypeName(restarted);
        var now = DateTime.UtcNow;
        var failure = ActorFailure.Of(restarted.Reason);
        _pendingFailures.Remove(path);
        if (_restarts.TryGetValue(path, out var known))
            _restarts[path] = known with { ActorType = type, Restarts = known.Restarts + 1, LastRestart = now, LastFailure = failure };
        else if (_restarts.Count < MaxTrackedActors)
            _restarts[path] = new ActorRestarts(path, type, 1, now, failure);
        Emit(new LifecycleEvent(LifecycleKinds.Restarted, path, type, now, "Restart", failure));
    }

    /// <summary>A supervisor's failure log: a warning is a Resume, an error a Restart or Stop still to come.</summary>
    private void OnFailureLog(LogEvent log)
    {
        if (log.Cause is not { } cause || log.LogClass is null || !typeof(SupervisorStrategy).IsAssignableFrom(log.LogClass)) return;
        var path = log.LogSource;
        if (log is Warning)
        {
            Emit(new LifecycleEvent(LifecycleKinds.Resumed, path, ActorTypeAt(path), DateTime.UtcNow, "Resume", ActorFailure.Of(cause)));
        }
        else if (_pendingFailures.Count < MaxTrackedActors || _pendingFailures.ContainsKey(path))
        {
            _pendingFailures[path] = ActorFailure.Of(cause);
        }
    }

    private void Emit(LifecycleEvent e)
    {
        Subscriber[] subscribers;
        lock (_lock)
        {
            if (_subscribers.Count == 0) return;
            subscribers = [.. _subscribers];
        }
        foreach (var subscriber in subscribers)
        {
            if (subscriber.Filter is { } filter && !filter.Matches(e.Path, e.ActorType)) continue;
            subscriber.Channel.Writer.TryWrite(e);
        }
    }

    // Akka leaves the override empty, not null, when nobody set one.
    private static string TypeName(IActorTelemetryEvent e) =>
        !string.IsNullOrEmpty(e.ActorTypeOverride) ? e.ActorTypeOverride : e.ActorType.FullName ?? e.ActorType.Name;

    /// <summary>The type of the live actor at <paramref name="path"/>; a resumed actor is still there to ask.</summary>
    private string ActorTypeAt(string path)
    {
        try
        {
            return ActorPath.TryParse(path, out var parsed)
                && _system.Provider.ResolveActorRef(parsed) is ActorRefWithCell { Underlying.Props.Type: { } type }
                ? type.FullName ?? type.Name
                : "<unknown>";
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return "<unknown>";
        }
    }

    private sealed class ForgetPending
    {
        public static readonly ForgetPending Instance = new();
    }

#pragma warning disable CA1812 // Instantiated by Akka via Props.Create
    /// <summary>Takes the events off the event stream, one at a time, into the tracker.</summary>
    private sealed class Listener(LifecycleTracker tracker) : UntypedActor
    {
        protected override void OnReceive(object message)
        {
            try
            {
                switch (message)
                {
                    case ActorStarted started: tracker.OnStarted(started); break;
                    case ActorStopped stopped: tracker.OnStopped(stopped); break;
                    case ActorRestarted restarted: tracker.OnRestarted(restarted); break;
                    case LogEvent log: tracker.OnFailureLog(log); break;
                    case ForgetPending: tracker._pendingFailures.Clear(); break;
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Diagnostics must never take the actor system down; say it once per event.
                Context.System.Log.Warning("Bowire: a lifecycle event could not be read ({0}: {1}).", ex.GetType().Name, ex.Message);
            }
        }
    }
#pragma warning restore CA1812
}
