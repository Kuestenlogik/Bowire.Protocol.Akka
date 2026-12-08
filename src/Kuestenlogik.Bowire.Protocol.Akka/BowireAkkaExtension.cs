// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization.Metadata;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Event;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// Akka.NET extension that owns the per-actor-system tap state for the
/// Bowire workbench: the list of active subscriber channels that
/// <see cref="BowireTapMailbox"/> fans every tapped enqueue out to — each
/// a bounded, drop-oldest channel so a slow reader can't stall the actor
/// system — plus a dead-letter bridge that republishes the system's
/// undeliverable messages through the same fan-out.
/// <para>
/// Subscribers (the Bowire UI's <see cref="BowireAkkaProtocol.InvokeStreamAsync"/>
/// implementation) call <see cref="Subscribe(TapFilter?, out object)"/> to get a fresh
/// <see cref="ChannelReader{T}"/> that receives every tap from now on.
/// Multiple subscribers each get their own reader — no fan-out coupling.
/// </para>
/// <para>
/// The extension also subscribes to the actor system's
/// <see cref="EventStream"/> for <see cref="DeadLetter"/> events and
/// republishes them through the same channel with
/// <see cref="TappedMessage.IsDeadLetter"/> set, so undeliverable messages
/// surface in the Bowire stream without any per-actor opt-in.
/// </para>
/// </summary>
/// <remarks>
/// The tap mailbox queries this extension on every enqueue; if no
/// subscribers are active the call returns immediately, so the steady-
/// state cost when Bowire isn't watching is one volatile field read per
/// message — effectively negligible.
/// </remarks>
public sealed class BowireAkkaExtension : IExtension
{
    // Taken only when a reader or counter comes or goes, never per message.
    private readonly object _lock = new();

    // A reader's channel and what it asked to see (#31). The filter is null
    // for "everything", so the common case costs no call.
    private sealed record Subscriber(Channel<TappedMessage> Channel, TapFilter? Filter, PayloadFormat Payload, bool Timings);

    // Who is watching, as arrays that are never changed once set: a change
    // builds new ones under _lock and swaps them in. A message reads each
    // reference once and fans out to what it read; one that races a change
    // goes to the readers before or after it, either is fine (#125).
    private volatile Subscriber[] _subscribers = [];
    private volatile Subscriber[] _timed = [];
    private volatile ThroughputCounter[] _counters = [];
    private volatile SerializationSampler[] _samplers = [];
    private volatile TapObserver[] _observers = [];

    // Read on every enqueue and dequeue of every tapped actor, so they are
    // plain volatile reads, kept in step with the arrays (#103).
    private volatile bool _watching;
    private volatile bool _timing;

    // Called under _lock whenever a reader or counter comes or goes.
    private void Swap(Subscriber[] subscribers, ThroughputCounter[] counters)
    {
        _subscribers = subscribers;
        _timed = [.. subscribers.Where(s => s.Timings)];
        _counters = counters;
        _watching = subscribers.Length > 0 || counters.Length > 0 || _samplers.Length > 0 || _observers.Length > 0;
        _timing = counters.Length > 0 || _timed.Length > 0;
        // Whoever waits for the change hears of it, and the next wait is for the one after.
        if (_watching != _watchingSignalFor)
        {
            _watchingSignal.TrySetResult();
            _watchingSignal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _watchingSignalFor = _watching;
        }
    }

    private TaskCompletionSource _watchingSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool _watchingSignalFor;

    /// <summary>
    /// Completes once somebody watches (<paramref name="watching"/> true) or
    /// nobody does any more (false): a reader, a counter or a sampler came or
    /// went. A handshake for a caller that has to know, such as a remote
    /// relay's subscription arriving.
    /// </summary>
    internal async Task WhenWatching(bool watching, CancellationToken ct)
    {
        while (true)
        {
            Task changed;
            lock (_lock)
            {
                if (_watching == watching) return;
                changed = _watchingSignal.Task;
            }
            await changed.WaitAsync(ct).ConfigureAwait(false);
        }
    }
    // Every live tap mailbox by owner path (#28). Filled at actor creation,
    // emptied at actor stop — nothing per message.
    private readonly ConcurrentDictionary<string, BowireTapMessageQueue> _mailboxes = new(StringComparer.Ordinal);
    // Created on the first Subscribe, not here — see EnsureDeadLetterBridge.
    // Its own lock: creating an actor while holding _lock, which every tapped
    // enqueue takes, is one scheduling decision away from a deadlock in the
    // global-default mode, where the new actor's mailbox is a tap as well.
    private readonly object _bridgeLock = new();
    private IActorRef? _deadLetterListener;
    private readonly string _deadLetterPath;
    private readonly BowireAkkaSetup? _setup;

    /// <summary>The actor system this extension instance belongs to.</summary>
    public ExtendedActorSystem System { get; }

    internal BowireAkkaExtension(ExtendedActorSystem system)
    {
        System = system;
        _deadLetterPath = system.DeadLetters.Path.ToString();
        TellPolicy = ReadTellPolicy(system);
        var setup = system.Settings.Setup.Get<BowireAkkaSetup>();
        _setup = setup.HasValue ? setup.Value : null;
        // Nothing is spawned here either: the tracker starts its listener when
        // the plugin starts in a host or somebody asks (#101).
        Lifecycle = new LifecycleTracker(system);
        Log = new LogTap(system);
        Tree = new ActorTree(system, this);

        // The dead-letter bridge is NOT spawned here (#33). With the tap as
        // the *global* default mailbox this constructor runs while the root
        // guardian's own mailbox is being built — before the system can host
        // an actor — and the spawn threw. A catch-all hid it, and dead-letter
        // capture was silently off in exactly that mode. The bridge is only
        // needed once somebody is watching (Publish drops everything with no
        // subscriber), and by the time somebody subscribes the system is up.

        // Tear down the subscription when the system shuts down so we
        // don't leak the EventStream registration. IExtension has no
        // dispose hook, so RegisterOnTermination is the standard knob.
        system.RegisterOnTermination(() =>
        {
            try
            {
                if (_deadLetterListener is { } listener)
                {
                    System.EventStream.Unsubscribe(listener, typeof(DeadLetter));
                }
            }
            catch
            {
                // Best-effort cleanup during shutdown; swallow.
            }
        });
    }

    /// <summary>Actors starting, stopping, restarting and resuming (#101).</summary>
    public LifecycleTracker Lifecycle { get; }

    /// <summary>The actor system's own log events, while somebody watches (#102).</summary>
    public LogTap Log { get; }

    /// <summary>The live actor hierarchy, read on request (#100).</summary>
    public ActorTree Tree { get; }

    /// <summary>Whether the actor at this full path has a tap mailbox, so its messages can be watched.</summary>
    public bool IsTapped(string path) => _mailboxes.ContainsKey(path);

    /// <summary>
    /// What the workbench may send into this actor system (#32), or null —
    /// the default — when it may send nothing.
    /// </summary>
    public TellPolicy? TellPolicy { get; private set; }

    /// <summary>
    /// Let the workbench send the listed message types to the listed actors
    /// (#32). Off until called; the workbench cannot turn it on.
    /// </summary>
    public void EnableTell(TellPolicy policy)
    {
        ArgumentNullException.ThrowIfNull(policy);
        TellPolicy = policy;
        System.Log.Warning(
            "Bowire: the workbench may send {0} to {1}.",
            string.Join(", ", policy.MessageTypes.Keys), string.Join(", ", policy.Paths));
    }

    /// <summary>Take the permission back; open Tell channels refuse from now on.</summary>
    public void DisableTell() => TellPolicy = null;

    private volatile Func<IEnumerable<KeyValuePair<string, IActorRef>>>? _names;

    /// <summary>
    /// Give the host's actors names the workbench shows (#162): the actor tree
    /// carries them on each node, and the Tell forms offer the named actors
    /// the policy allows as targets. Read on every request, so an actor named
    /// after this call shows up without calling it again. Akka.Hosting's
    /// <c>ActorRegistry</c> comes in through
    /// <c>Kuestenlogik.Bowire.Protocol.Akka.Hosting</c>; any other host can
    /// pass its own. Naming allows nothing: Tell stays the policy's decision.
    /// </summary>
    public void NameActors(Func<IEnumerable<KeyValuePair<string, IActorRef>>> names)
    {
        ArgumentNullException.ThrowIfNull(names);
        _names = names;
    }

    /// <summary>The named actors in name order, each with its path from the root; empty when the host named none.</summary>
    internal IReadOnlyList<(string Name, string Path)> NamedActors()
    {
        if (_names is not { } names) return [];
        try
        {
            return [.. names()
                .Where(n => !string.IsNullOrEmpty(n.Key) && n.Value is not null && !n.Value.IsNobody())
                .Select(n => (Name: n.Key, Path: n.Value.Path.ToStringWithoutAddress()))
                .OrderBy(n => n.Name, StringComparer.Ordinal)
                .ThenBy(n => n.Path, StringComparer.Ordinal)];
        }
        catch (Exception ex) when (ex is InvalidOperationException or ObjectDisposedException)
        {
            // The host's source changed or went away while it was read: no names this time.
            return [];
        }
    }

    internal void AuditTell(TellTarget target) =>
        // Every tell leaves a line in the system's own log: who asked is the
        // workbench, what and where is here.
        System.Log.Info("Bowire: told {0} a {1}", target.Path, target.Message.GetType().FullName);

    /// <summary>
    /// The JSON type info the host registered for <paramref name="type"/>,
    /// through <see cref="BowireAkkaSetup"/> or <see cref="TellPolicy.For"/>;
    /// null when it registered none. The tap renders such a message from it,
    /// without reflection (#120).
    /// </summary>
    internal JsonTypeInfo? RegisteredTypeInfo(Type type)
    {
        if (_setup is { } setup)
        {
            foreach (var info in setup.TellTypes)
            {
                if (info.Type == type) return info;
            }
        }
        return TellPolicy?.RegisteredTypeInfo(type);
    }

    /// <summary>
    /// The policy from <c>bowire.akka.tell { paths = [...], message-types = [...] }</c>,
    /// or null. A type that does not resolve is logged and left out; a section
    /// that ends up allowing nothing enables nothing.
    /// </summary>
    private static TellPolicy? ReadTellPolicy(ExtendedActorSystem system)
    {
        try
        {
            var config = system.Settings.Config;
            if (!config.HasPath("bowire.akka.tell")) return null;
            var paths = config.GetStringList("bowire.akka.tell.paths") ?? [];
            var registered = system.Settings.Setup.Get<BowireAkkaSetup>();
            var types = new List<JsonTypeInfo>();
            foreach (var name in config.GetStringList("bowire.akka.tell.message-types") ?? [])
            {
                // A type the host registered with its JSON type info first (#90);
                // reflection only for a name it did not register.
                if (registered.HasValue && registered.Value.Find(name) is { } info)
                    types.Add(info);
                else if (!RuntimeFeature.IsDynamicCodeSupported)
                    system.Log.Warning("Bowire: tell message type '{0}' is not registered through BowireAkkaSetup, and this host cannot read it by reflection; it is not allowed.", name);
                else if (ByReflection(name) is { } entry)
                    types.Add(entry);
                else
                    system.Log.Warning("Bowire: tell message type '{0}' does not resolve and is not allowed.", name);
            }
            if (paths.Count == 0 || types.Count == 0)
            {
                system.Log.Warning("Bowire: bowire.akka.tell allows no path or no type; Tell stays off.");
                return null;
            }
            var policy = TellPolicy.FromTypeInfos(paths, types);
            system.Log.Warning("Bowire: the workbench may send {0} to {1}.",
                string.Join(", ", policy.MessageTypes.Keys), string.Join(", ", policy.Paths));
            return policy;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            system.Log.Warning("Bowire: bowire.akka.tell could not be read ({0}); Tell stays off.", ex.Message);
            return null;
        }
    }

    /// <summary>A HOCON type name the host did not register, resolved and read by reflection; null when it does not resolve.</summary>
    /// <remarks>
    /// Only reached where dynamic code is supported (the caller checks
    /// <see cref="RuntimeFeature.IsDynamicCodeSupported"/>), so an AOT host
    /// never gets here. A trimmed host can: HOCON names the type by string,
    /// which no annotation can make known to the trimmer. The fix is on the
    /// host's side and is what <see cref="BowireAkkaSetup"/> is for; a name
    /// that trimming removed resolves to null here and is logged as not
    /// allowed, so nothing fails silently.
    /// </remarks>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "HOCON names the type by string; a trimmed host registers it through BowireAkkaSetup, and an unregistered name trimming removed resolves to null and is logged. https://github.com/Kuestenlogik/Bowire.Protocol.Akka/issues/90")]
    [UnconditionalSuppressMessage("Trimming", "IL2057:UnrecognizedTypeName",
        Justification = "As above: a type named in configuration. https://github.com/Kuestenlogik/Bowire.Protocol.Akka/issues/90")]
    [RequiresDynamicCode("Reads the type by reflection; the caller checks RuntimeFeature.IsDynamicCodeSupported.")]
    private static JsonTypeInfo? ByReflection(string name) =>
        Type.GetType(name, throwOnError: false) is { } type ? TellPolicy.ReflectionTypeInfo(type) : null;

    /// <summary>
    /// True when at least one Bowire subscriber is listening — to the
    /// messages or to the throughput. Read by the tap mailbox on every
    /// enqueue to short-circuit the marshalling path when nobody's watching.
    /// </summary>
    public bool HasSubscribers => _watching;

    /// <summary>
    /// True when somebody wants how long messages wait and take (#103): a
    /// throughput view, or a message reader that asked for timings. Only
    /// then does the tap mailbox take the time of an enqueue and a dequeue.
    /// </summary>
    public bool WantsTimings => _timing;

    /// <summary>
    /// Start counting messages per actor path (#29). The counter sees every
    /// tapped enqueue and every dead letter from now on; pass it to
    /// <see cref="StopCounting"/> when done.
    /// </summary>
    public ThroughputCounter StartCounting()
    {
        var counter = new ThroughputCounter();
        lock (_lock) Swap(_subscribers, [.. _counters, counter]);
        // Dead letters count too, under the dead-letter path — the bridge is
        // what reports them, so it has to exist for a counter as for a reader.
        EnsureDeadLetterBridge();
        return counter;
    }

    /// <summary>
    /// Start sampling tapped messages for serialization diagnostics (#118):
    /// the first <paramref name="first"/> of each type, then every
    /// <paramref name="every"/>-th. Pass the sampler to <see cref="StopSampling"/> when done.
    /// </summary>
    internal SerializationSampler StartSampling(int first, int every)
    {
        var sampler = new SerializationSampler(System, first, every);
        lock (_lock)
        {
            _samplers = [.. _samplers, sampler];
            Swap(_subscribers, _counters);
        }
        return sampler;
    }

    /// <summary>Tear-down counterpart to <see cref="StartSampling"/>.</summary>
    internal void StopSampling(SerializationSampler sampler)
    {
        lock (_lock)
        {
            _samplers = [.. _samplers.Where(s => s != sampler)];
            Swap(_subscribers, _counters);
        }
    }

    /// <summary>
    /// Start handing tapped messages that <paramref name="wants"/> to
    /// <paramref name="seen"/>, with the recipient's path and when it arrived:
    /// another package's view of the messages themselves, such as the
    /// recovery of persistent actors (#106). Both run inside the sender's
    /// Tell, so they are quick and do not throw; one that does is not asked
    /// again for that message. Pass the observer to <see cref="StopObserving"/> when done.
    /// </summary>
    internal TapObserver StartObserving(Func<object, bool> wants, Action<string, object, DateTime> seen)
    {
        var observer = new TapObserver(wants, seen);
        lock (_lock)
        {
            _observers = [.. _observers, observer];
            Swap(_subscribers, _counters);
        }
        return observer;
    }

    /// <summary>Tear-down counterpart to <see cref="StartObserving"/>.</summary>
    internal void StopObserving(TapObserver observer)
    {
        lock (_lock)
        {
            _observers = [.. _observers.Where(o => o != observer)];
            Swap(_subscribers, _counters);
        }
    }

    internal void RegisterMailbox(string path, BowireTapMessageQueue queue) => _mailboxes[path] = queue;

    // Only this queue: an actor re-created under the same name has already
    // put its new mailbox in, and the old one's clean-up must not take it out.
    internal void UnregisterMailbox(string path, BowireTapMessageQueue queue) =>
        _mailboxes.TryRemove(new KeyValuePair<string, BowireTapMessageQueue>(path, queue));

    /// <summary>
    /// The tap mailboxes as they are now: depth and the first
    /// <paramref name="head"/> queued messages of each, deepest first (#28).
    /// Nothing is taken off a queue.
    /// </summary>
    /// <param name="pathPrefix">
    /// Only actors whose path starts with this; null for all. A prefix that
    /// starts with <c>/</c> is the path from the root (<c>/user/dock</c>), as
    /// the tree and Tell name actors (#124); otherwise the full path with the
    /// system's address.
    /// </param>
    /// <param name="head">How many queued messages to show per mailbox.</param>
    /// <param name="nonEmptyOnly">Leave out mailboxes with nothing queued.</param>
    public IReadOnlyList<MailboxSnapshot> SnapshotMailboxes(string? pathPrefix, int head, bool nonEmptyOnly)
    {
        var result = new List<MailboxSnapshot>();
        foreach (var (path, queue) in _mailboxes)
        {
            if (pathPrefix is not null)
            {
                var subject = pathPrefix.StartsWith('/') ? Patterns.WithoutAddress(path) : path;
                if (!subject.StartsWith(pathPrefix, StringComparison.Ordinal)) continue;
            }
            var depth = queue.Count;
            if (nonEmptyOnly && depth == 0) continue;
            var queued = queue.Peek(head).Select(Describe).ToList();
            result.Add(new MailboxSnapshot(path, depth, queued));
        }
        return [.. result.OrderByDescending(m => m.Depth).ThenBy(m => m.Path, StringComparer.Ordinal)];
    }

    private static QueuedMessage Describe(Envelope envelope)
    {
        var msg = envelope.Message;
        string payload;
        // Another actor's message, rendered from this thread: a ToString that
        // throws shows as its type, it does not fail the whole view.
        try { payload = msg?.ToString() ?? string.Empty; }
        catch (Exception ex) when (ex is not OutOfMemoryException) { payload = $"<{ex.GetType().Name} in ToString>"; }
        return new QueuedMessage(
            MessageType: msg?.GetType().FullName ?? "<null>",
            Sender: envelope.Sender?.Path?.ToString() ?? "<deadLetters>",
            Payload: payload);
    }

    /// <summary>Tear-down counterpart to <see cref="StartCounting"/>.</summary>
    public void StopCounting(ThroughputCounter counter)
    {
        lock (_lock) Swap(_subscribers, [.. _counters.Where(c => c != counter)]);
    }

    /// <summary>
    /// Open a fresh reader. Each subscriber writes into its own bounded
    /// channel (drop-oldest on overflow) so a slow subscriber can't stall
    /// the actor system. Caller disposes by passing the returned token to
    /// <see cref="Unsubscribe"/> once the stream ends.
    /// </summary>
    public ChannelReader<TappedMessage> Subscribe(out object token) => Subscribe(null, PayloadFormat.None, out token);

    /// <inheritdoc cref="Subscribe(TapFilter?, PayloadFormat, out object)"/>
    public ChannelReader<TappedMessage> Subscribe(TapFilter? filter, out object token) => Subscribe(filter, PayloadFormat.None, out token);

    /// <summary>
    /// Open a fresh reader that only receives what <paramref name="filter"/>
    /// lets through (#31). The filter runs before the channel, so what it
    /// rejects never takes one of the reader's slots. With a
    /// <paramref name="payload"/> format other than <see cref="PayloadFormat.None"/>
    /// each message also carries <see cref="TappedMessage.PayloadJson"/> (#30)
    /// — rendered once per message and format however many readers ask, and
    /// not at all when none does.
    /// </summary>
    public ChannelReader<TappedMessage> Subscribe(TapFilter? filter, PayloadFormat payload, out object token) =>
        Subscribe(filter, payload, timings: false, out token);

    /// <summary>
    /// As <see cref="Subscribe(TapFilter?, PayloadFormat, out object)"/>; with
    /// <paramref name="timings"/> the reader also gets a <see cref="TapStages.Processed"/>
    /// event per message once its actor has handled it, with how long it
    /// waited in the mailbox and how long the handling took (#103).
    /// </summary>
    public ChannelReader<TappedMessage> Subscribe(TapFilter? filter, PayloadFormat payload, bool timings, out object token)
    {
        var ch = Channel.CreateBounded<TappedMessage>(new BoundedChannelOptions(capacity: 1024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
            SingleWriter = false,
        });
        var subscriber = new Subscriber(ch, filter is { IsEmpty: false } ? filter : null, payload, timings);
        lock (_lock) Swap([.. _subscribers, subscriber], _counters);
        EnsureDeadLetterBridge();
        token = subscriber;
        return ch.Reader;
    }

    /// <summary>
    /// Spawn the dead-letter listener and subscribe it to the
    /// <see cref="EventStream"/>, once, on the first subscriber (#33).
    /// </summary>
    /// <remarks>
    /// A failure is logged through the actor system's own log rather than
    /// swallowed: the old catch-all is how dead-letter capture came to be off
    /// without anybody being told. It is retried on the next subscribe, so a
    /// transient failure does not disable capture for the life of the system.
    /// </remarks>
    private void EnsureDeadLetterBridge()
    {
        lock (_bridgeLock)
        {
            if (_deadLetterListener is not null) return;
            try
            {
                var listener = System.SystemActorOf(
                    Props.Create(() => new DeadLetterListener(this)),
                    "bowire-deadletter-listener");
                System.EventStream.Subscribe(listener, typeof(DeadLetter));
                _deadLetterListener = listener;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                System.Log.Warning(
                    "Bowire: dead-letter capture is not available ({0}: {1}); live mailbox taps are unaffected.",
                    ex.GetType().Name, ex.Message);
            }
        }
    }

    /// <summary>Tear-down counterpart to <see cref="Subscribe(TapFilter?, out object)"/>.</summary>
    public void Unsubscribe(object token)
    {
        if (token is not Subscriber subscriber) return;
        lock (_lock) Swap([.. _subscribers.Where(s => s != subscriber)], _counters);
        subscriber.Channel.Writer.TryComplete();
    }

    /// <summary>
    /// An observation the extension made itself: a dead letter or an ask's
    /// reply. Fan-out: written to each subscriber's channel without awaiting
    /// (drop-oldest takes care of slow consumers).
    /// </summary>
    /// <param name="msg">The observation.</param>
    /// <param name="original">The message itself, for a reader that wants it structured (#30).</param>
    internal void Publish(TappedMessage msg, object? original)
    {
        var subscribers = _subscribers;
        var counters = _counters;
        if (subscribers.Length == 0 && counters.Length == 0) return;
        // Only while somebody watches, like everything else here (#105).
        if (!msg.IsDeadLetter) RecordType(msg.MessageType);
        // Counted before the channels, which may drop: the throughput is what
        // the tap saw, not what a reader managed to keep up with.
        foreach (var counter in counters)
        {
            counter.Record(msg.Recipient);
        }
        FanOut(subscribers, msg, original);
    }

    /// <summary>
    /// A message enqueued into the tapped mailbox of <paramref name="recipient"/>.
    /// The observation is built only when a reader is there to get it: a
    /// throughput view alone counts the message by path, without its
    /// <see cref="object.ToString"/> or the sender's path (#125).
    /// </summary>
    internal void PublishEnqueue(string recipient, Envelope envelope)
    {
        var subscribers = _subscribers;
        var counters = _counters;
        var samplers = _samplers;
        var observers = _observers;
        if (subscribers.Length == 0 && counters.Length == 0 && samplers.Length == 0 && observers.Length == 0) return;
        var msg = envelope.Message;
        if (msg is not null && RemoteSend.IsSend(msg))
        {
            // #130 — Akka.Remote's envelope of an outgoing message: shown once,
            // at its first hop, as the message it carries; not counted as the
            // remoting actors' own traffic.
            if (subscribers.Length > 0 || samplers.Length > 0) PublishSend(recipient, msg);
            return;
        }
        var type = msg?.GetType().FullName ?? "<null>";
        RecordType(type);
        foreach (var counter in counters)
        {
            counter.Record(recipient);
        }
        if (msg is not null)
        {
            foreach (var sampler in samplers)
            {
                sampler.Offer(msg);
            }
            if (observers.Length > 0) Observe(observers, recipient, msg);
        }
        if (subscribers.Length == 0) return;

        // A sender under /temp is an ask waiting for its reply (#104).
        var correlation = AskRoles.CorrelationOf(envelope.Sender);
        var senderAddress = envelope.Sender?.Path?.Address;
        FanOut(subscribers, new TappedMessage(
            Recipient: recipient,
            Sender: envelope.Sender?.Path?.ToString() ?? "<deadLetters>",
            MessageType: type,
            Payload: msg?.ToString() ?? string.Empty,
            Timestamp: DateTime.UtcNow)
        {
            CorrelationId = correlation,
            Role = correlation is null ? null : AskRoles.Ask,
            // A sender with a host lives on another node (#130).
            SenderNode = senderAddress is { HasGlobalScope: true } ? senderAddress.ToString() : null,
            // Enqueue runs on the sender's thread, inside its activity (#141).
            TraceParent = AkkaTraceContext.Current(),
        }, msg);
    }

    private static void Observe(TapObserver[] observers, string recipient, object msg)
    {
        DateTime? now = null;
        foreach (var observer in observers)
        {
            try
            {
                if (observer.Wants(msg)) observer.Seen(recipient, msg, now ??= DateTime.UtcNow);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // An observer's failure never breaks delivery.
            }
        }
    }

    // #130 — the message inside Akka.Remote's Send, with the full addresses of
    // both ends, so the node it arrives on can be tied to it.
    private void PublishSend(string hop, object send)
    {
        if (!RemoteSend.TryRead(send, hop, out var message, out var recipient, out var sender)) return;
        var subscribers = _subscribers;
        var samplers = _samplers;
        if (subscribers.Length == 0 && samplers.Length == 0) return;
        var self = System.Provider.DefaultAddress;
        var to = recipient!.Path.ToStringWithAddress(self);
        // A message sent through an ActorSelection travels to the other
        // node's root with the path to look up there: the recipient is that
        // path, the message the one inside.
        if (message is ActorSelectionMessage selection)
        {
            to = to.TrimEnd('/') + "/" + string.Join('/', selection.Elements.Select(e => e.ToString()));
            message = selection.Message;
        }
        var from = sender is null || sender.IsNobody() ? "<deadLetters>" : sender.Path.ToStringWithAddress(self);
        // Akka's own traffic between the nodes (heartbeats, gossip): one
        // system actor to another, not what anybody taps for.
        if (Patterns.WithoutAddress(to).StartsWith("/system/", StringComparison.Ordinal)
            && Patterns.WithoutAddress(from).StartsWith("/system/", StringComparison.Ordinal)) return;
        // What actually crosses the wire (#118).
        if (message is not null)
        {
            foreach (var sampler in samplers)
            {
                sampler.Offer(message);
            }
        }
        if (subscribers.Length == 0) return;
        FanOut(subscribers, new TappedMessage(
            Recipient: to,
            Sender: from,
            MessageType: message?.GetType().FullName ?? "<null>",
            Payload: message?.ToString() ?? string.Empty,
            Timestamp: DateTime.UtcNow)
        {
            Direction = TapDirections.Sent,
            TraceParent = AkkaTraceContext.Current(),
        }, message);
    }

    private void FanOut(Subscriber[] subscribers, TappedMessage msg, object? original)
    {
        // One rendering per format per message, made on first demand.
        TappedMessage?[]? rendered = null;
        foreach (var subscriber in subscribers)
        {
            if (subscriber.Filter is { } filter)
            {
                // A pattern that times out on some odd path is that message
                // not shown — never the tap throwing into the sender.
                bool pass;
                try { pass = filter.Matches(msg); }
                catch (System.Text.RegularExpressions.RegexMatchTimeoutException) { pass = false; }
                if (!pass) continue;
            }
            if (subscriber.Payload != PayloadFormat.None && original is not null)
            {
                rendered ??= new TappedMessage?[Enum.GetValues<PayloadFormat>().Length];
                var slot = (int)subscriber.Payload;
                rendered[slot] ??= msg with { PayloadJson = PayloadRenderer.Render(System, original, subscriber.Payload) };
                subscriber.Channel.Writer.TryWrite(rendered[slot]!);
            }
            else
            {
                subscriber.Channel.Writer.TryWrite(msg);
            }
        }
    }

    /// <summary>
    /// Convert a <see cref="DeadLetter"/> from the actor system's
    /// <see cref="EventStream"/> into a <see cref="TappedMessage"/> with
    /// <see cref="TappedMessage.IsDeadLetter"/> set, then fan-out via the
    /// regular <see cref="Publish"/> path. Wrapped in try/catch because a
    /// broken <see cref="object.ToString"/> on a payload must never break
    /// the listener actor.
    /// </summary>
    /// <summary>How many distinct message types are remembered; one more is not counted.</summary>
    internal const int MaxObservedTypes = 1000;

    private readonly ConcurrentDictionary<string, long> _observed = new(StringComparer.Ordinal);

    private void RecordType(string type)
    {
        if (_observed.ContainsKey(type) || _observed.Count < MaxObservedTypes)
            _observed.AddOrUpdate(type, 1, (_, count) => count + 1);
    }

    /// <summary>The message types the tap has seen while somebody watched, most frequent first (#105).</summary>
    internal IReadOnlyList<(string Name, long Count)> ObservedTypes() =>
        [.. _observed.Select(e => (e.Key, e.Value)).OrderByDescending(e => e.Value).ThenBy(e => e.Key, StringComparer.Ordinal)];

    /// <summary>
    /// A message its actor has handled (#103): how long it waited and took,
    /// to every throughput counter and to the readers that asked for timings.
    /// Called by the tap mailbox on the actor's own thread.
    /// </summary>
    internal void PublishTiming(string path, Envelope envelope, double waitMs, double processingMs)
    {
        var subscribers = _timed;
        var counters = _counters;
        foreach (var counter in counters) counter.RecordTiming(path, waitMs, processingMs);
        if (subscribers.Length == 0) return;

        var msg = envelope.Message;
        var correlation = AskRoles.CorrelationOf(envelope.Sender);
        var processed = new TappedMessage(
            Recipient: path,
            Sender: envelope.Sender?.Path?.ToString() ?? "<deadLetters>",
            MessageType: msg?.GetType().FullName ?? "<null>",
            Payload: msg?.ToString() ?? string.Empty,
            Timestamp: DateTime.UtcNow)
        {
            CorrelationId = correlation,
            Role = correlation is null ? null : AskRoles.Ask,
            Stage = TapStages.Processed,
            WaitMs = waitMs,
            ProcessingMs = processingMs,
        };
        foreach (var subscriber in subscribers)
        {
            if (subscriber.Filter is { } filter)
            {
                bool pass;
                try { pass = filter.Matches(processed); }
                catch (System.Text.RegularExpressions.RegexMatchTimeoutException) { pass = false; }
                if (!pass) continue;
            }
            subscriber.Channel.Writer.TryWrite(processed);
        }
    }

    /// <summary>
    /// The reply to a workbench ask, into the tap (#104). It went to the ask's
    /// temporary actor, which has no mailbox to tap, so the ask reports it.
    /// </summary>
    internal void PublishAskReply(string correlationId, string from, object reply)
    {
        try
        {
            Publish(new TappedMessage(
                Recipient: correlationId,
                Sender: from,
                MessageType: reply.GetType().FullName ?? "<null>",
                Payload: reply.ToString() ?? string.Empty,
                Timestamp: DateTime.UtcNow)
            {
                CorrelationId = correlationId,
                Role = AskRoles.Reply,
            }, reply);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // A reply that cannot be shown does not fail the ask.
        }
    }

    internal void PublishDeadLetter(DeadLetter deadLetter)
    {
        try
        {
            var msg = deadLetter.Message;
            // An ask's dead letters still belong to it (#104). A reply that came
            // after the ask gave up is passed on by its expired temporary actor,
            // which names itself as the sender and dead letters as the
            // recipient; one addressed to the temporary actor is a reply as
            // well. A request from a temporary actor that found nobody is the ask.
            string? correlation, role = AskRoles.Reply;
            if (AskRoles.CorrelationOf(deadLetter.Recipient) is { } toAsk) correlation = toAsk;
            else if (AskRoles.CorrelationOf(deadLetter.Sender) is { } fromAsk)
            {
                correlation = fromAsk;
                if (!System.DeadLetters.Equals(deadLetter.Recipient)) role = AskRoles.Ask;
            }
            else correlation = null;
            Publish(new TappedMessage(
                Recipient: _deadLetterPath,
                // Same marker the mailbox tap uses for "no sender" (#34), so the
                // two producers of one stream say the same thing.
                Sender: deadLetter.Sender?.Path?.ToString() ?? "<deadLetters>",
                MessageType: msg?.GetType().FullName ?? "<null>",
                Payload: msg?.ToString() ?? string.Empty,
                Timestamp: DateTime.UtcNow,
                IsDeadLetter: true)
            {
                CorrelationId = correlation,
                Role = correlation is null ? null : role,
            }, msg);
        }
        catch
        {
            // Diagnostics must never crash the actor system. Swallow.
        }
    }

#pragma warning disable CA1812 // Instantiated by Akka via Props.Create
    /// <summary>
    /// Tiny internal actor that bridges the <see cref="EventStream"/>'s
    /// actor-based subscription API back into the
    /// <see cref="BowireAkkaExtension"/>'s plain method call. Holding a
    /// reference to the extension is fine: the extension's lifetime is the
    /// actor system's.
    /// </summary>
    private sealed class DeadLetterListener : UntypedActor
    {
        private readonly BowireAkkaExtension _extension;

        public DeadLetterListener(BowireAkkaExtension extension)
        {
            _extension = extension;
        }

        protected override void OnReceive(object message)
        {
            if (message is DeadLetter dl)
            {
                _extension.PublishDeadLetter(dl);
            }
        }
    }
#pragma warning restore CA1812
}

/// <summary>
/// Standard Akka.NET extension provider — load via
/// <c>BowireAkkaExtensionProvider.Instance.Apply(system)</c> or
/// <c>system.WithExtension&lt;BowireAkkaExtension, BowireAkkaExtensionProvider&gt;()</c>.
/// </summary>
public sealed class BowireAkkaExtensionProvider : ExtensionIdProvider<BowireAkkaExtension>
{
    /// <summary>Singleton id used by Akka's extension lookup.</summary>
    public static readonly BowireAkkaExtensionProvider Instance = new();

    /// <inheritdoc />
    public override BowireAkkaExtension CreateExtension(ExtendedActorSystem system) =>
        new(system);
}

/// <summary>One observer of tapped messages; see <see cref="BowireAkkaExtension.StartObserving"/>.</summary>
internal sealed class TapObserver(Func<object, bool> wants, Action<string, object, DateTime> seen)
{
    public Func<object, bool> Wants { get; } = wants;
    public Action<string, object, DateTime> Seen { get; } = seen;
}
