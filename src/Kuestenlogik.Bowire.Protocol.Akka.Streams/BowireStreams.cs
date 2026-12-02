// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Diagnostics;
using Akka;
using Akka.Streams;
using Akka.Streams.Dsl;
using Akka.Actor;
using Akka.Streams.Stage;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>
/// #107 — measuring points a host puts into its own graphs. Akka.Streams
/// counts nothing per stage, so where a host wants numbers it adds a meter:
/// <code>source.Via(BowireStreams.Meter&lt;Order&gt;("orders-in")).Via(enrich).Via(BowireStreams.Meter&lt;Order&gt;("orders-enriched"))</code>
/// The <c>Streams</c> service then shows each meter's rate, how long it waits
/// on input and on demand, and when its stream completes, fails or is cancelled.
/// </summary>
public static class BowireStreams
{
    /// <summary>
    /// A flow that passes every element on unchanged and measures it under
    /// <paramref name="name"/>. It asks upstream only when downstream asks,
    /// so it adds no buffer and changes no backpressure.
    /// </summary>
    public static Flow<T, T, NotUsed> Meter<T>(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return Flow.FromGraph(new MeterStage<T>(name));
    }
}

/// <summary>The stage behind <see cref="BowireStreams.Meter{T}"/>.</summary>
internal sealed class MeterStage<T>(string name) : GraphStage<FlowShape<T, T>>
{
    private readonly Inlet<T> _in = new($"{name}.in");
    private readonly Outlet<T> _out = new($"{name}.out");

    public override FlowShape<T, T> Shape => new(_in, _out);

    protected override Attributes InitialAttributes => Attributes.CreateName($"bowire-meter-{name}");

    protected override GraphStageLogic CreateLogic(Attributes inheritedAttributes) => new Logic(this, name);

    private sealed class Logic : InGraphStageLogic, IOutHandler
    {
        private readonly MeterStage<T> _stage;
        private readonly string _name;
        private MeterState? _state;

        public Logic(MeterStage<T> stage, string name) : base(stage.Shape)
        {
            _stage = stage;
            _name = name;
            SetHandler(stage._in, this);
            SetHandler(stage._out, this);
        }

        public override void PreStart()
        {
            // Without an actor materializer there is no system to report to:
            // the meter then passes elements on and measures nothing.
            if (Materializer is not ActorMaterializer actors) return;
            // A stage starts inside its island's actor.
            var self = ActorCell.GetCurrentSelfOrNoSender();
            var island = self is null || self.IsNobody() ? null : self.Path.ToStringWithoutAddress();
            _state = MeterRegistry.For(actors.System).Register(_name, island);
        }

        public override void OnPush()
        {
            _state?.Received();
            Push(_stage._out, Grab(_stage._in));
        }

        public override void OnUpstreamFinish()
        {
            _state?.Ended(MeterPhases.Completed, null);
            CompleteStage();
        }

        public override void OnUpstreamFailure(Exception e)
        {
            _state?.Ended(MeterPhases.Failed, $"{e.GetType().Name}: {e.Message}");
            FailStage(e);
        }

        public void OnPull()
        {
            _state?.Asked();
            Pull(_stage._in);
        }

        public void OnDownstreamFinish(Exception cause)
        {
            _state?.Ended(MeterPhases.Cancelled, cause is SubscriptionWithCancelException.NonFailureCancellation ? null : cause.Message);
            InternalOnDownstreamFinish(cause);
        }

        public override void PostStop() => _state?.Stopped();
    }
}

/// <summary>
/// What one meter has seen. Written by its stage only, on the stage's
/// thread; read by the <c>Streams</c> service from others, so each number is
/// a single field read whole.
/// </summary>
internal sealed class MeterState(MeterRegistry registry, long id, string name, string? island, DateTime started)
{
    // Which wait is open: 0 none, 1 on input (asked upstream), 2 on demand (passed an element on).
    private const int None = 0, OnInput = 1, OnDemand = 2;

    private long _elements;
    private long _inputTicks;
    private long _demandTicks;
    private long _waitSince = Stopwatch.GetTimestamp();
    private int _waiting = OnDemand;
    private int _ended;

    public long Id { get; } = id;
    public string Name { get; } = name;
    public string? Island { get; } = island;
    public DateTime Started { get; } = started;
    public string Phase { get; private set; } = MeterPhases.Running;

    public long Elements => Interlocked.Read(ref _elements);

    /// <summary>Downstream asked: the wait on demand ends, the one on input begins.</summary>
    public void Asked() => Switch(OnInput);

    /// <summary>An element came: the wait on input ends, the one on demand begins.</summary>
    public void Received()
    {
        Interlocked.Increment(ref _elements);
        Switch(OnDemand);
    }

    private void Switch(int next)
    {
        var now = Stopwatch.GetTimestamp();
        Close(now);
        Volatile.Write(ref _waitSince, now);
        Volatile.Write(ref _waiting, next);
    }

    private void Close(long now)
    {
        var waited = now - Volatile.Read(ref _waitSince);
        switch (Volatile.Read(ref _waiting))
        {
            case OnInput: Interlocked.Add(ref _inputTicks, waited); break;
            case OnDemand: Interlocked.Add(ref _demandTicks, waited); break;
        }
    }

    /// <summary>The time spent waiting so far, on input and on demand, the open wait included.</summary>
    public (TimeSpan OnInput, TimeSpan OnDemand) Waited()
    {
        var input = Interlocked.Read(ref _inputTicks);
        var demand = Interlocked.Read(ref _demandTicks);
        var open = Stopwatch.GetTimestamp() - Volatile.Read(ref _waitSince);
        switch (Volatile.Read(ref _waiting))
        {
            case OnInput: input += open; break;
            case OnDemand: demand += open; break;
        }
        return (Stopwatch.GetElapsedTime(0, input), Stopwatch.GetElapsedTime(0, demand));
    }

    public void Ended(string phase, string? reason)
    {
        if (Interlocked.Exchange(ref _ended, 1) != 0) return;
        Close(Stopwatch.GetTimestamp());
        Volatile.Write(ref _waiting, None);
        Phase = phase;
        registry.Publish(new MeterEvent(DateTime.UtcNow, Id, Name, Island, phase, Elements, reason));
    }

    // The stage stopped: when it had not said why, its stream was torn down
    // (an abort, a materializer shut down).
    public void Stopped()
    {
        Ended(MeterPhases.Stopped, null);
        registry.Remove(this);
    }
}

/// <summary>The phases of a meter, as <see cref="MeterEvent"/> reports them.</summary>
public static class MeterPhases
{
    /// <summary>The meter's stream was materialized and runs.</summary>
    public const string Running = "running";

    /// <summary>Upstream completed.</summary>
    public const string Completed = "completed";

    /// <summary>Upstream failed.</summary>
    public const string Failed = "failed";

    /// <summary>Downstream cancelled.</summary>
    public const string Cancelled = "cancelled";

    /// <summary>The stream was torn down without either, e.g. aborted or its materializer shut down.</summary>
    public const string Stopped = "stopped";
}
