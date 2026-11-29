// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using global::Akka.Actor;
using global::Akka.Event;

namespace Kuestenlogik.Bowire.Protocol.Akka.Sample.Actors;

#pragma warning disable CA1812 // Akka instantiates actors via reflection
internal sealed class CraneActor : UntypedActor, IWithTimers
{
    public static Props Build() => Props.Create(() => new CraneActor());

    /// <summary>Every this many lifts the crane jams, and its supervisor restarts it: Lifecycle → Events shows each one.</summary>
    private const int LiftsUntilJam = 5;

    public ITimerScheduler Timers { get; set; } = null!;
    private readonly ILoggingAdapter _log = Context.GetLogger();
    // Counted since the last restart: a fresh crane starts at zero.
    private int _lifts;

    protected override void OnReceive(object message)
    {
        switch (message)
        {
            case StartUnload su:
                if (++_lifts == LiftsUntilJam)
                    throw new InvalidOperationException($"Crane jammed lifting cargo from {su.ShipId}");
                _log.Info("Crane lifting cargo from {0}", su.ShipId);
                // Schedule UnloadComplete back to the dock after a fake
                // 800 ms lift. Sending to Sender keeps the call chain
                // visible in the tap stream.
                var dock = Sender;
                Timers.StartSingleTimer(
                    key: $"unload-{su.ShipId}",
                    msg: new TimedCompletion(su.ShipId, dock),
                    timeout: TimeSpan.FromMilliseconds(800));
                break;
            case TimedCompletion tc:
                tc.Dock.Tell(new UnloadComplete(tc.ShipId), Self);
                break;
        }
    }

    private sealed record TimedCompletion(int ShipId, IActorRef Dock);
}
#pragma warning restore CA1812
