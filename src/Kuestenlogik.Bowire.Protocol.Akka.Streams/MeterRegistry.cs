// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Threading.Channels;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>
/// The meters of one actor system (#107): every running
/// <see cref="BowireStreams.Meter{T}"/>, and the readers of their events.
/// </summary>
internal sealed class MeterRegistry : IExtension
{
    private readonly ConcurrentDictionary<long, MeterState> _meters = new();
    private readonly object _lock = new();
    private volatile Channel<MeterEvent>[] _readers = [];
    private long _sequence;

    internal static MeterRegistry For(ActorSystem system) => MeterRegistryProvider.Instance.Apply(system);

    internal MeterState Register(string name, string? island)
    {
        var state = new MeterState(this, Interlocked.Increment(ref _sequence), name, island, DateTime.UtcNow);
        _meters[state.Id] = state;
        Publish(new MeterEvent(state.Started, state.Id, name, island, MeterPhases.Running, 0, null));
        return state;
    }

    internal void Remove(MeterState state) => _meters.TryRemove(state.Id, out _);

    /// <summary>The running meters, in the order they started.</summary>
    internal IEnumerable<MeterState> Running() => _meters.Values.OrderBy(m => m.Id);

    internal void Publish(MeterEvent e)
    {
        foreach (var reader in _readers) reader.Writer.TryWrite(e);
    }

    /// <summary>A reader of the meters' events from now on; pass it to <see cref="Unsubscribe"/> when done.</summary>
    internal Channel<MeterEvent> Subscribe()
    {
        var channel = Channel.CreateBounded<MeterEvent>(new BoundedChannelOptions(1024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
        });
        lock (_lock) _readers = [.. _readers, channel];
        return channel;
    }

    internal void Unsubscribe(Channel<MeterEvent> channel)
    {
        lock (_lock) _readers = [.. _readers.Where(r => r != channel)];
        channel.Writer.TryComplete();
    }
}

internal sealed class MeterRegistryProvider : ExtensionIdProvider<MeterRegistry>
{
    public static readonly MeterRegistryProvider Instance = new();

    public override MeterRegistry CreateExtension(ExtendedActorSystem system) => new();
}
