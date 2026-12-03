// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// #139 — the plugin's streams as subscriptions for a flow's stream
/// expectations (Bowire's <see cref="IBowireStreamSubscriber"/>). The actor
/// tap, lifecycle events and the log register their reader with the actor
/// system before <see cref="Open"/> returns: the mailbox tap under its lock,
/// the event-stream listeners through <c>EventStream.Subscribe</c>, both
/// synchronous. So a message told after the subscribe returned is in the
/// frames. Every other stream (sampled snapshots, a contributed package's
/// streams) is read through <c>InvokeStreamAsync</c>, started at once.
/// </summary>
internal static class AkkaStreamSubscriptions
{
    internal static IBowireStreamSubscription Open(
        ExtendedActorSystem system, BowireAkkaExtension extension, string service, string method, List<string> jsonMessages,
        Func<CancellationToken, IAsyncEnumerable<string>> fallback)
    {
        if (string.Equals(service, BowireAkkaProtocol.TapServiceName, StringComparison.Ordinal)
            && string.Equals(method, BowireAkkaProtocol.MonitorMethodName, StringComparison.Ordinal))
        {
            if (BowireAkkaProtocol.OtherNodesOnly(system, jsonMessages) is { } elsewhere)
                return new Registered(_ => Once(elsewhere), () => { });
            var reader = extension.Subscribe(BowireAkkaProtocol.ReadMonitorRequest(jsonMessages),
                BowireAkkaProtocol.ReadPayloadFormat(jsonMessages), BowireAkkaProtocol.ReadTimings(jsonMessages), out var token);
            return new Registered(ct => Read(reader, m => JsonSerializer.Serialize(m, TapJson.Default.TappedMessage), ct),
                () => extension.Unsubscribe(token));
        }

        if (LifecycleMethods.IsLifecycle(service) && string.Equals(method, LifecycleMethods.EventsMethodName, StringComparison.Ordinal))
        {
            var reader = extension.Lifecycle.Subscribe(LifecycleMethods.ReadRequest(jsonMessages).Filter, out var token);
            if (reader is null)
                return new Registered(_ => Once(BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, LifecycleTracker.UnavailableReason)), () => { });
            return new Registered(ct => Read(reader, e => JsonSerializer.Serialize(e, LifecycleJson.Default.LifecycleEvent), ct),
                () => extension.Lifecycle.Unsubscribe(token));
        }

        if (LogMethods.IsLog(service) && string.Equals(method, LogMethods.EventsMethodName, StringComparison.Ordinal))
        {
            var reader = extension.Log.Subscribe(LogMethods.ReadRequest(jsonMessages), out var token);
            return new Registered(ct => Read(reader, e => JsonSerializer.Serialize(e, LogJson.Default.LogEntry), ct),
                () => extension.Log.Unsubscribe(token));
        }

        return new PumpedSubscription(fallback);
    }

    /// <summary>A stream read through <c>InvokeStreamAsync</c>, started at once.</summary>
    internal static IBowireStreamSubscription Pumped(Func<CancellationToken, IAsyncEnumerable<string>> stream) =>
        new PumpedSubscription(stream);

    private static async IAsyncEnumerable<string> Read<T>(ChannelReader<T> reader, Func<T, string> frame,
        [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var item in reader.ReadAllAsync(ct).ConfigureAwait(false))
            yield return frame(item);
    }

    private static async IAsyncEnumerable<string> Once(string frame)
    {
        await Task.CompletedTask.ConfigureAwait(false);
        yield return frame;
    }

    /// <summary>A reader registered before the subscribe returned; disposing unregisters it, which completes its channel.</summary>
    private sealed class Registered(Func<CancellationToken, IAsyncEnumerable<string>> frames, Action end) : IBowireStreamSubscription
    {
        private int _ended;

        public IAsyncEnumerable<string> ReadFramesAsync(CancellationToken ct = default) => frames(ct);

        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _ended, 1) == 0) end();
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>
    /// A stream read through <c>InvokeStreamAsync</c>: the pump starts now, so
    /// the stream's own setup runs before the subscribe returns as far as it
    /// runs without waiting. An error ends the frames with that error.
    /// </summary>
    private sealed class PumpedSubscription : IBowireStreamSubscription
    {
        private readonly CancellationTokenSource _life = new();
        private readonly Channel<string> _frames = Channel.CreateBounded<string>(new BoundedChannelOptions(1024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
            SingleWriter = true,
        });
        private readonly Task _pump;

        public PumpedSubscription(Func<CancellationToken, IAsyncEnumerable<string>> stream) => _pump = PumpAsync(stream(_life.Token));

        private async Task PumpAsync(IAsyncEnumerable<string> stream)
        {
            try
            {
                await foreach (var frame in stream.ConfigureAwait(false))
                    _frames.Writer.TryWrite(frame);
                _frames.Writer.TryComplete();
            }
            catch (OperationCanceledException) when (_life.IsCancellationRequested)
            {
                _frames.Writer.TryComplete();
            }
            catch (Exception ex)
            {
                _frames.Writer.TryComplete(ex);
            }
        }

        public IAsyncEnumerable<string> ReadFramesAsync(CancellationToken ct = default) => _frames.Reader.ReadAllAsync(ct);

        public async ValueTask DisposeAsync()
        {
            await _life.CancelAsync().ConfigureAwait(false);
            await _pump.ConfigureAwait(false);
            _life.Dispose();
        }
    }
}
