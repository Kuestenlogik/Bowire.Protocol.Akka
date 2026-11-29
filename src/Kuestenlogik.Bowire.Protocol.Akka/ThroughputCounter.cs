// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Text.Json.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// Messages per actor path, counted at the tap itself (#29), and how long
/// they waited and took (#103).
/// </summary>
/// <remarks>
/// <para>
/// Counting happens in <see cref="BowireAkkaExtension.Publish"/>, not by
/// reading the tap stream: that stream is a bounded channel that drops the
/// oldest entries when a reader falls behind, so a counter fed from it would
/// undercount exactly when the numbers matter — under load. Here every
/// enqueue a tap sees is one increment, whether or not anybody reads the
/// messages.
/// </para>
/// <para>
/// A counter exists only while somebody watches the throughput. With none
/// registered the tap costs what it did before: one check per enqueue.
/// </para>
/// </remarks>
public sealed class ThroughputCounter
{
    /// <summary>How many timings per actor and interval the p95 is taken from; beyond that a fair sample of them.</summary>
    internal const int MaxSamples = 4096;

    // A boxed long per path so the hot path is one dictionary lookup and an
    // Interlocked.Increment, not an AddOrUpdate allocating a closure.
    private sealed class Cell
    {
        public long Value;
        public readonly Timings Timings = new();
    }

    // One actor's timings in the current interval. Its own messages are
    // handled one at a time, so the lock only ever meets the drain.
    private sealed class Timings
    {
        private readonly object _lock = new();
        private long _count;
        private double _waitSum, _processingSum;
        private readonly List<double> _wait = [];
        private readonly List<double> _processing = [];

        public void Record(double waitMs, double processingMs)
        {
            lock (_lock)
            {
                _count++;
                _waitSum += waitMs;
                _processingSum += processingMs;
                if (_wait.Count < MaxSamples)
                {
                    _wait.Add(waitMs);
                    _processing.Add(processingMs);
                }
                else
                {
                    // Reservoir sampling: every timing of the interval has the
                    // same chance to be in the sample the p95 is read from.
                    var slot = (long)(NextRandom() % (ulong)_count);
                    if (slot < MaxSamples)
                    {
                        _wait[(int)slot] = waitMs;
                        _processing[(int)slot] = processingMs;
                    }
                }
            }
        }

        public (long Count, double WaitAvg, double WaitP95, double ProcessingAvg, double ProcessingP95)? Drain()
        {
            lock (_lock)
            {
                if (_count == 0) return null;
                var result = (_count, _waitSum / _count, P95(_wait), _processingSum / _count, P95(_processing));
                _count = 0;
                _waitSum = _processingSum = 0;
                _wait.Clear();
                _processing.Clear();
                return result;
            }
        }

        // xorshift64: which timings a sample keeps needs to be fair, not
        // unpredictable, and this costs a few instructions under the lock.
        private ulong _state = (ulong)Environment.TickCount64 | 1;

        private ulong NextRandom()
        {
            _state ^= _state << 13;
            _state ^= _state >> 7;
            _state ^= _state << 17;
            return _state;
        }

        private static double P95(List<double> values)
        {
            values.Sort();
            return values[(int)Math.Ceiling(values.Count * 0.95) - 1];
        }
    }

    private readonly ConcurrentDictionary<string, Cell> _cells = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _totals = new(StringComparer.Ordinal);

    internal void Record(string path)
    {
        var cell = _cells.GetOrAdd(path, static _ => new Cell());
        Interlocked.Increment(ref cell.Value);
    }

    internal void RecordTiming(string path, double waitMs, double processingMs) =>
        _cells.GetOrAdd(path, static _ => new Cell()).Timings.Record(waitMs, processingMs);

    /// <summary>
    /// The counts since the previous call, per actor path, and the running
    /// total since the counter was started. Called by one reader at a time.
    /// </summary>
    public IReadOnlyList<(string Path, long Messages, long Total)> Drain() =>
        [.. DrainWithTimings().Select(a => (a.Path, a.Messages, a.Total))];

    /// <summary>
    /// As <see cref="Drain"/>, with each actor's timings of the interval:
    /// average and p95 of the wait and of the handling, where messages were
    /// handled in it. An actor that only handled messages, working off its
    /// backlog without new ones arriving, is listed too.
    /// </summary>
    internal IReadOnlyList<ActorThroughput> DrainWithTimings(double seconds = 0)
    {
        var result = new List<ActorThroughput>();
        foreach (var (path, cell) in _cells)
        {
            // Take the count and reset it in one step: an increment racing
            // this lands before (counted now) or after (counted next time) —
            // never lost, never counted twice.
            var n = Interlocked.Exchange(ref cell.Value, 0);
            var timings = cell.Timings.Drain();
            if (n == 0 && timings is null) continue;
            var total = (_totals.TryGetValue(path, out var t) ? t : 0) + n;
            _totals[path] = total;
            var actor = new ActorThroughput(path, n, seconds > 0 ? n / seconds : 0, total);
            if (timings is { } x)
            {
                actor = actor with
                {
                    Handled = x.Count,
                    WaitAvgMs = x.WaitAvg,
                    WaitP95Ms = x.WaitP95,
                    ProcessingAvgMs = x.ProcessingAvg,
                    ProcessingP95Ms = x.ProcessingP95,
                };
            }
            result.Add(actor);
        }
        return result;
    }
}

/// <summary>One actor's throughput over one interval.</summary>
/// <param name="Path">Absolute actor path (the dead-letter path for dead letters).</param>
/// <param name="Messages">Messages enqueued during the interval.</param>
/// <param name="PerSecond">Messages per second over the interval.</param>
/// <param name="Total">Messages since the throughput view was opened.</param>
public sealed record ActorThroughput(string Path, long Messages, double PerSecond, long Total)
{
    /// <summary>Messages its actor handled in the interval (#103); null when it handled none the tap timed.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public long? Handled { get; init; }

    /// <summary>Average time a handled message waited in the mailbox, enqueue to dequeue.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? WaitAvgMs { get; init; }

    /// <summary>95th percentile of that wait.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? WaitP95Ms { get; init; }

    /// <summary>Average time the actor took per message, dequeue to the mailbox asking for the next.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? ProcessingAvgMs { get; init; }

    /// <summary>95th percentile of that.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? ProcessingP95Ms { get; init; }
}

/// <summary>One tick of the throughput stream.</summary>
/// <param name="Timestamp">UTC end of the interval.</param>
/// <param name="IntervalSeconds">Measured length of the interval.</param>
/// <param name="Actors">The actors that received messages in it, busiest first.</param>
public sealed record ThroughputSnapshot(DateTime Timestamp, double IntervalSeconds, IReadOnlyList<ActorThroughput> Actors);
