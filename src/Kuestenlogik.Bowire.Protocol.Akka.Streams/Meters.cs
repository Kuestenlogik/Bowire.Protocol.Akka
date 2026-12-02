// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>What the meters of a system have seen (#107): totals a page at a time, rates per interval, and their streams' ends.</summary>
internal static class Meters
{
    private static bool Wanted(Regex[] names, string name)
    {
        if (names.Length == 0) return true;
        try { return names.Any(n => n.IsMatch(name)); }
        catch (RegexMatchTimeoutException) { return false; }
    }

    /// <summary>One page of running meters, in the order they started, after the token: the id of the last meter on the previous page.</summary>
    internal static MeterPage Page(ExtendedActorSystem system, StreamsRequest request)
    {
        var names = request.Names.Select(Patterns.Compile).ToArray();
        long? after = long.TryParse(request.PageToken, NumberStyles.None, CultureInfo.InvariantCulture, out var a) ? a : null;
        var page = MeterRegistry.For(system).Running()
            .Where(m => after is null || m.Id > after)
            .Where(m => Wanted(names, m.Name))
            .Take(request.PageSize + 1)
            .Select(m =>
            {
                var (input, demand) = m.Waited();
                return new MeterInfo(m.Id, m.Name, m.Island, m.Started, m.Elements, input.TotalMilliseconds, demand.TotalMilliseconds);
            })
            .ToList();
        var more = page.Count > request.PageSize;
        if (more) page.RemoveAt(page.Count - 1);
        return new MeterPage(page, more ? page[^1].Id.ToString(CultureInfo.InvariantCulture) : null);
    }

    /// <summary>A report per interval: each meter's rate and how its time split between waiting on input and on demand.</summary>
    internal static async IAsyncEnumerable<MeterRates> RatesAsync(ExtendedActorSystem system, StreamsRequest request, [EnumeratorCancellation] CancellationToken ct)
    {
        var registry = MeterRegistry.For(system);
        var names = request.Names.Select(Patterns.Compile).ToArray();
        var interval = TimeSpan.FromMilliseconds(request.IntervalMs);
        // What each meter had at the last report; a meter new since then starts from nothing.
        var last = new Dictionary<long, (long Elements, TimeSpan Input, TimeSpan Demand)>();
        var lastAt = System.Diagnostics.Stopwatch.GetTimestamp();
        foreach (var m in registry.Running()) last[m.Id] = (m.Elements, m.Waited().OnInput, m.Waited().OnDemand);
        using var timer = new PeriodicTimer(interval);
        while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
        {
            var now = System.Diagnostics.Stopwatch.GetTimestamp();
            var span = System.Diagnostics.Stopwatch.GetElapsedTime(lastAt, now);
            lastAt = now;
            var rates = new List<MeterRate>();
            var seen = new Dictionary<long, (long, TimeSpan, TimeSpan)>();
            foreach (var m in registry.Running())
            {
                var elements = m.Elements;
                var (input, demand) = m.Waited();
                seen[m.Id] = (elements, input, demand);
                if (!Wanted(names, m.Name)) continue;
                var (e0, i0, d0) = last.TryGetValue(m.Id, out var before) ? before : (0L, TimeSpan.Zero, TimeSpan.Zero);
                rates.Add(new MeterRate(
                    Id: m.Id,
                    Name: m.Name,
                    Island: m.Island,
                    ElementsPerSecond: (elements - e0) / span.TotalSeconds,
                    Elements: elements,
                    WaitingOnInput: Share(input - i0, span),
                    WaitingOnDemand: Share(demand - d0, span)));
            }
            last = seen;
            yield return new MeterRates(DateTime.UtcNow, rates);
        }
    }

    private static double Share(TimeSpan part, TimeSpan whole) =>
        whole <= TimeSpan.Zero ? 0 : Math.Clamp(part / whole, 0, 1);

    /// <summary>The meters' streams starting, completing, failing, being cancelled or torn down, from now on.</summary>
    internal static async IAsyncEnumerable<MeterEvent> EventsAsync(ExtendedActorSystem system, StreamsRequest request, [EnumeratorCancellation] CancellationToken ct)
    {
        var registry = MeterRegistry.For(system);
        var names = request.Names.Select(Patterns.Compile).ToArray();
        var reader = registry.Subscribe();
        try
        {
            await foreach (var e in reader.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                if (Wanted(names, e.Name)) yield return e;
            }
        }
        finally
        {
            registry.Unsubscribe(reader);
        }
    }
}
