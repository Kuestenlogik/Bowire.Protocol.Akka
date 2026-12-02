// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// #118 — what would happen to the tapped messages on the wire. Inside one
/// process Akka never serializes, so a type that cannot cross the network, or
/// crosses it with a serializer nobody chose, shows only in a cluster. While a
/// <c>Serialization/Report</c> stream is open, the tap hands this sampler the
/// first messages of each type and then every n-th; it serializes them with
/// the serializer Akka binds to the type, reads them back, and keeps sizes and
/// failures per type.
/// </summary>
/// <remarks>
/// <para>
/// Offering a message costs a counter per type and, for a sampled one, a write
/// to a bounded queue; serializing happens on the stream's own task, never in
/// the sender's <c>Tell</c>. A full queue drops the sample. Nothing exists
/// while nobody reads a report.
/// </para>
/// <para>
/// A message is read after the sender let go of it, which Akka's rule of
/// immutable messages makes safe; a type that breaks the rule may show a
/// later state.
/// </para>
/// </remarks>
internal sealed class SerializationSampler
{
    /// <summary>How many distinct types are followed; a further one is not.</summary>
    internal const int MaxTypes = 1000;

    private const int QueueSize = 256;

    private readonly ExtendedActorSystem _system;
    private readonly int _first;
    private readonly int _every;
    private readonly ConcurrentDictionary<Type, TypeStats> _types = new();
    private readonly Channel<object> _queue = Channel.CreateBounded<object>(
        new BoundedChannelOptions(QueueSize) { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = true });

    internal SerializationSampler(ExtendedActorSystem system, int first, int every)
    {
        _system = system;
        _first = first;
        _every = every;
    }

    internal ChannelReader<object> Samples => _queue.Reader;

    /// <summary>A tapped message: counted, and queued when it is one to sample.</summary>
    internal void Offer(object message)
    {
        var type = message.GetType();
        if (!_types.TryGetValue(type, out var stats))
        {
            if (_types.Count >= MaxTypes) return;
            stats = _types.GetOrAdd(type, _ => new TypeStats());
        }
        var seen = Interlocked.Increment(ref stats.Seen);
        if (seen <= _first || (_every > 0 && seen % _every == 0)) _queue.Writer.TryWrite(message);
    }

    /// <summary>Serialize one sample and read it back; called from the stream's task only.</summary>
    internal void Sample(object message)
    {
        var stats = _types.GetOrAdd(message.GetType(), _ => new TypeStats());
        Serializer? serializer = null;
        try
        {
            serializer = _system.Serialization.FindSerializerFor(message);
            var bytes = serializer.ToBinary(message);
            var manifest = Serialization.ManifestFor(serializer, message);
            _ = _system.Serialization.Deserialize(bytes, serializer.Identifier, manifest);
            stats.Record(serializer, bytes.Length, error: null);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // The serializer's own words and, where it wraps one, the cause.
            var cause = ex.GetBaseException();
            stats.Record(serializer, size: null, error: cause == ex
                ? $"{ex.GetType().Name}: {ex.Message}"
                : $"{ex.GetType().Name}: {ex.Message} ({cause.GetType().Name}: {cause.Message})");
        }
    }

    /// <summary>The report as it stands: every type seen, those with findings first.</summary>
    internal SerializationReport Report(long? maximumFrameSize, double nearFraction)
    {
        var fallback = Try(() => _system.Serialization.FindSerializerForType(typeof(object)));
        var bound = BoundTypeNames(_system);
        var types = new List<SerializedType>();
        foreach (var (type, stats) in _types)
        {
            types.Add(stats.Describe(type, fallback, bound, maximumFrameSize, nearFraction));
        }
        return new SerializationReport(
            DateTime.UtcNow, maximumFrameSize,
            [.. types.OrderByDescending(t => t.Findings.Count).ThenBy(t => t.Type, StringComparer.Ordinal)]);
    }

    /// <summary>The configured maximum frame size of the remote transport, when the host has one.</summary>
    internal static long? MaximumFrameSize(ActorSystem system)
    {
        const string Path = "akka.remote.dot-netty.tcp.maximum-frame-size";
        try
        {
            return system.Settings.Config.HasPath(Path) ? system.Settings.Config.GetByteSize(Path) : null;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }

    // The type names the host binds a serializer to in HOCON, without their
    // assembly: a binding is matched by name, so nothing has to be loaded.
    private static HashSet<string> BoundTypeNames(ActorSystem system)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        try
        {
            var bindings = system.Settings.Config.GetConfig("akka.actor.serialization-bindings");
            if (bindings is null || bindings.IsEmpty) return names;
            foreach (var entry in bindings.AsEnumerable())
            {
                var name = entry.Key.Trim('"', ' ');
                var comma = name.IndexOf(',', StringComparison.Ordinal);
                names.Add((comma < 0 ? name : name[..comma]).Trim());
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // No bindings to read: every type counts as not bound on purpose.
        }
        names.Remove("System.Object");
        return names;
    }

    private static T? Try<T>(Func<T> f) where T : class
    {
        try { return f(); }
        catch (Exception ex) when (ex is not OutOfMemoryException) { return null; }
    }

    private sealed class TypeStats
    {
        public long Seen;
        private readonly object _gate = new();
        private Serializer? _serializer;
        private int _sampled;
        private int _failed;
        private string? _error;
        private long _bytes;
        private int _sized;
        private long _max;

        public void Record(Serializer? serializer, long? size, string? error)
        {
            lock (_gate)
            {
                _serializer ??= serializer;
                _sampled++;
                if (error is not null)
                {
                    _failed++;
                    _error = error;
                }
                if (size is { } s)
                {
                    _bytes += s;
                    _sized++;
                    _max = Math.Max(_max, s);
                }
            }
        }

        public SerializedType Describe(Type type, Serializer? fallback, HashSet<string> bound, long? frame, double nearFraction)
        {
            lock (_gate)
            {
                var name = type.FullName ?? type.Name;
                // Bound on purpose: a serializer other than the one System.Object
                // falls back to, or a binding naming the type or a base class.
                var onPurpose = _serializer is null
                    || (fallback is not null && _serializer.GetType() != fallback.GetType())
                    || BindsTypeOrBase(type, bound);
                List<string> findings = [];
                if (_failed > 0) findings.Add(SerializationFindings.Fails);
                if (_serializer is not null && !onPurpose) findings.Add(SerializationFindings.DefaultSerializer);
                if (frame is { } f && _sized > 0)
                {
                    if (_max > f) findings.Add(SerializationFindings.ExceedsFrameSize);
                    else if (_max >= f * nearFraction) findings.Add(SerializationFindings.NearFrameSize);
                }
                return new SerializedType(
                    Type: name,
                    Serializer: _serializer?.GetType().FullName,
                    BoundOnPurpose: onPurpose,
                    Seen: Interlocked.Read(ref Seen),
                    Sampled: _sampled,
                    Failed: _failed,
                    Error: _error,
                    AverageBytes: _sized > 0 ? _bytes / _sized : null,
                    MaxBytes: _sized > 0 ? _max : null,
                    Findings: findings);
            }
        }

        private static bool BindsTypeOrBase(Type type, HashSet<string> bound)
        {
            for (var t = type; t is not null && t != typeof(object); t = t.BaseType)
            {
                if (t.FullName is { } n && bound.Contains(n)) return true;
            }
            return false;
        }
    }
}

/// <summary>What the report flags for a type (#118).</summary>
public static class SerializationFindings
{
    /// <summary>A sample did not serialize, or did not read back.</summary>
    public const string Fails = "fails";

    /// <summary>The type goes out with the serializer <c>System.Object</c> falls back to; the host bound none for it.</summary>
    public const string DefaultSerializer = "default-serializer";

    /// <summary>The largest sample comes near the remote transport's maximum frame size.</summary>
    public const string NearFrameSize = "near-frame-size";

    /// <summary>The largest sample is above the maximum frame size: it would not be sent.</summary>
    public const string ExceedsFrameSize = "exceeds-frame-size";
}

/// <summary>One report of <c>Serialization/Report</c> (#118).</summary>
/// <param name="Timestamp">When it was taken.</param>
/// <param name="MaximumFrameSize">The remote transport's maximum frame size in bytes, when the host configures remoting.</param>
/// <param name="Types">Every message type seen since the stream opened, those with findings first.</param>
public sealed record SerializationReport(DateTime Timestamp, long? MaximumFrameSize, IReadOnlyList<SerializedType> Types);

/// <summary>One message type in a <see cref="SerializationReport"/>.</summary>
/// <param name="Type">Its full name.</param>
/// <param name="Serializer">The serializer Akka binds to it, once a sample was taken.</param>
/// <param name="BoundOnPurpose">Whether the host bound that serializer: another than the fallback, or a binding for the type or a base class.</param>
/// <param name="Seen">Messages of the type since the stream opened.</param>
/// <param name="Sampled">How many were serialized and read back.</param>
/// <param name="Failed">How many of those failed.</param>
/// <param name="Error">The last failure.</param>
/// <param name="AverageBytes">Average serialized size of the samples.</param>
/// <param name="MaxBytes">Largest serialized size of the samples.</param>
/// <param name="Findings">What is flagged: see <see cref="SerializationFindings"/>.</param>
public sealed record SerializedType(
    string Type,
    string? Serializer,
    bool BoundOnPurpose,
    long Seen,
    int Sampled,
    int Failed,
    string? Error,
    long? AverageBytes,
    long? MaxBytes,
    IReadOnlyList<string> Findings);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(SerializationReport))]
internal sealed partial class SerializationJson : JsonSerializerContext;
