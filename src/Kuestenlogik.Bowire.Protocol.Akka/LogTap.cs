// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Event;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>One log event of the actor system (#102), as <c>Log/Events</c> streams it.</summary>
/// <param name="Level"><c>Debug</c>, <c>Info</c>, <c>Warning</c> or <c>Error</c>.</param>
/// <param name="Source">Who logged it: an actor's path, or what a non-actor logger named itself.</param>
/// <param name="LogClass">The type that logged it, where Akka knows it.</param>
/// <param name="Path">The actor's path when the source is one; null otherwise.</param>
/// <param name="Message">The message, formatted.</param>
/// <param name="Timestamp">UTC time the event was logged.</param>
/// <param name="Thread">The managed thread id it was logged on.</param>
/// <param name="Exception">The exception logged with it, where there is one.</param>
public sealed record LogEntry(
    string Level,
    string Source,
    string? LogClass,
    string? Path,
    string Message,
    DateTime Timestamp,
    int Thread,
    ActorFailure? Exception = null);

/// <summary>
/// Which log events one reader wants (#102): from a level up, by source and by
/// actor path, with the tap's patterns (see <see cref="Patterns"/>).
/// </summary>
public sealed class LogFilter
{
    private readonly Regex[] _sources;
    private readonly Regex[] _paths;

    /// <summary>The lowest level let through.</summary>
    public LogLevel MinLevel { get; }

    /// <summary>Only events whose source or logging type matches one of these; empty for any.</summary>
    public IReadOnlyList<string> Sources { get; }

    /// <summary>Only events from an actor whose path matches one of these; empty for any, and with any, no event from outside an actor.</summary>
    public IReadOnlyList<string> Paths { get; }

    /// <summary>Build a filter; blank patterns are ignored.</summary>
    public LogFilter(LogLevel minLevel = LogLevel.DebugLevel, IEnumerable<string>? sources = null, IEnumerable<string>? paths = null)
    {
        MinLevel = minLevel;
        Sources = Patterns.Clean(sources);
        Paths = Patterns.Clean(paths);
        _sources = [.. Sources.Select(Patterns.Compile)];
        _paths = [.. Paths.Select(Patterns.Compile)];
    }

    /// <summary>True when the filter lets everything through.</summary>
    public bool IsEmpty => MinLevel == LogLevel.DebugLevel && _sources.Length == 0 && _paths.Length == 0;

    /// <summary>Whether <paramref name="entry"/> passes.</summary>
    public bool Matches(LogEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);
        if (LogTap.LevelOf(entry.Level) < MinLevel) return false;
        try
        {
            if (_sources.Length > 0
                && !Patterns.MatchesPath(_sources, entry.Source)
                && !(entry.LogClass is { } type && Patterns.MatchesType(_sources, type)))
                return false;
            return _paths.Length == 0 || (entry.Path is { } path && Patterns.MatchesPath(_paths, path));
        }
        catch (RegexMatchTimeoutException)
        {
            return false;
        }
    }
}

/// <summary>
/// The actor system's own log events (#102), read off its event stream while
/// somebody watches.
/// </summary>
/// <remarks>
/// The plugin never changes the system's log configuration: what the stream
/// shows is what the system logs, so a Debug event appears only where the
/// host's <c>akka.loglevel</c> lets Akka publish it. Each reader gets a
/// bounded, drop-oldest buffer, so a chatty system cannot be slowed by a slow
/// reader; the filter runs before it, so what it keeps out takes no place.
/// </remarks>
public sealed class LogTap
{
    private readonly ExtendedActorSystem _system;
    private readonly object _lock = new();
    private readonly List<Subscriber> _subscribers = [];
    private EventStreamListener? _listener;

    private sealed record Subscriber(Channel<LogEntry> Channel, LogFilter? Filter);

    internal LogTap(ExtendedActorSystem system) => _system = system;

    /// <summary>The lowest level the actor system publishes, from its own configuration.</summary>
    public LogLevel SystemLevel => _system.EventStream.LogLevel;

    /// <summary>
    /// A fresh reader of the log events from now on; they are subscribed when
    /// the call returns. Pass the token to <see cref="Unsubscribe"/> when done.
    /// </summary>
    public ChannelReader<LogEntry> Subscribe(LogFilter? filter, out object token)
    {
        var channel = Channel.CreateBounded<LogEntry>(new BoundedChannelOptions(capacity: 1024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
            SingleWriter = true,
        });
        var subscriber = new Subscriber(channel, filter is { IsEmpty: false } ? filter : null);
        lock (_lock)
        {
            _listener ??= EventStreamListener.Spawn(_system, "bowire-log-listener", Handle);
            _subscribers.Add(subscriber);
            if (_subscribers.Count == 1) _listener.Subscribe(typeof(LogEvent));
        }
        token = subscriber;
        return channel.Reader;
    }

    /// <summary>Tear-down counterpart to <see cref="Subscribe"/>; the last reader gone, nothing is subscribed.</summary>
    public void Unsubscribe(object token)
    {
        if (token is not Subscriber subscriber) return;
        lock (_lock)
        {
            if (!_subscribers.Remove(subscriber)) return;
            if (_subscribers.Count == 0) _listener?.Unsubscribe(typeof(LogEvent));
        }
        subscriber.Channel.Writer.TryComplete();
    }

    private void Handle(object message)
    {
        if (message is not LogEvent log) return;
        Subscriber[] subscribers;
        lock (_lock)
        {
            if (_subscribers.Count == 0) return;
            subscribers = [.. _subscribers];
        }
        var entry = Entry(log);
        foreach (var subscriber in subscribers)
        {
            if (subscriber.Filter is { } filter && !filter.Matches(entry)) continue;
            subscriber.Channel.Writer.TryWrite(entry);
        }
    }

    private static LogEntry Entry(LogEvent log)
    {
        string message;
        // Somebody else's message object: a ToString that throws shows as its type.
        try { message = log.Message?.ToString() ?? string.Empty; }
        catch (Exception ex) when (ex is not OutOfMemoryException) { message = $"<{ex.GetType().Name} formatting the message>"; }
        var source = log.LogSource ?? string.Empty;
        return new LogEntry(
            Level: NameOf(log.LogLevel()),
            Source: source,
            LogClass: log.LogClass?.FullName,
            Path: ActorPath.TryParse(source, out _) ? source : null,
            Message: message,
            Timestamp: log.Timestamp,
            Thread: log.Thread?.ManagedThreadId ?? 0,
            Exception: log.Cause is { } cause ? ActorFailure.Of(cause) : null);
    }

    /// <summary>The name a level goes by in a request and an entry.</summary>
    internal static string NameOf(LogLevel level) => level switch
    {
        LogLevel.DebugLevel => "Debug",
        LogLevel.InfoLevel => "Info",
        LogLevel.WarningLevel => "Warning",
        _ => "Error",
    };

    /// <summary>The level a name stands for, either way of writing it; null for none.</summary>
    internal static LogLevel? Parse(string? name) => name?.Trim().ToUpperInvariant() switch
    {
        "DEBUG" or "DEBUGLEVEL" => LogLevel.DebugLevel,
        "INFO" or "INFOLEVEL" => LogLevel.InfoLevel,
        "WARNING" or "WARN" or "WARNINGLEVEL" => LogLevel.WarningLevel,
        "ERROR" or "ERRORLEVEL" => LogLevel.ErrorLevel,
        _ => null,
    };

    internal static LogLevel LevelOf(string name) => Parse(name) ?? LogLevel.ErrorLevel;
}

/// <summary>The log entries, written without reflection.</summary>
[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(LogEntry))]
internal sealed partial class LogJson : JsonSerializerContext;
