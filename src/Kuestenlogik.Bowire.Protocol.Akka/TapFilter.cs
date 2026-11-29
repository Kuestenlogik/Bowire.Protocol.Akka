// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.RegularExpressions;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// Which tapped messages one subscriber wants (#31): by recipient path, by
/// message type, with or without dead letters.
/// </summary>
/// <remarks>
/// <para>
/// Patterns take <c>*</c> for any run of characters and match the whole
/// value. A path pattern matches the full path
/// (<c>akka://Harbor/user/dock-*</c>) or the path without its address
/// (<c>/user/dock-*</c>); a type pattern matches the full type name
/// (<c>Harbor.Messages.*</c>) or the simple one (<c>PortCall*</c>). Several
/// patterns of one kind are alternatives; the two kinds must both match. An
/// empty list places no restriction.
/// </para>
/// <para>
/// The filter runs in <see cref="BowireAkkaExtension.Publish"/>, before the
/// subscriber's channel: what it rejects never takes a slot there, so a
/// narrow filter also keeps the drop-oldest channel from losing the messages
/// that were asked for.
/// </para>
/// </remarks>
public sealed class TapFilter
{
    private readonly Regex[] _paths;
    private readonly Regex[] _types;

    /// <summary>Messages only for actors matching one of these; empty for any.</summary>
    public IReadOnlyList<string> Paths { get; }

    /// <summary>Messages only of a type matching one of these; empty for any.</summary>
    public IReadOnlyList<string> MessageTypes { get; }

    /// <summary>Whether dead letters come through (they still have to match the patterns).</summary>
    public bool IncludeDeadLetters { get; }

    /// <summary>Build a filter; blank patterns are ignored.</summary>
    public TapFilter(IEnumerable<string>? paths = null, IEnumerable<string>? messageTypes = null, bool includeDeadLetters = true)
    {
        Paths = Patterns.Clean(paths);
        MessageTypes = Patterns.Clean(messageTypes);
        IncludeDeadLetters = includeDeadLetters;
        _paths = [.. Paths.Select(Patterns.Compile)];
        _types = [.. MessageTypes.Select(Patterns.Compile)];
    }

    /// <summary>True when the filter lets everything through.</summary>
    public bool IsEmpty => _paths.Length == 0 && _types.Length == 0 && IncludeDeadLetters;

    /// <summary>Whether <paramref name="message"/> passes.</summary>
    public bool Matches(TappedMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (message.IsDeadLetter && !IncludeDeadLetters) return false;
        // A dead letter's recipient is the dead-letter actor; the actor it was
        // meant for is not in the envelope. So a path pattern keeps dead
        // letters out unless it names the dead-letter path itself.
        return Patterns.MatchesPath(_paths, message.Recipient) && Patterns.MatchesType(_types, message.MessageType);
    }
}
