// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text;

namespace Kuestenlogik.Bowire.Protocol.Akka.Hosting;

/// <summary>
/// The HOCON that <see cref="BowireAkkaOptions"/> stand for (#162): exactly
/// what the README asks a host to write by hand, so that code, configuration
/// and HOCON give the actor system the same settings and the plugin reads them
/// in one place.
/// </summary>
internal static class BowireAkkaHocon
{
    /// <summary>The tap mailbox type as HOCON names it: full name and assembly.</summary>
    internal static readonly string TapMailboxType =
        $"{typeof(BowireTapMailbox).FullName}, {typeof(BowireTapMailbox).Assembly.GetName().Name}";

    internal static string For(BowireAkkaOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var hocon = new StringBuilder();

        // The named tap mailbox is always there, so an actor can ask for it
        // with Props.WithMailbox("akka.actor.bowire-tap").
        hocon.Append("akka.actor.bowire-tap.mailbox-type = ").Append(Quote(TapMailboxType)).Append('\n');

        if (options.TapAllActors)
        {
            hocon.Append("akka.actor.default-mailbox.mailbox-type = ").Append(Quote(TapMailboxType)).Append('\n');
            // An actor with a stash asks for a deque; without this mapping
            // Akka would give it a mailbox of its own, untapped.
            hocon.Append("akka.actor.mailbox.requirements {\n  ")
                .Append(Quote("Akka.Dispatch.IUnboundedDequeBasedMessageQueueSemantics"))
                .Append(" = akka.actor.bowire-tap\n}\n");
        }

        var types = MessageTypeNames(options.Tell);
        if (options.Tell.Paths.Count > 0 && types.Count > 0)
        {
            hocon.Append("bowire.akka.tell {\n  paths = ").Append(List(options.Tell.Paths))
                .Append("\n  message-types = ").Append(List(types)).Append("\n}\n");
        }
        return hocon.ToString();
    }

    /// <summary>The names listed in <c>message-types</c>: the named ones, then each registered type not already named.</summary>
    internal static List<string> MessageTypeNames(BowireAkkaTellOptions tell)
    {
        var names = tell.MessageTypes.Where(n => !string.IsNullOrWhiteSpace(n)).Select(n => n.Trim()).ToList();
        foreach (var info in tell.Types)
        {
            var name = $"{info.Type.FullName}, {info.Type.Assembly.GetName().Name}";
            var fullName = info.Type.FullName;
            if (!names.Any(n => string.Equals(n, fullName, StringComparison.Ordinal)
                    || n.StartsWith(fullName + ",", StringComparison.Ordinal)))
                names.Add(name);
        }
        return names;
    }

    private static string List(IEnumerable<string> values) => "[" + string.Join(", ", values.Select(Quote)) + "]";

    /// <summary>A HOCON quoted string: backslash and quote escaped, control characters refused.</summary>
    internal static string Quote(string value)
    {
        if (value.Any(char.IsControl))
            throw new ArgumentException($"'{value}' contains a control character and cannot be written as HOCON.", nameof(value));
        return "\"" + value.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("\"", "\\\"", StringComparison.Ordinal) + "\"";
    }
}
