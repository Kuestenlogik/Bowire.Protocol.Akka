// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Nodes;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote;

/// <summary>
/// #130 — ties a message's send on one node to its enqueue on another, in a
/// cluster-wide tap. The send is the tap's <c>direction: "sent"</c> frame on
/// the sending node (where the host gives the remoting dispatcher the tap
/// mailbox), the arrival the receiving node's frame whose sender lives
/// elsewhere. Each node's frames come through its own relay, so either may
/// come first: whichever is second makes the pair.
/// </summary>
/// <remarks>
/// A pair is the same sender, recipient and message type, by full address,
/// in order. The time across is the arrival's time minus the send's, from two
/// clocks: as good as the nodes' clock synchronisation. Sides left without a
/// partner for longer than <see cref="Window"/> are dropped.
/// </remarks>
internal sealed class TransitPairing
{
    internal static readonly TimeSpan Window = TimeSpan.FromSeconds(60);

    private sealed record Side(DateTime At, string Node);

    private readonly Dictionary<string, Queue<Side>> _sends = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Queue<Side>> _arrivals = new(StringComparer.Ordinal);

    /// <summary>A frame of the cluster-wide tap; the transit it completes, or null.</summary>
    internal JsonObject? Observe(string node, RemoteTapped m)
    {
        if (string.Equals(m.Direction, TapDirections.Sent, StringComparison.Ordinal))
        {
            var key = Key(m.Sender, m.Recipient, m.MessageType);
            return Match(_arrivals, _sends, key, new Side(m.Timestamp, node), send: true, m);
        }
        if (m.SenderNode is not null)
        {
            // The recipient is local to the node it arrived on: its full path
            // there is that node's address and the path from the root.
            var key = Key(m.Sender, node + Patterns.WithoutAddress(m.Recipient), m.MessageType);
            return Match(_sends, _arrivals, key, new Side(m.Timestamp, node), send: false, m);
        }
        return null;
    }

    private static string Key(string sender, string recipient, string type) => sender + "\n" + recipient + "\n" + type;

    private static JsonObject? Match(
        Dictionary<string, Queue<Side>> partners, Dictionary<string, Queue<Side>> own, string key, Side side, bool send, RemoteTapped m)
    {
        Prune(partners, key, side.At);
        if (partners.TryGetValue(key, out var waiting) && waiting.Count > 0)
        {
            var other = waiting.Dequeue();
            if (waiting.Count == 0) partners.Remove(key);
            var (sent, arrived) = send ? (side, other) : (other, side);
            var parts = key.Split('\n');
            return new JsonObject
            {
                ["kind"] = "transit",
                ["sender"] = parts[0],
                ["recipient"] = parts[1],
                ["messageType"] = m.MessageType,
                ["fromNode"] = sent.Node,
                ["toNode"] = arrived.Node,
                ["sentAt"] = sent.At,
                ["arrivedAt"] = arrived.At,
                ["transitMs"] = Math.Round((arrived.At - sent.At).TotalMilliseconds, 3),
            };
        }
        if (!own.TryGetValue(key, out var queue)) own[key] = queue = new Queue<Side>();
        queue.Enqueue(side);
        Prune(own, key, side.At);
        return null;
    }

    private static void Prune(Dictionary<string, Queue<Side>> sides, string key, DateTime now)
    {
        if (!sides.TryGetValue(key, out var queue)) return;
        while (queue.Count > 0 && now - queue.Peek().At > Window) queue.Dequeue();
        if (queue.Count == 0) sides.Remove(key);
    }
}
