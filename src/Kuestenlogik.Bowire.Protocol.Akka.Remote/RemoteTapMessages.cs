// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote;

// What goes between the bowire CLI and the relay in the host (#27). Plain
// records of strings and numbers: they cross Akka remoting with whatever
// serializer the systems use for object, Akka's default JSON included.

/// <summary>Ask the relay whether it is there.</summary>
public sealed record RemoteTapPing(string ActorSystem);

/// <summary>The relay's answer to <see cref="RemoteTapPing"/>.</summary>
/// <param name="ActorSystem">Name of the actor system the relay taps.</param>
public sealed record RemoteTapPong(string ActorSystem);

/// <summary>Start a subscription, or renew one: the relay drops a subscription it has not heard of for the lease time.</summary>
/// <param name="SubscriptionId">Chosen by the client; the same id renews.</param>
/// <param name="Paths">Path patterns, as for the MonitorMessages filter.</param>
/// <param name="MessageTypes">Type patterns, as for the MonitorMessages filter.</param>
/// <param name="IncludeDeadLetters">Whether dead letters come through.</param>
/// <param name="PayloadFormat">A <see cref="Akka.PayloadFormat"/>, by number.</param>
public sealed record RemoteTapSubscribe(
    string SubscriptionId,
    IReadOnlyList<string> Paths,
    IReadOnlyList<string> MessageTypes,
    bool IncludeDeadLetters,
    int PayloadFormat);

/// <summary>End a subscription.</summary>
public sealed record RemoteTapUnsubscribe(string SubscriptionId);

/// <summary>The relay's confirmation of a subscription, and its heartbeat while nothing happens.</summary>
public sealed record RemoteTapAlive(string SubscriptionId);

/// <summary>One tapped message, as it crosses the wire.</summary>
/// <remarks>
/// The structured payload travels as JSON text; the receiving side parses it
/// back. <paramref name="Direction"/> and <paramref name="SenderNode"/> are the
/// tap's own (#130): a message leaving the node, and the node an arriving
/// message came from. <paramref name="TraceParent"/> is the W3C trace context
/// the message was sent in (#141); a relay without it sends none.
/// </remarks>
public sealed record RemoteTapped(
    string SubscriptionId,
    string Recipient,
    string Sender,
    string MessageType,
    string Payload,
    DateTime Timestamp,
    bool IsDeadLetter,
    string? PayloadJson,
    string? Direction = null,
    string? SenderNode = null,
    string? TraceParent = null);

// ---- #117: every method of the host's plugin over the relay ----

/// <summary>Ask the relay which services the host offers, as its embedded plugin lists them.</summary>
public sealed record RemoteDiscover;

/// <summary>The host's services, as the JSON of a <c>BowireServiceInfo</c> list.</summary>
public sealed record RemoteDiscovered(string ServicesJson);

/// <summary>A unary call of one of the host's methods, run in the host.</summary>
/// <param name="Service">The host plugin's service.</param>
/// <param name="Method">The method of that service.</param>
/// <param name="Messages">The request bodies, as the workbench sends them.</param>
/// <param name="TraceParent">The client's call's W3C trace context (#141): the host's plugin runs the call inside it. A client without it sends none.</param>
public sealed record RemoteInvoke(string Service, string Method, IReadOnlyList<string> Messages, string? TraceParent = null);

/// <summary>What a unary call came to, from the host.</summary>
public sealed record RemoteInvoked(string Status, string? Response, long DurationMs, IReadOnlyDictionary<string, string> Metadata);

/// <summary>Start a server stream of one of the host's methods, or renew it (the same id renews, as for the tap).</summary>
public sealed record RemoteStreamSubscribe(string SubscriptionId, string Service, string Method, IReadOnlyList<string> Messages);

/// <summary>One frame of a relayed stream, as the host's plugin produced it.</summary>
public sealed record RemoteStreamFrame(string SubscriptionId, string Frame);

/// <summary>The host's stream ended.</summary>
public sealed record RemoteStreamEnded(string SubscriptionId);

// ---- #113: one tap across every node that runs the relay ----

/// <summary>
/// Subscribe the tap on every node whose relay the ClusterClient reaches
/// (sent with SendToAll), or renew it there; a node's relay that is not in
/// <paramref name="Nodes"/> (when any are named) stays out.
/// </summary>
public sealed record RemoteClusterTapSubscribe(
    string SubscriptionId,
    IReadOnlyList<string> Paths,
    IReadOnlyList<string> MessageTypes,
    bool IncludeDeadLetters,
    int PayloadFormat,
    IReadOnlyList<string> Nodes);

/// <summary>One tapped message, with the node it was tapped on.</summary>
public sealed record RemoteNodeTapped(string Node, RemoteTapped Tapped);

/// <summary>A node's relay confirms the subscription, and keeps it alive while nothing happens.</summary>
public sealed record RemoteNodeAlive(string SubscriptionId, string Node);
