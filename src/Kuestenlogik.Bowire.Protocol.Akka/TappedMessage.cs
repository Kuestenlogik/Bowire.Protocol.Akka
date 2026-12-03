// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// One observation of a message landing in (or sent to) an actor's mailbox.
/// Captured by <see cref="BowireTapMessageQueue"/> on enqueue — or by the
/// <see cref="BowireAkkaExtension"/>'s <c>DeadLetter</c> subscription on
/// undelivered envelopes — and forwarded to the broadcast channel.
/// </summary>
/// <param name="Recipient">Absolute actor path of the receiver.</param>
/// <param name="Sender">Absolute path of the sender, or <c>deadLetters</c>.</param>
/// <param name="MessageType">CLR type name of the payload (no assembly).</param>
/// <param name="Payload">
/// The message's <see cref="object.ToString"/> — always there, whatever the
/// message is.
/// </param>
/// <param name="Timestamp">UTC timestamp of the enqueue.</param>
/// <param name="IsDeadLetter">
/// True when this observation came from the actor system's
/// <c>Akka.Event.EventStream</c> as an <c>Akka.Event.DeadLetter</c> rather
/// than from a tapped mailbox enqueue. Lets the Bowire UI style
/// undeliverable messages distinctly. Defaults to <c>false</c> for
/// backwards compatibility.
/// </param>
/// <param name="PayloadJson">
/// The message as structured JSON (#30) — only for a subscriber that asked
/// for it, and null when the message would not serialize. See
/// <see cref="PayloadRenderer"/>.
/// </param>
public sealed record TappedMessage(
    string Recipient,
    string Sender,
    string MessageType,
    string Payload,
    DateTime Timestamp,
    bool IsDeadLetter = false,
    JsonElement? PayloadJson = null)
{
    /// <summary>
    /// What ties an ask to its reply (#104): the path of the temporary actor
    /// the ask waits on. The request carries it as its sender, the reply as
    /// its recipient. Null for a message that is neither.
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? CorrelationId { get; init; }

    /// <summary>
    /// <see cref="AskRoles.Ask"/> for the request of an ask,
    /// <see cref="AskRoles.Reply"/> for its reply; null otherwise.
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Role { get; init; }

    /// <summary>
    /// Null when the message has just been enqueued, the moment the tap sees
    /// it; <see cref="TapStages.Processed"/> once its actor has handled it,
    /// sent only to a reader that asked for timings (#103).
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Stage { get; init; }

    /// <summary>How long the message waited in the mailbox, from enqueue to dequeue; on a processed event.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? WaitMs { get; init; }

    /// <summary>How long its actor took to handle it, from dequeue to the mailbox asking for the next; on a processed event.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? ProcessingMs { get; init; }

    /// <summary>
    /// <see cref="TapDirections.Sent"/> for a message leaving this node for an
    /// actor on another (#130), seen as Akka.Remote takes it: the recipient is
    /// the actor on the other node. Null for a message enqueued here.
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Direction { get; init; }

    /// <summary>The node a message came from, when its sender lives on another node (#130); null for a local sender.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? SenderNode { get; init; }

    /// <summary>
    /// The W3C trace context the message was sent in (#141): the sender's
    /// <see cref="System.Diagnostics.Activity.Current"/> when it was enqueued,
    /// as OpenTelemetry or Phobos instrumentation keeps it. Named as Bowire's
    /// timeline reads it; null outside a traced send.
    /// </summary>
    [JsonPropertyName("traceparent")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? TraceParent { get; init; }
}

/// <summary>Which way a tapped message goes, as <see cref="TappedMessage.Direction"/> names it (#130).</summary>
public static class TapDirections
{
    /// <summary>Leaving this node for an actor on another.</summary>
    public const string Sent = "sent";
}

/// <summary>Where in its life a tapped message is, as <see cref="TappedMessage.Stage"/> names it (#103).</summary>
public static class TapStages
{
    /// <summary>The actor has handled the message; the event carries how long it waited and took.</summary>
    public const string Processed = "processed";
}

/// <summary>The two sides of an ask, as <see cref="TappedMessage.Role"/> names them (#104).</summary>
public static class AskRoles
{
    /// <summary>The message that waits for an answer.</summary>
    public const string Ask = "ask";

    /// <summary>The answer to it.</summary>
    public const string Reply = "reply";

    /// <summary>
    /// The temporary actor an ask waits on, when <paramref name="actor"/> is
    /// one: Akka creates it under <c>/temp</c> for every ask.
    /// </summary>
    internal static string? CorrelationOf(IActorRef? actor) =>
        actor?.Path is { Elements.Count: > 0 } path && path.Elements[0] == "temp" ? path.ToString() : null;
}
