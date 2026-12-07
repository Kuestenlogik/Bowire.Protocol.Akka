// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>A tell the policy refused, and why.</summary>
internal sealed record TellRefusal([property: JsonPropertyName("refused")] string Refused);

/// <summary>A tell that went out without waiting for a reply.</summary>
internal sealed record TellSent(
    [property: JsonPropertyName("sent")] bool Sent,
    [property: JsonPropertyName("path")] string Path);

/// <summary>A tell that waited for its reply: the reply, or null and a note when none came in time.</summary>
internal sealed record TellAnswered(
    [property: JsonPropertyName("sent")] bool Sent,
    [property: JsonPropertyName("path")] string Path,
    [property: JsonPropertyName("reply")] TellReply? Reply,
    [property: JsonPropertyName("note"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Note);

/// <summary>A message type the tap has seen (#105): how often, and whether Tell may send it.</summary>
internal sealed record ObservedType(
    [property: JsonPropertyName("type")] string Type,
    [property: JsonPropertyName("count")] long Count,
    [property: JsonPropertyName("tellAllowed")] bool TellAllowed);

/// <summary>
/// What Tell answers, written without reflection (#90), so a trimmed or AOT
/// host can send and read replies. The names are as they were written before:
/// lower case for the envelope, the record's own for <see cref="TellReply"/>.
/// </summary>
[JsonSerializable(typeof(TellRefusal))]
[JsonSerializable(typeof(TellSent))]
[JsonSerializable(typeof(TellAnswered))]
[JsonSerializable(typeof(TellReply))]
[JsonSerializable(typeof(AskAnswer))]
[JsonSerializable(typeof(List<ObservedType>))]
internal sealed partial class TellJson : JsonSerializerContext
{
    /// <summary>
    /// #146 — what Tell answers is read as text (a flow's Replay error, the
    /// MCP answer), so quotes in a reason stay quotes rather than <c>'</c>.
    /// The answers are JSON bodies, never embedded in HTML or script.
    /// </summary>
    internal static TellJson Answers { get; } = new(new JsonSerializerOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping });
}
