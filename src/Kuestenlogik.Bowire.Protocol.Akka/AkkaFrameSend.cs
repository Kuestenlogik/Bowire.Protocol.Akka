// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text;
using System.Text.Json;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// #140 — a recorded tap frame as the send that reproduces it: the message
/// told again to its recipient (asked, when the frame was an ask), with its
/// type and payload. The send goes through Tap/Tell or Tap/Ask, so the
/// host's Tell policy decides as for any send, and a refusal stops the
/// playback with the policy's reason.
/// </summary>
/// <remarks>
/// A frame is not sent again when it is not a message one of this system's
/// actors received: a dead letter, a processed-timing event, a reply (it
/// went to an ask's temporary actor), a message leaving for another node, or
/// a recipient outside <c>/user</c>. Nor when its payload cannot be rebuilt:
/// a string is its own payload; any other type needs the frame's
/// <c>PayloadJson</c>, which the tap writes when the recording asked for
/// <c>"payloadFormat": "properties"</c> (System.Text.Json, as the Tell gateway reads it back).
/// </remarks>
internal static class AkkaFrameSend
{
    private const string StringType = "System.String";

    internal static BowireFrameSend? For(string service, string method, string frameJson)
    {
        if (!string.Equals(service, BowireAkkaProtocol.TapServiceName, StringComparison.Ordinal)
            || !string.Equals(method, BowireAkkaProtocol.MonitorMethodName, StringComparison.Ordinal))
            return null;

        TappedMessage? tapped;
        try
        {
            tapped = JsonSerializer.Deserialize(frameJson, TapJson.Default.TappedMessage);
        }
        catch (JsonException)
        {
            return null;
        }
        if (tapped is null || tapped.IsDeadLetter || tapped.Stage is not null || tapped.Direction is not null
            || string.Equals(tapped.Role, AskRoles.Reply, StringComparison.Ordinal))
            return null;
        if (!ActorPath.TryParse(tapped.Recipient, out var recipient) || recipient is null
            || recipient.Elements.Count < 2 || !string.Equals(recipient.Elements[0], "user", StringComparison.Ordinal))
            return null;

        JsonElement? payload = tapped.PayloadJson is { ValueKind: not (JsonValueKind.Undefined or JsonValueKind.Null) } json ? json : null;
        if (payload is null && !string.Equals(tapped.MessageType, StringType, StringComparison.Ordinal))
            return null;

        using var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteString("path", recipient.ToStringWithoutAddress());
            writer.WriteString("messageType", tapped.MessageType);
            writer.WritePropertyName("message");
            if (payload is { } p) p.WriteTo(writer);
            else writer.WriteStringValue(tapped.Payload);
            writer.WriteEndObject();
        }
        var ask = string.Equals(tapped.Role, AskRoles.Ask, StringComparison.Ordinal);
        return new BowireFrameSend(BowireAkkaProtocol.TapServiceName,
            ask ? BowireAkkaProtocol.AskMethodName : BowireAkkaProtocol.TellMethodName,
            Encoding.UTF8.GetString(buffer.ToArray()));
    }
}
