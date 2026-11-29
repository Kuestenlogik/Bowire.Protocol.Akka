// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Diagnostics;
using System.Text.Json.Serialization;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>What an ask came back with (#104): the reply, or that none came in time.</summary>
/// <param name="Path">The actor asked.</param>
/// <param name="CorrelationId">The ask's temporary actor; the tap shows request and reply with it.</param>
/// <param name="RoundTripMs">From sending to the reply, or to giving up.</param>
/// <param name="TimedOut">True when no reply came within the timeout.</param>
/// <param name="Reply">The reply; null when it timed out.</param>
public sealed record AskAnswer(
    [property: JsonPropertyName("path")] string Path,
    [property: JsonPropertyName("correlationId")] string? CorrelationId,
    [property: JsonPropertyName("roundTripMs")] double RoundTripMs,
    [property: JsonPropertyName("timedOut")] bool TimedOut,
    [property: JsonPropertyName("reply"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] TellReply? Reply);

/// <summary>
/// Asks an actor the host allows (#104): sends a message and waits for the
/// reply, with the round trip measured and the pair visible in the tap.
/// </summary>
/// <remarks>
/// The ask's temporary actor is the correlation: Akka sends the request with
/// it as the sender, so the tapped request carries it, and the reply goes to
/// it. That actor has no mailbox to tap, so the reply is published here; one
/// that comes after the ask gave up reaches dead letters, addressed to it,
/// and the tap pairs it from there.
/// </remarks>
internal static class AskGateway
{
    /// <summary>How long an ask waits when the request names nothing.</summary>
    internal const int DefaultTimeoutMs = 5000;

    /// <summary>The longest an ask waits.</summary>
    internal const int MaxTimeoutMs = 30_000;

    internal static async Task<AskAnswer> AskAsync(
        ExtendedActorSystem system, BowireAkkaExtension extension, TellTarget target, int timeoutMs, CancellationToken ct)
    {
        extension.AuditTell(target);
        string? correlation = null;
        var watch = Stopwatch.StartNew();
        try
        {
            var reply = await target.Selection.Ask<object>(
                temp =>
                {
                    correlation = temp.Path.ToString();
                    return target.Message;
                },
                TimeSpan.FromMilliseconds(timeoutMs), ct).ConfigureAwait(false);
            var roundTrip = watch.Elapsed.TotalMilliseconds;
            var from = system.Provider.RootPath.Address + target.Path;
            extension.PublishAskReply(correlation!, from, reply);
            return new AskAnswer(target.Path, correlation, roundTrip, TimedOut: false,
                new TellReply(from, reply.GetType().FullName ?? "<null>", reply.ToString() ?? string.Empty,
                    PayloadRenderer.Render(system, reply, PayloadFormat.Auto), DateTime.UtcNow));
        }
        catch (AskTimeoutException)
        {
            return new AskAnswer(target.Path, correlation, watch.Elapsed.TotalMilliseconds, TimedOut: true, Reply: null);
        }
    }

    /// <summary>The timeout a request asks for, clamped to 1 ms … <see cref="MaxTimeoutMs"/>; the default when none.</summary>
    internal static int Timeout(System.Text.Json.JsonElement root, string name)
    {
        if (root.ValueKind == System.Text.Json.JsonValueKind.Object
            && root.TryGetProperty(name, out var t) && t.TryGetInt32(out var ms) && ms > 0)
            return Math.Min(ms, MaxTimeoutMs);
        return DefaultTimeoutMs;
    }
}
