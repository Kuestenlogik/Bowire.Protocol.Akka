// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Runtime.CompilerServices;
using System.Text.Json;
using Akka.Actor;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The <c>Serialization</c> service (#118): <c>Report</c>, the serializer per
/// tapped message type, whether samples serialize and read back, and their
/// sizes against the remote transport's maximum frame size.
/// </summary>
internal static class SerializationMethods
{
    internal const string ServiceName = "Serialization";
    internal const string ReportMethodName = "Report";

    internal const int DefaultIntervalMs = 2000;
    internal const int DefaultFirst = 5;
    internal const int DefaultEvery = 100;
    internal const int DefaultNearPercent = 80;

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: ReportMethodName,
                FullName: $"{ServiceName}/{ReportMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("SerializationRequest", $"{ServiceName}.SerializationRequest",
                [
                    new BowireFieldInfo("intervalMs", 1, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"How often a report is sent, in milliseconds (100-60000, default {DefaultIntervalMs}).",
                    },
                    new BowireFieldInfo("first", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"How many of each type's first messages are sampled (0-1000, default {DefaultFirst}).",
                    },
                    new BowireFieldInfo("every", 3, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"After those, every n-th message of a type is sampled; 0 for none (default {DefaultEvery}).",
                    },
                    new BowireFieldInfo("nearPercent", 4, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"A type whose largest sample reaches this share of the maximum frame size is flagged near-frame-size (1-100, default {DefaultNearPercent}).",
                    },
                ]),
                OutputType: new BowireMessageInfo("SerializationReport", $"{ServiceName}.SerializationReport", []),
                MethodType: "ServerStreaming")
            {
                Summary = "What the tapped messages would do on the wire: the serializer Akka binds to each type, whether samples serialize and read back, and their sizes against the maximum frame size. Flags types that fail, fall back to the default serializer, or come near the frame size. Samples only while the stream is open.",
            },
        ]);

    internal static bool IsSerialization(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal readonly record struct Request(TimeSpan Interval, int First, int Every, int NearPercent);

    /// <summary>The request's settings, each in its range; a body that is not a JSON object asks for the defaults.</summary>
    internal static Request ReadRequest(List<string> jsonMessages)
    {
        var interval = DefaultIntervalMs;
        var first = DefaultFirst;
        var every = DefaultEvery;
        var near = DefaultNearPercent;
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (!string.IsNullOrWhiteSpace(body))
        {
            try
            {
                using var doc = JsonDocument.Parse(body);
                var root = doc.RootElement;
                if (root.ValueKind == JsonValueKind.Object)
                {
                    interval = Int(root, "intervalMs", interval, 100, 60_000);
                    first = Int(root, "first", first, 0, 1000);
                    every = Int(root, "every", every, 0, 1_000_000);
                    near = Int(root, "nearPercent", near, 1, 100);
                }
            }
            catch (JsonException)
            {
                // The defaults.
            }
        }
        return new Request(TimeSpan.FromMilliseconds(interval), first, every, near);
    }

    private static int Int(JsonElement root, string name, int fallback, int min, int max) =>
        root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt32(out var n)
            ? Math.Clamp(n, min, max)
            : fallback;

    /// <summary>A report per interval until cancelled, also when nothing came, so a quiet system shows a live stream.</summary>
    internal static async IAsyncEnumerable<string> ReportAsync(
        ExtendedActorSystem system, BowireAkkaExtension extension, List<string> jsonMessages,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var request = ReadRequest(jsonMessages);
        var sampler = extension.StartSampling(request.First, request.Every);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        // The samples are serialized here, on this stream's task, never in a sender's Tell.
        var worker = Task.Run(async () =>
        {
            try
            {
                await foreach (var message in sampler.Samples.ReadAllAsync(stop.Token).ConfigureAwait(false))
                {
                    sampler.Sample(message);
                }
            }
            catch (OperationCanceledException)
            {
                // The stream ended.
            }
        }, CancellationToken.None);
        try
        {
            var frame = SerializationSampler.MaximumFrameSize(system);
            using var timer = new PeriodicTimer(request.Interval);
            while (true)
            {
                try
                {
                    if (!await timer.WaitForNextTickAsync(ct).ConfigureAwait(false)) yield break;
                }
                catch (OperationCanceledException) { yield break; }
                yield return JsonSerializer.Serialize(sampler.Report(frame, request.NearPercent / 100.0), SerializationJson.Default.SerializationReport);
            }
        }
        finally
        {
            extension.StopSampling(sampler);
            await stop.CancelAsync().ConfigureAwait(false);
            await worker.ConfigureAwait(false);
        }
    }
}
