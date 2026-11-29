// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Kuestenlogik.Bowire.Semantics;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// What the fields of a tapped message mean (Kuestenlogik/Bowire#1048): who
/// sent it to whom, when, and which ask a reply answers. Bowire's sequence
/// view draws a tap stream from these.
/// </summary>
/// <remarks>
/// Said by the plugin rather than left to Bowire's detector: the detector
/// looks at the first frames of a stream, and the correlation and the role
/// only appear once somebody asks, which is usually later.
/// </remarks>
internal static class TapSchemaHints
{
    // The names the plain kinds carry in Bowire 2.12's BuiltInSemanticTags;
    // spelt out here so the hints work with 2.11 as well.
    private static readonly (string Path, string Kind)[] Fields =
    [
        ("$.Sender", "message.sender"),
        ("$.Recipient", "message.recipient"),
        ("$.CorrelationId", "message.correlation"),
        ("$.Role", "message.role"),
        ("$.Timestamp", "timeseries.timestamp"),
    ];

    internal static IEnumerable<Annotation> For(string serviceId, string methodId)
    {
        if (!string.Equals(serviceId, BowireAkkaProtocol.TapServiceName, StringComparison.Ordinal)
            || !string.Equals(methodId, BowireAkkaProtocol.MonitorMethodName, StringComparison.Ordinal))
            yield break;

        foreach (var (path, kind) in Fields)
        {
            yield return new Annotation(
                new AnnotationKey(serviceId, methodId, AnnotationKey.Wildcard, path),
                new SemanticTag(kind),
                AnnotationSource.Plugin);
        }
    }
}
