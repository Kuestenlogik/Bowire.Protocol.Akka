// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Kuestenlogik.Bowire.Semantics;
using Kuestenlogik.Bowire.Semantics.Detectors;
using Kuestenlogik.Bowire.Semantics.Extensions;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// Marks a <c>Tree/Children</c> answer's nodes as the actor tree (#100), so
/// the tree view mounts on it. Its own answer and nothing else: the service,
/// the method and the page's shape all have to match.
/// </summary>
/// <remarks>
/// A detector rather than the plugin's schema hints: hints for a method only
/// reach the workbench where another layer already annotated that method
/// (Kuestenlogik/Bowire#1082), which a fresh <c>Tree/Children</c> never has.
/// </remarks>
[BowireExtension]
public sealed class ActorTreeDetector : IBowireFieldDetector
{
    /// <inheritdoc />
    public string Id => "kuestenlogik.akka-tree";

    /// <inheritdoc />
    public IEnumerable<DetectionResult> Detect(in DetectionContext ctx)
    {
        if (!TreeMethods.IsTree(ctx.ServiceId)
            || !string.Equals(ctx.MethodId, TreeMethods.ChildrenMethodName, StringComparison.Ordinal)
            || ctx.Frame.ValueKind != JsonValueKind.Object
            || !ctx.Frame.TryGetProperty("nodes", out var nodes)
            || nodes.ValueKind != JsonValueKind.Array)
        {
            return [];
        }
        return [new DetectionResult(
            new AnnotationKey(ctx.ServiceId, ctx.MethodId, ctx.MessageType, "$.nodes"),
            new SemanticTag(ActorTreeExtension.Kind))];
    }
}
