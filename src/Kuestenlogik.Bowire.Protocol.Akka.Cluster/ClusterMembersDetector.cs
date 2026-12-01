// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Kuestenlogik.Bowire.Semantics;
using Kuestenlogik.Bowire.Semantics.Detectors;
using Kuestenlogik.Bowire.Semantics.Extensions;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// Marks a <c>Cluster/Members</c> answer's members (#127), so the members
/// view mounts on it: the service, the method and the answer's shape all
/// have to match. A detector for the same reason as the actor tree's
/// (Kuestenlogik/Bowire#1082).
/// </summary>
[BowireExtension]
public sealed class ClusterMembersDetector : IBowireFieldDetector
{
    /// <inheritdoc />
    public string Id => "kuestenlogik.akka-cluster-members";

    /// <inheritdoc />
    public IEnumerable<DetectionResult> Detect(in DetectionContext ctx)
    {
        if (!ClusterMethods.IsCluster(ctx.ServiceId)
            || !string.Equals(ctx.MethodId, ClusterMethods.MembersMethodName, StringComparison.Ordinal)
            || ctx.Frame.ValueKind != JsonValueKind.Object
            || !ctx.Frame.TryGetProperty("members", out var members)
            || members.ValueKind != JsonValueKind.Array)
        {
            return [];
        }
        return [new DetectionResult(
            new AnnotationKey(ctx.ServiceId, ctx.MethodId, ctx.MessageType, "$.members"),
            new SemanticTag(ClusterMembersExtension.Kind))];
    }
}
