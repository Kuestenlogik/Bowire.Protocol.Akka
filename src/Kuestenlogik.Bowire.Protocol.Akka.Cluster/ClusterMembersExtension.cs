// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Kuestenlogik.Bowire.Semantics.Extensions;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// The cluster's members as a workbench view (#127): mounts on a
/// <c>Cluster/Members</c> answer, whose members <see cref="ClusterMembersDetector"/>
/// marks as <see cref="Kind"/>, and follows <c>Cluster/Events</c>.
/// </summary>
[BowireExtension]
public sealed class ClusterMembersExtension : IBowireUiExtension
{
    /// <summary>The semantic kind of a <c>Cluster/Members</c> answer's members.</summary>
    public const string Kind = "akka.cluster-members";

    /// <inheritdoc />
    public string Id => "kuestenlogik.akka-cluster-members";

    /// <inheritdoc />
    public string BowireApiRange => "1.x";

    /// <inheritdoc />
    public IReadOnlyList<string> Kinds { get; } = [Kind];

    /// <inheritdoc />
    public ExtensionCapabilities Capabilities => ExtensionCapabilities.Viewer;

    /// <inheritdoc />
    public string BundleResourceName => "wwwroot/cluster-members.js";

    /// <inheritdoc />
    public string? StylesResourceName => "wwwroot/cluster-members.css";
}
