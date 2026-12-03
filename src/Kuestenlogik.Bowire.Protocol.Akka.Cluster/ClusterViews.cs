// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>A member as the observing node sees it.</summary>
/// <param name="Address">The member's address, e.g. <c>akka.tcp://Harbor@10.0.0.5:4053</c>.</param>
/// <param name="Roles">Its roles, sorted.</param>
/// <param name="Status">joining, up, weakly-up, leaving, exiting, down or removed.</param>
/// <param name="Reachable">Whether the observing node can reach it.</param>
/// <param name="AppVersion">The application version it joined with, when it gave one.</param>
internal sealed record ClusterMember(string Address, IReadOnlyList<string> Roles, string Status, bool Reachable, string? AppVersion);

/// <summary>The answer of <c>Cluster/Members</c>.</summary>
/// <param name="Self">The observing node.</param>
/// <param name="Leader">The leader, or null while there is none.</param>
/// <param name="RoleLeaders">The leader of each role, null for a role without one.</param>
/// <param name="Members">The members.</param>
/// <param name="Topology">The members as Bowire's topology view draws them (#142).</param>
internal sealed record ClusterState(string Self, string? Leader, IReadOnlyDictionary<string, string?> RoleLeaders, IReadOnlyList<ClusterMember> Members,
    Kuestenlogik.Bowire.Topology.BowireTopology? Topology = null);

/// <summary>One frame of <c>Cluster/Events</c>.</summary>
/// <param name="Kind">joined, up, weakly-up, left, exited, downed, removed, unreachable, reachable, leader-changed or role-leader-changed.</param>
/// <param name="Member">The member a membership or reachability event is about.</param>
/// <param name="Leader">The new leader, for a leader change; null when there is none.</param>
/// <param name="Role">The role, for a role leader change.</param>
/// <param name="At">When the observing node saw it, ISO 8601 UTC.</param>
/// <param name="Topology">The members after the change, as Bowire's topology view draws them (#142).</param>
internal sealed record ClusterEventFrame(string Kind, ClusterMember? Member, string? Leader, string? Role, string At,
    Kuestenlogik.Bowire.Topology.BowireTopology? Topology = null);

/// <summary>Which members a request asks for: by role, by address (#149), or all.</summary>
/// <param name="Roles">Members with one of these roles; empty for any role.</param>
/// <param name="Nodes">Members at one of these addresses; empty for any.</param>
internal sealed record ClusterFilter(IReadOnlySet<string> Roles, IReadOnlySet<string> Nodes)
{
    internal static ClusterFilter All { get; } = new(new HashSet<string>(StringComparer.Ordinal), new HashSet<string>(StringComparer.Ordinal));

    internal bool Wants(global::Akka.Cluster.Member member) =>
        (Roles.Count == 0 || member.Roles.Any(Roles.Contains))
        && (Nodes.Count == 0 || Nodes.Contains(member.Address.ToString()));

    /// <summary>A leader change, when no nodes are named or the new leader is one of them.</summary>
    internal bool WantsLeader(string? leader) => Nodes.Count == 0 || (leader is not null && Nodes.Contains(leader));
}

/// <summary>Why there is no cluster to show.</summary>
internal sealed record ClusterUnavailable(string Reason);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(ClusterState))]
[JsonSerializable(typeof(ClusterEventFrame))]
[JsonSerializable(typeof(ClusterUnavailable))]
internal sealed partial class ClusterJson : JsonSerializerContext;
