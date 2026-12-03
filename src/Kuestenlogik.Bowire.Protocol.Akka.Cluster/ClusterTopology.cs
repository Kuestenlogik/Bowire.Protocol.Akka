// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Cluster;
using Kuestenlogik.Bowire.Topology;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// #142 — the members as Bowire's topology (<see cref="BowireTopology"/>),
/// which the workbench's topology view draws. A node per member, with its
/// status and roles; an edge from the observing node to every other member,
/// unreachable where it cannot reach it. Akka.NET does not publish what the
/// other members observe, so the edges are this node's view.
/// </summary>
internal static class ClusterTopology
{
    /// <summary>The topology of <paramref name="members"/> as <paramref name="self"/> sees them.</summary>
    /// <param name="self">The node answering.</param>
    /// <param name="leader">The leader, or null while there is none.</param>
    /// <param name="roleLeaders">The leader of each role.</param>
    /// <param name="members">The members to draw.</param>
    /// <param name="allowDown">Whether the host allows <c>Cluster/Down</c>: only then do the other nodes offer it.</param>
    internal static BowireTopology Of(string self, string? leader, IReadOnlyDictionary<string, string?> roleLeaders, IReadOnlyList<ClusterMember> members, bool allowDown)
    {
        var nodes = members.Select(m => Node(m, self, leader, roleLeaders, allowDown)).ToList();
        var edges = members
            .Where(m => !string.Equals(m.Address, self, StringComparison.Ordinal))
            .Select(m => new BowireTopologyEdge(self, m.Address, m.Reachable ? BowireTopologyStatus.Up : BowireTopologyStatus.Unreachable))
            .ToList();
        return new BowireTopology(nodes, edges);
    }

    /// <summary>The topology of the cluster as it stands now, through the members <paramref name="wanted"/> lets through.</summary>
    internal static BowireTopology Now(global::Akka.Cluster.Cluster cluster, Func<Member, bool> wanted, bool allowDown)
    {
        var state = cluster.State;
        var unreachable = state.Unreachable.Select(m => m.UniqueAddress).ToHashSet();
        var members = state.Members.Where(wanted).Select(m => ClusterMethods.ToMember(m, !unreachable.Contains(m.UniqueAddress))).ToList();
        var roleLeaders = state.AllRoles.ToDictionary(role => role, role => state.RoleLeader(role)?.ToString(), StringComparer.Ordinal);
        return Of(cluster.SelfAddress.ToString(), state.Leader?.ToString(), roleLeaders, members, allowDown);
    }

    private static BowireTopologyNode Node(ClusterMember member, string self, string? leader, IReadOnlyDictionary<string, string?> roleLeaders, bool allowDown)
    {
        var isSelf = string.Equals(member.Address, self, StringComparison.Ordinal);
        var roles = new List<string>();
        if (isSelf) roles.Add("this node");
        if (string.Equals(member.Address, leader, StringComparison.Ordinal)) roles.Add("leader");
        roles.AddRange(roleLeaders.Where(r => string.Equals(r.Value, member.Address, StringComparison.Ordinal))
            .Select(r => "leader of " + r.Key).Order(StringComparer.Ordinal));
        roles.AddRange(member.Roles);

        var detail = member.AppVersion is null ? member.Status : $"{member.Status} · app version {member.AppVersion}";
        if (!member.Reachable) detail += " · unreachable from this node";

        var address = JsonSerializer.Serialize(member.Address);
        var actions = new List<BowireTopologyAction>
        {
            new("Watch its events", ClusterMethods.ServiceName, ClusterMethods.EventsMethodName, Body: $$"""{ "nodes": [{{address}}] }"""),
            new("Tap its actors", BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName, Body: $$"""{ "nodes": [{{address}}] }"""),
        };
        // #149 — only where the host allows it, and never the node answering.
        if (allowDown && !isSelf)
            actions.Add(new("Down it", ClusterMethods.ServiceName, ClusterDown.MethodName, Body: $$"""{ "address": {{address}} }"""));

        return new BowireTopologyNode(
            Id: member.Address,
            Label: Label(member.Address),
            Status: member.Reachable ? StatusOf(member.Status) : BowireTopologyStatus.Unreachable,
            Roles: roles,
            Detail: detail,
            Actions: actions);
    }

    /// <summary>A member's status as the topology names it.</summary>
    internal static string StatusOf(string status) => status switch
    {
        "up" or "weakly-up" => BowireTopologyStatus.Up,
        "joining" => BowireTopologyStatus.Joining,
        "leaving" or "exiting" => BowireTopologyStatus.Leaving,
        "down" or "removed" => BowireTopologyStatus.Down,
        _ => BowireTopologyStatus.Unknown,
    };

    // akka.tcp://Harbor@10.0.0.5:4053 -> 10.0.0.5:4053
    private static string Label(string address)
    {
        var at = address.LastIndexOf('@');
        return at >= 0 ? address[(at + 1)..] : address;
    }
}
