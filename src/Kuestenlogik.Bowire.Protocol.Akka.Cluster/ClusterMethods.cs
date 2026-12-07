// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster;
using Kuestenlogik.Bowire.Models;
using Kuestenlogik.Bowire.Topology;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// The <c>Cluster</c> service (#111): <c>Members</c>, who is in the cluster
/// as the observing node sees it — address, roles, status, reachability, the
/// leader and the role leaders — and <c>Events</c>, membership and
/// reachability changes as they happen.
/// </summary>
internal static class ClusterMethods
{
    internal const string ServiceName = "Cluster";
    internal const string MembersMethodName = "Members";
    internal const string EventsMethodName = "Events";

    internal const string UnavailableReason =
        "The actor system does not run Akka.Cluster: set akka.actor.provider = cluster in the host's configuration.";

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: MembersMethodName,
                FullName: $"{ServiceName}/{MembersMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("MembersRequest", $"{ServiceName}.MembersRequest", [RolesField(), NodesField(2)]),
                OutputType: new BowireMessageInfo("ClusterState", $"{ServiceName}.ClusterState", []),
                MethodType: "Unary")
            {
                Summary = "Every member of the cluster with its address, roles and status (joining, up, leaving, exiting, down, removed), whether this node can reach it, the leader and the leader of each role.",
            },
            new BowireMethodInfo(
                Name: EventsMethodName,
                FullName: $"{ServiceName}/{EventsMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("EventsRequest", $"{ServiceName}.EventsRequest",
                [
                    RolesField(),
                    new BowireFieldInfo("initialState", 2, "bool", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = "Start with the current members as events (default true); false for changes from now on only.",
                    },
                    NodesField(3),
                ]),
                OutputType: new BowireMessageInfo("ClusterEvent", $"{ServiceName}.ClusterEvent", []),
                MethodType: "ServerStreaming")
            {
                Summary = "Members joining, coming up, leaving, exiting and being removed, becoming unreachable and reachable again, and leader changes, as they happen.",
            },
            ClusterDown.Method(),
        ]);

    private static BowireFieldInfo RolesField() =>
        new("roles", 1, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
        {
            Description = "Only members with one of these roles; none for all.",
        };

    // #149 — a topology node's "Watch its events" names its node.
    private static BowireFieldInfo NodesField(int number) =>
        new("nodes", number, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
        {
            Description = "Only these members, by address (e.g. akka.tcp://Harbor@10.0.0.5:4053); none for all. A leader change comes through when the new leader is one of them.",
        };

    internal static bool IsCluster(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    /// <summary>Whether <paramref name="system"/> runs the cluster provider; Cluster.Get throws on any other.</summary>
    internal static bool RunsCluster(ActorSystem system) =>
        system is ExtendedActorSystem ext && ext.Provider is global::Akka.Cluster.ClusterActorRefProvider;

    internal static (ClusterFilter Filter, bool InitialState) ReadRequest(IReadOnlyList<string> jsonMessages)
    {
        var roles = new HashSet<string>(StringComparer.Ordinal);
        var nodes = new HashSet<string>(StringComparer.Ordinal);
        var initial = true;
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return (new ClusterFilter(roles, nodes), initial);
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return (new ClusterFilter(roles, nodes), initial);
            AddStrings(root, "roles", roles);
            AddStrings(root, "nodes", nodes);
            if (root.TryGetProperty("initialState", out var i) && i.ValueKind is JsonValueKind.True or JsonValueKind.False)
                initial = i.GetBoolean();
        }
        catch (JsonException)
        {
            // A body that is not JSON asks for everything.
        }
        return (new ClusterFilter(roles, nodes), initial);
    }

    // A string or an array of strings.
    private static void AddStrings(JsonElement root, string name, HashSet<string> into)
    {
        if (!root.TryGetProperty(name, out var v)) return;
        if (v.ValueKind == JsonValueKind.String) into.Add(v.GetString()!);
        else if (v.ValueKind == JsonValueKind.Array)
            foreach (var e in v.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String)) into.Add(e.GetString()!);
    }

    internal static ClusterMember ToMember(Member member, bool reachable) => new(
        Address: member.Address.ToString(),
        Roles: [.. member.Roles.Order(StringComparer.Ordinal)],
        Status: StatusName(member.Status),
        Reachable: reachable,
        AppVersion: member.AppVersion?.ToString());

    internal static string StatusName(MemberStatus status) => status switch
    {
        MemberStatus.Joining => "joining",
        MemberStatus.Up => "up",
        MemberStatus.WeaklyUp => "weakly-up",
        MemberStatus.Leaving => "leaving",
        MemberStatus.Exiting => "exiting",
        MemberStatus.Down => "down",
        MemberStatus.Removed => "removed",
        _ => status.ToString(),
    };

    internal static InvokeResult Members(ActorSystem system, IReadOnlyList<string> jsonMessages)
    {
        if (!RunsCluster(system)) return Unavailable();
        var (filter, _) = ReadRequest(jsonMessages);
        var cluster = global::Akka.Cluster.Cluster.Get(system);
        var state = cluster.State;
        var unreachable = state.Unreachable.Select(m => m.UniqueAddress).ToHashSet();
        var members = state.Members
            .Where(filter.Wants)
            .Select(m => ToMember(m, !unreachable.Contains(m.UniqueAddress)))
            .ToList();
        var roleLeaders = state.AllRoles
            .Order(StringComparer.Ordinal)
            .ToDictionary(role => role, role => state.RoleLeader(role)?.ToString(), StringComparer.Ordinal);
        var self = cluster.SelfAddress.ToString();
        var leader = state.Leader?.ToString();
        var answer = new ClusterState(
            Self: self,
            Leader: leader,
            RoleLeaders: roleLeaders,
            Members: members,
            Topology: ClusterTopology.Of(self, leader, roleLeaders, members, ClusterDown.Allowed(system)));
        return new InvokeResult(
            Response: JsonSerializer.Serialize(answer, ClusterJson.Default.ClusterState),
            DurationMs: 0,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["members"] = members.Count.ToString(CultureInfo.InvariantCulture),
                ["unreachable"] = members.Count(m => !m.Reachable).ToString(CultureInfo.InvariantCulture),
            });
    }

    private static InvokeResult Unavailable() => new(
        Response: JsonSerializer.Serialize(new ClusterUnavailable(UnavailableReason), ClusterJson.Default.ClusterUnavailable),
        DurationMs: 0,
        Status: BowireStreamErrorKinds.NotConfigured,
        Metadata: new Dictionary<string, string>(StringComparer.Ordinal));

    /// <summary>
    /// The cluster's events from now on until cancelled, after the current
    /// members unless the request says otherwise; on a system without a
    /// cluster, one frame that says why, and the end.
    /// </summary>
    internal static async IAsyncEnumerable<string> EventsAsync(
        ActorSystem system, IReadOnlyList<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        if (!RunsCluster(system))
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, UnavailableReason);
            yield break;
        }
        var (filter, initial) = ReadRequest(jsonMessages);
        var channel = Channel.CreateUnbounded<ClusterEventFrame>(new UnboundedChannelOptions { SingleReader = true });
        var cluster = global::Akka.Cluster.Cluster.Get(system);
        var forwarder = system.ActorOf(Props.Create(() => new ClusterEventForwarder(channel.Writer, filter)));
        cluster.Subscribe(forwarder,
            initial ? ClusterEvent.SubscriptionInitialStateMode.InitialStateAsEvents : ClusterEvent.SubscriptionInitialStateMode.InitialStateAsSnapshot,
            typeof(ClusterEvent.IMemberEvent), typeof(ClusterEvent.IReachabilityEvent),
            typeof(ClusterEvent.LeaderChanged), typeof(ClusterEvent.RoleLeaderChanged));
        try
        {
            await foreach (var frame in channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(frame, ClusterJson.Default.ClusterEventFrame);
            }
        }
        finally
        {
            cluster.Unsubscribe(forwarder);
            system.Stop(forwarder);
        }
    }
}

/// <summary>Turns the cluster's events into frames for one stream.</summary>
internal sealed class ClusterEventForwarder : ReceiveActor
{
    // The members as this stream has told them so far: every frame's
    // topology is the state after its own event. The cluster's read view
    // (Cluster.State) is another subscriber and can lag behind this one.
    private readonly Dictionary<UniqueAddress, Member> _members = [];
    private readonly HashSet<UniqueAddress> _unreachable = [];
    private readonly Dictionary<string, string?> _roleLeaders = new(StringComparer.Ordinal);
    private string? _leader;

    public ClusterEventForwarder(ChannelWriter<ClusterEventFrame> writer, ClusterFilter filter)
    {
        var allowDown = ClusterDown.Allowed(Context.System);
        var self = global::Akka.Cluster.Cluster.Get(Context.System).SelfAddress.ToString();
        static string Now() => DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture);
        // #142 — every frame also carries the members after the change.
        void Write(string kind, ClusterMember? member, string? leader, string? role) =>
            writer.TryWrite(new ClusterEventFrame(kind, member, leader, role, Now(), Topology(self, filter, allowDown)));

        // With InitialStateAsSnapshot the current state arrives first: no
        // frame of its own, but the members every later frame starts from.
        Receive<ClusterEvent.CurrentClusterState>(state =>
        {
            foreach (var m in state.Members) _members[m.UniqueAddress] = m;
            foreach (var m in state.Unreachable) _unreachable.Add(m.UniqueAddress);
            _leader = state.Leader?.ToString();
            foreach (var role in state.AllRoles) _roleLeaders[role] = state.RoleLeader(role)?.ToString();
        });
        Receive<ClusterEvent.IMemberEvent>(e =>
        {
            if (e is ClusterEvent.MemberRemoved)
            {
                _members.Remove(e.Member.UniqueAddress);
                _unreachable.Remove(e.Member.UniqueAddress);
            }
            else
            {
                _members[e.Member.UniqueAddress] = e.Member;
            }
            if (!filter.Wants(e.Member)) return;
            Write(Kind(e), ClusterMethods.ToMember(e.Member, reachable: true), null, null);
        });
        Receive<ClusterEvent.UnreachableMember>(e =>
        {
            _members[e.Member.UniqueAddress] = e.Member;
            _unreachable.Add(e.Member.UniqueAddress);
            if (filter.Wants(e.Member))
                Write("unreachable", ClusterMethods.ToMember(e.Member, reachable: false), null, null);
        });
        Receive<ClusterEvent.ReachableMember>(e =>
        {
            _members[e.Member.UniqueAddress] = e.Member;
            _unreachable.Remove(e.Member.UniqueAddress);
            if (filter.Wants(e.Member))
                Write("reachable", ClusterMethods.ToMember(e.Member, reachable: true), null, null);
        });
        Receive<ClusterEvent.LeaderChanged>(e =>
        {
            _leader = e.Leader?.ToString();
            if (filter.WantsLeader(e.Leader?.ToString()))
                Write("leader-changed", null, e.Leader?.ToString(), null);
        });
        Receive<ClusterEvent.RoleLeaderChanged>(e =>
        {
            _roleLeaders[e.Role] = e.Leader?.ToString();
            if ((filter.Roles.Count == 0 || filter.Roles.Contains(e.Role)) && filter.WantsLeader(e.Leader?.ToString()))
                Write("role-leader-changed", null, e.Leader?.ToString(), e.Role);
        });
    }

    private BowireTopology Topology(string self, ClusterFilter filter, bool allowDown) => ClusterTopology.Of(
        self,
        _leader,
        _roleLeaders,
        [.. _members.Values
            .Where(filter.Wants)
            .OrderBy(m => m.Address, Member.AddressOrdering)
            .Select(m => ClusterMethods.ToMember(m, !_unreachable.Contains(m.UniqueAddress)))],
        allowDown);

    // The event's own name, as a client reads it: MemberUp -> up.
    private static string Kind(ClusterEvent.IMemberEvent e) => e switch
    {
        ClusterEvent.MemberJoined => "joined",
        ClusterEvent.MemberUp => "up",
        ClusterEvent.MemberWeaklyUp => "weakly-up",
        ClusterEvent.MemberLeft => "left",
        ClusterEvent.MemberExited => "exited",
        ClusterEvent.MemberDowned => "downed",
        ClusterEvent.MemberRemoved => "removed",
        _ => e.GetType().Name,
    };
}
