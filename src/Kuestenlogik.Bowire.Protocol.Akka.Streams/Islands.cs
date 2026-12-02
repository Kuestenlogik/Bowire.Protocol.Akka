// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Text.RegularExpressions;
using Akka.Actor;
using Akka.Streams.Implementation;
using Akka.Streams.Implementation.Fusing;

namespace Kuestenlogik.Bowire.Protocol.Akka.Streams;

/// <summary>
/// The running materialized streams (#107), as far as Akka's public API shows
/// them: each async island of a running graph is one
/// <see cref="ActorGraphInterpreter"/> actor under a <see cref="StreamSupervisor"/>,
/// which the materializers of a system may share. Akka names the island
/// <c>&lt;name prefix&gt;-&lt;stream&gt;-&lt;island&gt;-&lt;stage&gt;</c>, so
/// the islands of one materialized stream share the start of their name. An
/// island's mailbox holds the boundary events from its neighbours it has not
/// handled yet: the backlog in front of it.
/// </summary>
internal static partial class Islands
{
    [GeneratedRegex(@"^(?<stream>.+-\d+)-(?<island>\d+)-", RegexOptions.CultureInvariant, matchTimeoutMilliseconds: 100)]
    private static partial Regex NamePattern();

    /// <summary>Every running island in the system, in path order.</summary>
    internal static IEnumerable<(ActorRefWithCell Supervisor, ActorRefWithCell Island)> All(ExtendedActorSystem system)
    {
        var root = (ActorRefWithCell)system.Provider.RootGuardian;
        foreach (var supervisor in ActorTree.Subtree(root).Where(IsSupervisor))
        {
            foreach (var island in supervisor.Children.OfType<ActorRefWithCell>().Where(IsIsland))
            {
                yield return (supervisor, island);
            }
        }
    }

    internal static bool IsSupervisor(ActorRefWithCell actor) => PropsType(actor) == typeof(StreamSupervisor);

    internal static bool IsIsland(ActorRefWithCell actor) => PropsType(actor) == typeof(ActorGraphInterpreter);

    private static Type? PropsType(ActorRefWithCell actor) => actor.Underlying.Props?.Type;

    internal static StreamIsland Describe(ActorRefWithCell supervisor, ActorRefWithCell island)
    {
        var name = island.Path.Name;
        var parts = NamePattern().Match(name);
        return new StreamIsland(
            Path: island.Path.ToStringWithoutAddress(),
            Supervisor: supervisor.Path.ToStringWithoutAddress(),
            Stream: parts.Success ? parts.Groups["stream"].Value : name,
            Island: parts.Success ? int.Parse(parts.Groups["island"].Value, CultureInfo.InvariantCulture) : 0,
            Name: name,
            Backlog: island.Underlying.NumberOfMessages);
    }

    // A stream's id (harbor-0), or a materializer's name prefix (harbor), which matches all its streams.
    private static bool OfStream(StreamIsland island, string? stream) =>
        stream is null
        || string.Equals(island.Stream, stream, StringComparison.Ordinal)
        || (island.Stream.StartsWith(stream, StringComparison.Ordinal)
            && island.Stream.Length > stream.Length + 1
            && island.Stream[stream.Length] == '-'
            && island.Stream.AsSpan(stream.Length + 1).IndexOf('-') < 0);

    /// <summary>
    /// One page of islands in ordinal path order, after the token, the path
    /// of the last island on the previous page.
    /// </summary>
    internal static IslandPage Page(ExtendedActorSystem system, StreamsRequest request)
    {
        var after = request.PageToken;
        var page = All(system)
            .Select(x => Describe(x.Supervisor, x.Island))
            .Where(i => after is null || string.CompareOrdinal(i.Path, after) > 0)
            .Where(i => OfStream(i, request.Stream))
            .OrderBy(i => i.Path, StringComparer.Ordinal)
            .Take(request.PageSize + 1)
            .ToList();
        var more = page.Count > request.PageSize;
        if (more) page.RemoveAt(page.Count - 1);
        return new IslandPage(page, more ? page[^1].Path : null);
    }
}
