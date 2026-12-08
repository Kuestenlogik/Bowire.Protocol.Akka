// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Serialization;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>One actor in the tree (#100).</summary>
/// <param name="Name">Its name, the last segment of its path.</param>
/// <param name="Path">Its path from the root, e.g. <c>/user/dock-1</c>.</param>
/// <param name="ActorType">Its type, as its props name it; null for a guardian or an actor not yet started.</param>
/// <param name="Children">How many children it has now.</param>
/// <param name="MailboxDepth">Messages waiting in its mailbox now.</param>
/// <param name="Restarts">How often it restarted since the plugin started counting; 0 without actor telemetry.</param>
/// <param name="Tapped">Whether its mailbox is a tap, so its messages can be watched.</param>
/// <param name="TellAllowed">Whether the host allows Tell to it.</param>
public sealed record ActorNode(
    string Name,
    string Path,
    string? ActorType,
    int Children,
    int MailboxDepth,
    long Restarts,
    bool Tapped,
    bool TellAllowed)
{
    /// <summary>
    /// The names the host gave it (#162), such as its keys in Akka.Hosting's
    /// <c>ActorRegistry</c>; null when it has none.
    /// </summary>
    public IReadOnlyList<string>? Names { get; init; }
}

/// <summary>A page of an actor's children (#100), in name order.</summary>
/// <param name="Parent">The actor whose children these are; null when it does not exist.</param>
/// <param name="Nodes">The children on this page.</param>
/// <param name="NextPageToken">Where the next page starts; null on the last.</param>
public sealed record ActorTreePage(ActorNode? Parent, IReadOnlyList<ActorNode> Nodes, string? NextPageToken);

/// <summary>
/// The live actor hierarchy (#100), read through Akka's public API from the
/// root guardian down: every actor, tapped or not.
/// </summary>
/// <remarks>
/// <para>
/// Children are listed a page at a time in ordinal name order. The page
/// token is the name of the last child on the page, so it names a position
/// in a stable order rather than an offset: a child that starts or stops
/// between two pages never makes another show twice or not at all.
/// </para>
/// <para>
/// Nothing is kept: each call reads the hierarchy as it is, and costs
/// nothing when nobody asks.
/// </para>
/// </remarks>
public sealed class ActorTree
{
    /// <summary>Children per page when the request names none.</summary>
    public const int DefaultPageSize = 100;

    /// <summary>The most children one page carries.</summary>
    public const int MaxPageSize = 1000;

    private readonly ExtendedActorSystem _system;
    private readonly BowireAkkaExtension _extension;

    internal ActorTree(ExtendedActorSystem system, BowireAkkaExtension extension)
    {
        _system = system;
        _extension = extension;
    }

    /// <summary>
    /// The children of the actor at <paramref name="path"/> (<c>/</c> for the
    /// root, whose children are <c>user</c> and <c>system</c>), from after
    /// <paramref name="pageToken"/> on.
    /// </summary>
    public ActorTreePage Children(string? path, int pageSize, string? pageToken)
    {
        pageSize = pageSize <= 0 ? DefaultPageSize : Math.Min(pageSize, MaxPageSize);
        if (Resolve(path) is not { } parent) return new ActorTreePage(null, [], null);
        var names = _extension.NamedActors().ToLookup(n => n.Path, n => n.Name, StringComparer.Ordinal);
        ActorNode NodeOf(ActorRefWithCell actor) => Node(actor, names);

        var children = parent.Children
            .OfType<ActorRefWithCell>()
            .Where(c => pageToken is null || string.CompareOrdinal(c.Path.Name, pageToken) > 0)
            .OrderBy(c => c.Path.Name, StringComparer.Ordinal)
            .Take(pageSize + 1)
            .ToList();
        var more = children.Count > pageSize;
        if (more) children.RemoveAt(pageSize);
        return new ActorTreePage(NodeOf(parent), [.. children.Select(NodeOf)], more ? children[^1].Path.Name : null);
    }

    /// <summary>
    /// The actor and everything below it, parents before their children. A
    /// child that starts or stops during the walk may be in it or not.
    /// </summary>
    internal static IEnumerable<ActorRefWithCell> Subtree(ActorRefWithCell from)
    {
        var pending = new Stack<ActorRefWithCell>();
        pending.Push(from);
        while (pending.Count > 0)
        {
            var actor = pending.Pop();
            yield return actor;
            foreach (var child in actor.Children.OfType<ActorRefWithCell>()) pending.Push(child);
        }
    }

    /// <summary>The actor at a local path, or null; wildcards, <c>..</c> and other systems' addresses are none.</summary>
    internal ActorRefWithCell? Resolve(string? path)
    {
        var root = _system.Provider.RootGuardian as ActorRefWithCell;
        if (string.IsNullOrWhiteSpace(path) || path.Trim() == "/") return root;
        if (TellGateway.LocalPath(_system, path.Trim().TrimEnd('/')) is not { } local) return null;
        var current = root;
        foreach (var name in local.Split('/', StringSplitOptions.RemoveEmptyEntries))
        {
            if (current?.GetSingleChild(name) is not ActorRefWithCell child || child.IsNobody()) return null;
            current = child;
        }
        return current;
    }

    private ActorNode Node(ActorRefWithCell actor, ILookup<string, string> names)
    {
        var fromRoot = actor.Path.ToStringWithoutAddress();
        var cell = actor.Underlying;
        // A guardian's props name no type of the host's; an actor not yet created has no props to read.
        string? type = null;
        try { type = cell.Props?.Type?.FullName; }
        catch (Exception ex) when (ex is not OutOfMemoryException) { type = null; }
        return new ActorNode(
            Name: actor.Path.Elements.Count == 0 ? "/" : actor.Path.Name,
            Path: fromRoot,
            ActorType: type,
            Children: actor.Children.Count(),
            MailboxDepth: cell.NumberOfMessages,
            Restarts: _extension.Lifecycle.RestartsOf(actor.Path.ToString()),
            Tapped: _extension.IsTapped(actor.Path.ToString()),
            TellAllowed: _extension.TellPolicy?.AllowsPath(fromRoot) == true)
        {
            Names = names.Contains(fromRoot) ? [.. names[fromRoot]] : null,
        };
    }
}

/// <summary>The tree's answers, written without reflection.</summary>
[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(ActorTreePage))]
internal sealed partial class TreeJson : JsonSerializerContext;
