// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Routing;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The <c>Routers</c> service (#108): <c>List</c>, the router actors a page
/// at a time, and <c>Routees</c>, how one router spreads its messages over
/// its routees, per interval.
/// </summary>
internal static class RouterMethods
{
    internal const string ServiceName = "Routers";
    internal const string ListMethodName = "List";
    internal const string RouteesMethodName = "Routees";

    internal const int DefaultPageSize = 100;
    internal const int MaxPageSize = 1000;
    internal const int DefaultIntervalMs = 2000;

    // How long the router has to answer GetRoutees before the report goes without it.
    private static readonly TimeSpan RouteesAnswer = TimeSpan.FromSeconds(5);

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: ListMethodName,
                FullName: $"{ServiceName}/{ListMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("RoutersRequest", $"{ServiceName}.RoutersRequest",
                [
                    new BowireFieldInfo("path", 1, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = "Only routers in the subtree of this actor (default /user; / for the whole system).",
                    },
                    new BowireFieldInfo("pageSize", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"Routers per page (1-{MaxPageSize}, default {DefaultPageSize}).",
                    },
                    new BowireFieldInfo("pageToken", 3, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = "The nextPageToken of the previous page, to go on from there.",
                    },
                ]),
                OutputType: new BowireMessageInfo("RouterPage", $"{ServiceName}.RouterPage", []),
                MethodType: "Unary")
            {
                Summary = "The router actors in path order, each with its router type (pool or group), how many routees it has, and whether a resizer changes that.",
            },
            new BowireMethodInfo(
                Name: RouteesMethodName,
                FullName: $"{ServiceName}/{RouteesMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("RouteesRequest", $"{ServiceName}.RouteesRequest",
                [
                    new BowireFieldInfo("path", 1, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = "The router, e.g. /user/workers.",
                    },
                    new BowireFieldInfo("intervalMs", 2, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"How often a report is sent, in milliseconds (100-60000, default {DefaultIntervalMs}).",
                    },
                ]),
                OutputType: new BowireMessageInfo("RouteesReport", $"{ServiceName}.RouteesReport", []),
                MethodType: "ServerStreaming")
            {
                Summary = "How a router spreads its messages: each routee with the messages it got in the interval and since the stream opened, and its mailbox depth. Counts come from the tap, so a routee needs the tap mailbox for them.",
            },
        ]);

    internal static bool IsRouters(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    /// <summary>Path, page size and token of a <c>List</c> request; what is missing or wrong takes the default.</summary>
    internal static (string Path, int PageSize, string? PageToken) ReadListRequest(List<string> jsonMessages)
    {
        var path = "/user";
        var pageSize = DefaultPageSize;
        string? token = null;
        if (Body(jsonMessages) is { } root)
        {
            if (root.TryGetProperty("path", out var p) && p.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(p.GetString()))
                path = p.GetString()!.Trim();
            if (root.TryGetProperty("pageSize", out var s) && s.ValueKind == JsonValueKind.Number && s.TryGetInt32(out var sv) && sv > 0)
                pageSize = Math.Min(sv, MaxPageSize);
            if (root.TryGetProperty("pageToken", out var t) && t.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(t.GetString()))
                token = t.GetString();
        }
        return (path, pageSize, token);
    }

    /// <summary>Router path and interval of a <c>Routees</c> request.</summary>
    internal static (string? Path, TimeSpan Interval) ReadRouteesRequest(List<string> jsonMessages)
    {
        string? path = null;
        var interval = DefaultIntervalMs;
        if (Body(jsonMessages) is { } root)
        {
            if (root.TryGetProperty("path", out var p) && p.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(p.GetString()))
                path = p.GetString()!.Trim();
            if (root.TryGetProperty("intervalMs", out var i) && i.ValueKind == JsonValueKind.Number && i.TryGetInt32(out var iv))
                interval = Math.Clamp(iv, 100, 60_000);
        }
        return (path, TimeSpan.FromMilliseconds(interval));
    }

    private static JsonElement? Body(List<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return null;
        try
        {
            using var doc = JsonDocument.Parse(body);
            return doc.RootElement.ValueKind == JsonValueKind.Object ? doc.RootElement.Clone() : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The routers under the requested actor, in ordinal path order, from
    /// after the page token on. The token is the path of the last router on
    /// the page: a position in a stable order, never an offset.
    /// </summary>
    internal static RouterPage List(ExtendedActorSystem system, ActorTree tree, string path, int pageSize, string? pageToken)
    {
        if (tree.Resolve(path) is not { } from) return new RouterPage(null, [], null);
        var routers = ActorTree.Subtree(from)
            .Select(actor => (Actor: actor, Path: actor.Path.ToStringWithoutAddress(), Config: RouterConfigOf(actor)))
            .Where(r => r.Config is not null && (pageToken is null || string.CompareOrdinal(r.Path, pageToken) > 0))
            .OrderBy(r => r.Path, StringComparer.Ordinal)
            .Take(pageSize + 1)
            .ToList();
        var more = routers.Count > pageSize;
        if (more) routers.RemoveAt(pageSize);
        return new RouterPage(
            from.Path.ToStringWithoutAddress(),
            [.. routers.Select(r => Describe(system, r.Actor, r.Path, r.Config!))],
            more ? routers[^1].Path : null);
    }

    internal static InvokeResult ListResult(ExtendedActorSystem system, ActorTree tree, List<string> jsonMessages)
    {
        var (path, pageSize, token) = ReadListRequest(jsonMessages);
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var page = List(system, tree, path, pageSize, token);
        return new InvokeResult(
            Response: JsonSerializer.Serialize(page, RouterJson.Default.RouterPage),
            DurationMs: watch.ElapsedMilliseconds,
            // No such actor is an answer, not a failure of the call.
            Status: page.Under is null ? "NotFound" : "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["routers"] = page.Routers.Count.ToString(CultureInfo.InvariantCulture),
            });
    }

    /// <summary>The actor's router configuration, or null when it is no router.</summary>
    internal static RouterConfig? RouterConfigOf(ActorRefWithCell actor)
    {
        try
        {
            return actor.Underlying.Props?.RouterConfig is { } config && config is not NoRouter ? config : null;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // An actor not yet created has no props to read.
            return null;
        }
    }

    private static RouterInfo Describe(ExtendedActorSystem system, ActorRefWithCell actor, string path, RouterConfig config)
    {
        var routees = config switch
        {
            // A pool's routees are its children, as many as there are now.
            Pool => actor.Children.Count(),
            Group group => Try(() => group.GetPaths(system).Count()),
            _ => null,
        };
        return new RouterInfo(
            Path: path,
            RouterType: config.GetType().FullName ?? config.GetType().Name,
            Kind: config switch { Pool => "pool", Group => "group", _ => "other" },
            Routees: routees,
            Resizable: config is Pool { Resizer: not null });
    }

    private static int? Try(Func<int> f)
    {
        try { return f(); }
        catch (Exception ex) when (ex is not OutOfMemoryException) { return null; }
    }

    /// <summary>
    /// A report per interval until cancelled: the router's routees as it
    /// names them now, and what each got. Where the router does not exist,
    /// one frame that says so, and the end.
    /// </summary>
    internal static async IAsyncEnumerable<string> RouteesAsync(
        ExtendedActorSystem system, BowireAkkaExtension extension, List<string> jsonMessages,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var (path, interval) = ReadRouteesRequest(jsonMessages);
        var router = extension.Tree.Resolve(path);
        var config = router is null ? null : RouterConfigOf(router);
        if (router is null || config is null)
        {
            yield return JsonSerializer.Serialize(
                new RouterUnavailable(path, path is null ? "The request names no router." : $"No router at {path}."),
                RouterJson.Default.RouterUnavailable);
            yield break;
        }

        var routerPath = router.Path.ToStringWithoutAddress();
        var counter = extension.StartCounting();
        try
        {
            var totals = new Dictionary<string, long>(StringComparer.Ordinal);
            using var timer = new PeriodicTimer(interval);
            while (true)
            {
                try
                {
                    if (!await timer.WaitForNextTickAsync(ct).ConfigureAwait(false)) yield break;
                }
                catch (OperationCanceledException) { yield break; }

                // Counted until now; the routees asked for after, so one that
                // joined in the meantime shows with what it got.
                var counted = counter.Drain().ToDictionary(c => c.Path, c => c.Messages, StringComparer.Ordinal);
                IReadOnlyList<IActorRef>? members;
                try
                {
                    members = await RouteesOf(router, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { yield break; }
                if (members is null)
                {
                    yield return JsonSerializer.Serialize(
                        new RouterUnavailable(routerPath, $"{routerPath} did not name its routees; it may have stopped."),
                        RouterJson.Default.RouterUnavailable);
                    yield break;
                }

                var loads = new List<RouteeLoad>(members.Count);
                foreach (var routee in members)
                {
                    var full = routee.Path.ToString();
                    var tapped = extension.IsTapped(full);
                    long? messages = null, total = null;
                    if (tapped)
                    {
                        messages = counted.TryGetValue(full, out var n) ? n : 0;
                        total = (totals.TryGetValue(full, out var t) ? t : 0) + messages.Value;
                        totals[full] = total.Value;
                    }
                    loads.Add(new RouteeLoad(
                        Path: routee.Path.ToStringWithoutAddress(),
                        Messages: messages,
                        Total: total,
                        MailboxDepth: routee is ActorRefWithCell cell ? cell.Underlying.NumberOfMessages : null,
                        Tapped: tapped));
                }
                yield return JsonSerializer.Serialize(
                    new RouteesReport(DateTime.UtcNow, routerPath, config.GetType().FullName ?? config.GetType().Name,
                        [.. loads.OrderBy(l => l.Path, StringComparer.Ordinal)]),
                    RouterJson.Default.RouteesReport);
            }
        }
        finally
        {
            extension.StopCounting(counter);
        }
    }

    // The router's own answer to GetRoutees: the routees it sends to now. A
    // group's selections are resolved to the actors they name; null when the
    // router does not answer.
    private static async Task<IReadOnlyList<IActorRef>?> RouteesOf(IActorRef router, CancellationToken ct)
    {
        Routees answer;
        try
        {
            answer = await router.Ask<Routees>(GetRoutees.Instance, RouteesAnswer, ct).ConfigureAwait(false);
        }
        catch (AskTimeoutException)
        {
            return null;
        }
        var actors = new List<IActorRef>();
        foreach (var member in answer.Members)
        {
            switch (member)
            {
                case ActorRefRoutee r:
                    actors.Add(r.Actor);
                    break;
                case ActorSelectionRoutee s:
                    try
                    {
                        actors.Add(await s.Selection.ResolveOne(RouteesAnswer, ct).ConfigureAwait(false));
                    }
                    catch (ActorNotFoundException)
                    {
                        // A group path nobody answers at: nothing to show for it.
                    }
                    break;
            }
        }
        return actors;
    }
}

/// <summary>A page of routers (#108), in path order.</summary>
/// <param name="Under">The actor whose subtree was searched; null when it does not exist.</param>
/// <param name="Routers">The routers on this page.</param>
/// <param name="NextPageToken">Where the next page starts; null on the last.</param>
public sealed record RouterPage(string? Under, IReadOnlyList<RouterInfo> Routers, string? NextPageToken);

/// <summary>One router actor (#108).</summary>
/// <param name="Path">Its path from the root.</param>
/// <param name="RouterType">Its router configuration, e.g. <c>Akka.Routing.RoundRobinPool</c>.</param>
/// <param name="Kind"><c>pool</c> (it creates its routees as children), <c>group</c> (it sends to actors by path) or <c>other</c>.</param>
/// <param name="Routees">A pool's children now, or the paths a group names.</param>
/// <param name="Resizable">Whether a resizer changes a pool's size.</param>
public sealed record RouterInfo(string Path, string RouterType, string Kind, int? Routees, bool Resizable);

/// <summary>One report of <c>Routers/Routees</c> (#108).</summary>
/// <param name="Timestamp">When it was taken.</param>
/// <param name="Router">The router's path.</param>
/// <param name="RouterType">Its router configuration.</param>
/// <param name="Routees">Its routees, in path order.</param>
public sealed record RouteesReport(DateTime Timestamp, string Router, string RouterType, IReadOnlyList<RouteeLoad> Routees);

/// <summary>One routee in a <see cref="RouteesReport"/>.</summary>
/// <param name="Path">Its path from the root.</param>
/// <param name="Messages">Messages it got in the interval; null when its mailbox is no tap.</param>
/// <param name="Total">Messages since the stream opened; null when its mailbox is no tap.</param>
/// <param name="MailboxDepth">Messages waiting in its mailbox; null for a routee in another process.</param>
/// <param name="Tapped">Whether its mailbox is a tap, so its messages are counted.</param>
public sealed record RouteeLoad(string Path, long? Messages, long? Total, int? MailboxDepth, bool Tapped);

/// <summary>Why a <c>Routees</c> stream has nothing to report.</summary>
/// <param name="Path">The router asked for.</param>
/// <param name="Reason">What is missing.</param>
public sealed record RouterUnavailable(string? Path, string Reason);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(RouterPage))]
[JsonSerializable(typeof(RouteesReport))]
[JsonSerializable(typeof(RouterUnavailable))]
internal sealed partial class RouterJson : JsonSerializerContext;
