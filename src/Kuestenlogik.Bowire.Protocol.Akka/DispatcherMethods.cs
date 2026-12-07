// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Dispatch;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The <c>Dispatchers</c> service (#108): <c>List</c>, the dispatchers in use
/// a page at a time, and <c>Load</c>, the same sampled per interval with the
/// .NET thread pool's busy and idle threads.
/// </summary>
/// <remarks>
/// A dispatcher is in use when an actor runs on it; one only configured is
/// not created by Akka and so not shown. Most executors run on the .NET
/// thread pool, whose threads all dispatchers on it share: its busy and idle
/// threads are reported once, for the process. A fork-join executor and a
/// pinned dispatcher run on threads of their own, which Akka does not expose
/// per thread; their count is reported, and how many of their actors have
/// messages waiting tells how busy they are.
/// </remarks>
internal static class DispatcherMethods
{
    internal const string ServiceName = "Dispatchers";
    internal const string ListMethodName = "List";
    internal const string LoadMethodName = "Load";

    internal const int DefaultPageSize = 100;
    internal const int MaxPageSize = 1000;
    internal const int DefaultIntervalMs = 2000;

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
                InputType: new BowireMessageInfo("DispatchersRequest", $"{ServiceName}.DispatchersRequest",
                [
                    new BowireFieldInfo("pageSize", 1, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"Dispatchers per page (1-{MaxPageSize}, default {DefaultPageSize}).",
                    },
                    new BowireFieldInfo("pageToken", 2, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = "The nextPageToken of the previous page, to go on from there.",
                    },
                ]),
                OutputType: new BowireMessageInfo("DispatcherPage", $"{ServiceName}.DispatcherPage", []),
                MethodType: "Unary")
            {
                Summary = "The dispatchers actors run on, in id order: executor, threads, throughput, how many actors run on each, how many have messages waiting and how many messages wait.",
            },
            new BowireMethodInfo(
                Name: LoadMethodName,
                FullName: $"{ServiceName}/{LoadMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("LoadRequest", $"{ServiceName}.LoadRequest",
                [
                    new BowireFieldInfo("intervalMs", 1, "int32", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
                    {
                        Description = $"How often a sample is sent, in milliseconds (100-60000, default {DefaultIntervalMs}).",
                    },
                    new BowireFieldInfo("ids", 2, "string", "repeated", IsMap: false, IsRepeated: true, MessageType: null, EnumValues: null)
                    {
                        Description = "Only these dispatchers, by id (e.g. akka.actor.default-dispatcher); all when empty.",
                    },
                ]),
                OutputType: new BowireMessageInfo("DispatcherLoad", $"{ServiceName}.DispatcherLoad", []),
                MethodType: "ServerStreaming")
            {
                Summary = "The dispatchers sampled per interval, with the .NET thread pool's busy and idle threads, the work items queued for it and those it completed in the interval.",
            },
        ]);

    internal static bool IsDispatchers(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    /// <summary>Page size and token of a <c>List</c> request; what is missing or wrong takes the default.</summary>
    internal static (int PageSize, string? PageToken) ReadListRequest(List<string> jsonMessages)
    {
        var pageSize = DefaultPageSize;
        string? token = null;
        if (Body(jsonMessages) is { } root)
        {
            if (root.TryGetProperty("pageSize", out var s) && s.ValueKind == JsonValueKind.Number && s.TryGetInt32(out var sv) && sv > 0)
                pageSize = Math.Min(sv, MaxPageSize);
            if (root.TryGetProperty("pageToken", out var t) && t.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(t.GetString()))
                token = t.GetString();
        }
        return (pageSize, token);
    }

    /// <summary>Interval and dispatcher ids of a <c>Load</c> request.</summary>
    internal static (TimeSpan Interval, IReadOnlyList<string> Ids) ReadLoadRequest(List<string> jsonMessages)
    {
        var interval = DefaultIntervalMs;
        List<string> ids = [];
        if (Body(jsonMessages) is { } root)
        {
            if (root.TryGetProperty("intervalMs", out var i) && i.ValueKind == JsonValueKind.Number && i.TryGetInt32(out var iv))
                interval = Math.Clamp(iv, 100, 60_000);
            ids = [.. RequestBody.Strings(root, "ids").Where(id => !string.IsNullOrWhiteSpace(id)).Select(id => id.Trim())];
        }
        return (TimeSpan.FromMilliseconds(interval), ids);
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
    /// The dispatchers actors run on now, in ordinal id order. One walk of
    /// the actor hierarchy; nothing is kept between calls.
    /// </summary>
    internal static List<DispatcherInfo> Sample(ExtendedActorSystem system)
    {
        var root = (ActorRefWithCell)system.Provider.RootGuardian;
        var seen = new Dictionary<MessageDispatcher, (MessageDispatcher Dispatcher, int Actors, int Waiting, long Queued)>(ReferenceEqualityComparer.Instance);
        foreach (var actor in ActorTree.Subtree(root))
        {
            if (actor.Underlying is not ActorCell cell) continue;
            var dispatcher = cell.Dispatcher;
            var queued = cell.NumberOfMessages;
            seen.TryGetValue(dispatcher, out var entry);
            seen[dispatcher] = (dispatcher, entry.Actors + 1, entry.Waiting + (queued > 0 ? 1 : 0), entry.Queued + queued);
        }
        return [.. seen.Values
            .Select(e => Describe(e.Dispatcher, e.Actors, e.Waiting, e.Queued))
            .OrderBy(d => d.Id, StringComparer.Ordinal)];
    }

    /// <summary>
    /// The dispatcher's id, or for one without (#160) its type and instance.
    /// </summary>
    /// <remarks>
    /// A dispatcher its configurator builds directly, not looked up by path,
    /// has no id: Akka.TestKit's <c>CallingThreadDispatcher</c> is one. The id
    /// made for it stays the same while the dispatcher lives, so the list still
    /// pages by id and <c>Load</c> still finds it by id.
    /// </remarks>
    internal static string IdOf(MessageDispatcher dispatcher) =>
        dispatcher.Id ?? string.Create(CultureInfo.InvariantCulture,
            $"{dispatcher.GetType().FullName}@{RuntimeHelpers.GetHashCode(dispatcher):x8}");

    private static DispatcherInfo Describe(MessageDispatcher dispatcher, int actors, int waiting, long queued)
    {
        var config = dispatcher.Configurator?.Config;
        var executor = Read(() => config?.GetString("executor", null)) ?? "default-executor";
        var pinned = dispatcher is PinnedDispatcher;
        var forkJoin = string.Equals(executor, "fork-join-executor", StringComparison.Ordinal);
        var threads = pinned ? actors : forkJoin ? ForkJoinThreads(config) : (int?)null;
        return new DispatcherInfo(
            Id: IdOf(dispatcher),
            Type: dispatcher.GetType().FullName ?? dispatcher.GetType().Name,
            Executor: executor,
            Threads: pinned || forkJoin ? "dedicated" : string.Equals(executor, "current-context-executor", StringComparison.Ordinal) ? "synchronization-context" : "dotnet-thread-pool",
            DedicatedThreads: threads,
            Throughput: dispatcher.Throughput,
            Actors: actors,
            ActorsWithMessages: waiting,
            QueuedMessages: queued);
    }

    // As the fork-join executor sizes its pool: the processor count times the
    // factor, rounded up, kept between the minimum and the maximum.
    private static int? ForkJoinThreads(global::Akka.Configuration.Config? config)
    {
        if (config is null) return null;
        return Read<int?>(() =>
        {
            var min = config.GetInt("fork-join-executor.parallelism-min", 0);
            var factor = config.GetDouble("fork-join-executor.parallelism-factor", 1.0);
            var max = config.GetInt("fork-join-executor.parallelism-max", 0);
            var wanted = (int)Math.Ceiling(Environment.ProcessorCount * factor);
            return max >= min && max > 0 ? Math.Clamp(wanted, min, max) : Math.Max(wanted, min);
        });
    }

    private static T? Read<T>(Func<T?> f)
    {
        try { return f(); }
        catch (Exception ex) when (ex is not OutOfMemoryException) { return default; }
    }

    internal static DispatcherPage List(ExtendedActorSystem system, int pageSize, string? pageToken)
    {
        var all = Sample(system)
            .Where(d => pageToken is null || string.CompareOrdinal(d.Id, pageToken) > 0)
            .Take(pageSize + 1)
            .ToList();
        var more = all.Count > pageSize;
        if (more) all.RemoveAt(pageSize);
        return new DispatcherPage(all, more ? all[^1].Id : null);
    }

    internal static InvokeResult ListResult(ExtendedActorSystem system, List<string> jsonMessages)
    {
        var (pageSize, token) = ReadListRequest(jsonMessages);
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var page = List(system, pageSize, token);
        return new InvokeResult(
            Response: JsonSerializer.Serialize(page, DispatcherJson.Default.DispatcherPage),
            DurationMs: watch.ElapsedMilliseconds,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["dispatchers"] = page.Dispatchers.Count.ToString(CultureInfo.InvariantCulture),
            });
    }

    /// <summary>The .NET thread pool as it is now; <paramref name="completedBefore"/> is the count of the previous sample.</summary>
    internal static ThreadPoolLoad ThreadPoolNow(long completedBefore)
    {
        ThreadPool.GetMaxThreads(out var maxWorkers, out _);
        ThreadPool.GetAvailableThreads(out var availableWorkers, out _);
        var threads = ThreadPool.ThreadCount;
        // Busy: worker threads taken out of what may run; idle: those alive and not busy.
        var busy = Math.Max(0, maxWorkers - availableWorkers);
        var completed = ThreadPool.CompletedWorkItemCount;
        return new ThreadPoolLoad(
            Threads: threads,
            Busy: Math.Min(busy, threads),
            Idle: Math.Max(0, threads - busy),
            MaxThreads: maxWorkers,
            QueuedWorkItems: ThreadPool.PendingWorkItemCount,
            CompletedWorkItems: Math.Max(0, completed - completedBefore));
    }

    /// <summary>A sample per interval until cancelled.</summary>
    internal static async IAsyncEnumerable<string> LoadAsync(
        ExtendedActorSystem system, List<string> jsonMessages,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var (interval, ids) = ReadLoadRequest(jsonMessages);
        var wanted = ids.Count == 0 ? null : new HashSet<string>(ids, StringComparer.Ordinal);
        var completed = ThreadPool.CompletedWorkItemCount;
        using var timer = new PeriodicTimer(interval);
        while (true)
        {
            try
            {
                if (!await timer.WaitForNextTickAsync(ct).ConfigureAwait(false)) yield break;
            }
            catch (OperationCanceledException) { yield break; }

            var pool = ThreadPoolNow(completed);
            completed += pool.CompletedWorkItems;
            var dispatchers = Sample(system).Where(d => wanted is null || wanted.Contains(d.Id)).ToList();
            yield return JsonSerializer.Serialize(new DispatcherLoad(DateTime.UtcNow, pool, dispatchers), DispatcherJson.Default.DispatcherLoad);
        }
    }
}

/// <summary>A page of dispatchers (#108), in id order.</summary>
/// <param name="Dispatchers">The dispatchers on this page.</param>
/// <param name="NextPageToken">Where the next page starts; null on the last.</param>
public sealed record DispatcherPage(IReadOnlyList<DispatcherInfo> Dispatchers, string? NextPageToken);

/// <summary>One dispatcher actors run on (#108).</summary>
/// <param name="Id">Its id, the configuration path, e.g. <c>akka.actor.default-dispatcher</c>; for a dispatcher without one, its type and instance (#160).</param>
/// <param name="Type">Its type, e.g. <c>Akka.Dispatch.Dispatcher</c>.</param>
/// <param name="Executor">The executor its configuration names.</param>
/// <param name="Threads">Whose threads it runs on: <c>dotnet-thread-pool</c>, <c>dedicated</c> or <c>synchronization-context</c>.</param>
/// <param name="DedicatedThreads">How many threads of its own it has, for a fork-join executor or a pinned dispatcher.</param>
/// <param name="Throughput">Messages an actor processes before it yields its thread.</param>
/// <param name="Actors">Actors running on it.</param>
/// <param name="ActorsWithMessages">Those with messages waiting.</param>
/// <param name="QueuedMessages">Messages waiting in their mailboxes.</param>
public sealed record DispatcherInfo(
    string Id,
    string Type,
    string Executor,
    string Threads,
    int? DedicatedThreads,
    int Throughput,
    int Actors,
    int ActorsWithMessages,
    long QueuedMessages);

/// <summary>The .NET thread pool, shared by every dispatcher on it (#108).</summary>
/// <param name="Threads">Worker threads alive.</param>
/// <param name="Busy">Of those, how many are busy.</param>
/// <param name="Idle">How many are idle.</param>
/// <param name="MaxThreads">The most worker threads the pool may have.</param>
/// <param name="QueuedWorkItems">Work items waiting for a thread.</param>
/// <param name="CompletedWorkItems">Work items completed since the previous sample.</param>
public sealed record ThreadPoolLoad(int Threads, int Busy, int Idle, int MaxThreads, long QueuedWorkItems, long CompletedWorkItems);

/// <summary>One sample of <c>Dispatchers/Load</c> (#108).</summary>
/// <param name="Timestamp">When it was taken.</param>
/// <param name="ThreadPool">The .NET thread pool.</param>
/// <param name="Dispatchers">The dispatchers in use, in id order.</param>
public sealed record DispatcherLoad(DateTime Timestamp, ThreadPoolLoad ThreadPool, IReadOnlyList<DispatcherInfo> Dispatchers);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(DispatcherPage))]
[JsonSerializable(typeof(DispatcherLoad))]
internal sealed partial class DispatcherJson : JsonSerializerContext;
