// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Akka.Persistence;
using Akka.Persistence.Journal;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Bowire.Protocol.Akka.Persistence.Tests;

/// <summary>
/// #106 — the journal, the snapshot and the recovery of persistent actors,
/// read through the <c>Persistence</c> service. The same tests run against
/// the in-memory journal and a SQL journal on SQLite. Waits are the actors'
/// own answers and the streams' own frames.
/// </summary>
public abstract class JournalTests : AkkaTestKit
{
    protected static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly string _kind;
    private readonly Config _plugins;

    /// <param name="kind">The journal's kind, in the systems' names.</param>
    /// <param name="journal">The journal, read journal and snapshot store of <c>Sys</c>.</param>
    /// <param name="plugins">The journal plugins' own configuration, as their host would add it.</param>
    protected JournalTests(string kind, string journal, Config plugins) : base("pj-" + kind, Hocon(journal, plugins, readJournal: true))
    {
        _kind = kind;
        _plugins = plugins;
    }

    /// <summary>The journal, read journal and snapshot store for one more system, with a store of its own.</summary>
    protected abstract string Journal();

    private static Config Hocon(string journal, Config plugins, bool readJournal) =>
        ConfigurationFactory.ParseString($$"""
            akka.loglevel = WARNING
            akka.actor.bowire-tap.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
            {{journal}}
            {{(readJournal ? "" : "bowire.akka.persistence.read-journal = \"\"")}}
            """).WithFallback(plugins);

    private static BowireAkkaProtocol Plugin(ActorSystem system)
    {
        var services = new ServiceCollection().AddSingleton(system).AddBowireAkkaPersistence();
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(services.BuildServiceProvider());
        return protocol;
    }

    private static async Task<JsonElement> Call(ActorSystem system, string method, string body, string status = "OK")
    {
        var result = await Plugin(system).InvokeAsync("akka://embedded", PersistenceMethods.ServiceName, method, [body], false, ct: Ct);
        Assert.True(status == result.Status, $"{result.Status}: {result.Response}");
        using var doc = JsonDocument.Parse(result.Response!);
        return doc.RootElement.Clone();
    }

    private static IAsyncEnumerator<string> Follow(ActorSystem system, string method, string body) =>
        Plugin(system).InvokeStreamAsync("akka://embedded", PersistenceMethods.ServiceName, method, [body], false, ct: Ct).GetAsyncEnumerator(Ct);

    private static async Task<JsonElement> Next(IAsyncEnumerator<string> stream)
    {
        Assert.True(await stream.MoveNextAsync());
        using var doc = JsonDocument.Parse(stream.Current);
        return doc.RootElement.Clone();
    }

    // A ship that writes what it is told to log, with its tags, and answers once written.
    // Named after its id unless told otherwise.
    private static IActorRef Ship(ActorSystem system, string id, bool tapped = false, string? name = null)
    {
        var props = Props.Create(() => new ShipActor(id));
        return system.ActorOf(tapped ? props.WithMailbox("akka.actor.bowire-tap") : props, name ?? id);
    }

    private static async Task WriteLog(IActorRef ship, params string[] entries)
    {
        foreach (var entry in entries) await ship.Ask<long>(new LogEntry(entry, []), Ct);
    }

    private static List<long> Sequence(JsonElement page) =>
        [.. page.GetProperty("events").EnumerateArray().Select(e => e.GetProperty("sequenceNr").GetInt64())];

    private static string? Token(JsonElement page) =>
        page.TryGetProperty("nextPageToken", out var t) ? t.GetString() : null;

    [Fact]
    public async Task Without_A_Read_Journal_The_Answer_Says_What_To_Set()
    {
        var system = Another("pj-off-" + _kind, Hocon(Journal(), _plugins, readJournal: false));
        var answer = await Call(system, PersistenceMethods.PersistenceIdsMethodName, "{}", BowireStreamErrorKinds.NotConfigured);
        Assert.Contains("bowire.akka.persistence.read-journal", answer.GetProperty("reason").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_Persistence_Ids_Come_In_Ordinal_Pages_And_A_New_One_Never_Shifts_Them()
    {
        var system = Sys;
        foreach (var id in new[] { "ship-c", "ship-a", "ship-d", "ship-b" }) await WriteLog(Ship(system, id), "moored");

        var seen = new List<string>();
        string? token = null;
        do
        {
            var body = token is null ? """{ "pageSize": 2 }""" : $$"""{ "pageSize": 2, "pageToken": "{{token}}" }""";
            var page = await Call(system, PersistenceMethods.PersistenceIdsMethodName, body);
            seen.AddRange(page.GetProperty("persistenceIds").EnumerateArray().Select(i => i.GetString()!));
            token = Token(page);
            // Written between two pages, before the token: not seen, and nothing seen twice.
            if (token is not null && !seen.Contains("ship-0")) await WriteLog(Ship(system, "ship-0"), "moored");
        }
        while (token is not null);

        Assert.Equal(["ship-a", "ship-b", "ship-c", "ship-d"], seen);
    }

    [Fact]
    public async Task The_Events_Of_An_Id_Come_In_Pages_With_Type_Json_Time_And_Tags()
    {
        var system = Sys;
        var ship = Ship(system, "nordstern");
        var before = DateTime.UtcNow.AddSeconds(-1);
        await ship.Ask<long>(new LogEntry("left port", ["voyage"]), Ct);
        await WriteLog(ship, "course 270", "course 280", "arrived");

        var first = await Call(system, PersistenceMethods.EventsMethodName, """{ "persistenceId": "nordstern", "pageSize": 3 }""");
        Assert.Equal([1L, 2L, 3L], Sequence(first));
        var left = first.GetProperty("events")[0];
        Assert.Equal(typeof(Logged).FullName, left.GetProperty("eventType").GetString());
        Assert.Equal("left port", left.GetProperty("event").GetProperty("Entry").GetString());
        Assert.InRange(left.GetProperty("timestamp").GetDateTime(), before, DateTime.UtcNow.AddSeconds(1));
        Assert.Equal(["voyage"], left.GetProperty("tags").EnumerateArray().Select(t => t.GetString()));

        Assert.Equal("3", Token(first));
        var rest = await Call(system, PersistenceMethods.EventsMethodName, """{ "persistenceId": "nordstern", "pageSize": 3, "pageToken": "3" }""");
        Assert.Equal([4L], Sequence(rest));
        Assert.Null(Token(rest));
    }

    [Fact]
    public async Task An_Events_Call_Without_An_Id_Is_Refused()
    {
        var system = Sys;
        var answer = await Call(system, PersistenceMethods.EventsMethodName, "{}", PersistenceMethods.InvalidArgument);
        Assert.Contains("persistenceId", answer.GetProperty("reason").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Following_An_Id_Resumes_After_The_Page_Token_And_Goes_On_Live()
    {
        var system = Sys;
        var ship = Ship(system, "albatros");
        await WriteLog(ship, "one", "two", "three");
        var page = await Call(system, PersistenceMethods.EventsMethodName, """{ "persistenceId": "albatros", "pageSize": 2 }""");

        await using var stream = Follow(system, PersistenceMethods.FollowEventsMethodName,
            $$"""{ "persistenceId": "albatros", "pageToken": "{{Token(page)}}" }""");
        Assert.Equal(3, (await Next(stream)).GetProperty("sequenceNr").GetInt64());

        await WriteLog(ship, "four");
        var live = await Next(stream);
        Assert.Equal(4, live.GetProperty("sequenceNr").GetInt64());
        Assert.Equal("four", live.GetProperty("event").GetProperty("Entry").GetString());
    }

    [Fact]
    public async Task The_Events_Of_A_Tag_Come_In_Pages_And_Following_Resumes_After_The_Token()
    {
        var system = Sys;
        var a = Ship(system, "kogge-a");
        var b = Ship(system, "kogge-b");
        await a.Ask<long>(new LogEntry("a1", ["cargo"]), Ct);
        await b.Ask<long>(new LogEntry("b1", ["cargo"]), Ct);
        await a.Ask<long>(new LogEntry("a2", []), Ct);
        await b.Ask<long>(new LogEntry("b2", ["cargo"]), Ct);

        var first = await Call(system, PersistenceMethods.TaggedMethodName, """{ "tag": "cargo", "pageSize": 2 }""");
        var entries = first.GetProperty("events").EnumerateArray().Select(e => e.GetProperty("event").GetProperty("Entry").GetString()).ToList();
        Assert.Equal(["a1", "b1"], entries);
        var token = Token(first);
        Assert.NotNull(token);

        await using var stream = Follow(system, PersistenceMethods.FollowTaggedMethodName, $$"""{ "tag": "cargo", "pageToken": "{{token}}" }""");
        Assert.Equal("b2", (await Next(stream)).GetProperty("event").GetProperty("Entry").GetString());
        await a.Ask<long>(new LogEntry("a3", ["cargo"]), Ct);
        Assert.Equal("a3", (await Next(stream)).GetProperty("event").GetProperty("Entry").GetString());
    }

    [Fact]
    public async Task The_Latest_Snapshot_Shows_Its_Sequence_Number_And_State()
    {
        var system = Sys;
        var ship = Ship(system, "seeadler");
        // #145 — the ship has recovered, so the journal and the snapshot store
        // have set up their tables: the first read no longer races their setup.
        await ship.Ask<long>(HowFar.Instance, Ct);
        var none = await Call(system, PersistenceMethods.SnapshotMethodName, """{ "persistenceId": "seeadler" }""");
        Assert.False(none.GetProperty("found").GetBoolean());

        await WriteLog(ship, "one", "two");
        await ship.Ask<long>(TakeSnapshot.Instance, Ct);
        await WriteLog(ship, "three");

        var snapshot = await Call(system, PersistenceMethods.SnapshotMethodName, """{ "persistenceId": "seeadler" }""");
        Assert.True(snapshot.GetProperty("found").GetBoolean());
        Assert.Equal(2, snapshot.GetProperty("sequenceNr").GetInt64());
        Assert.Equal(typeof(ShipState).FullName, snapshot.GetProperty("snapshotType").GetString());
        Assert.Equal(2, snapshot.GetProperty("snapshot").GetProperty("Entries").GetArrayLength());
    }

    [Fact]
    public async Task A_Recovery_Shows_Its_Start_And_Its_End_With_The_Events_Replayed()
    {
        var system = Sys;
        var ship = Ship(system, "gorch", tapped: true);
        await WriteLog(ship, "one", "two");
        await ship.Ask<long>(TakeSnapshot.Instance, Ct);
        await WriteLog(ship, "three");
        await ship.GracefulStop(TimeSpan.FromSeconds(10));

        // Cancelled on the way out, so a failure here is reported as itself
        // and not as the disposal of a stream with a read still open.
        using var reading = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        await using var stream = Plugin(system).InvokeStreamAsync("akka://embedded", PersistenceMethods.ServiceName,
            PersistenceMethods.RecoveriesMethodName, ["""{ "paths": ["/user/gorch-again"] }"""], false, ct: reading.Token).GetAsyncEnumerator(reading.Token);
        var started = stream.MoveNextAsync().AsTask();
        try
        {
            // The stream watches once the extension says so: then the ship comes
            // back, under a name of its own: the old one is free only once the
            // guardian has handled the stop, which GracefulStop does not wait for.
            await BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).WhenWatching(true, Ct);
            var again = Ship(system, "gorch", tapped: true, name: "gorch-again");
            Assert.Equal(3, await again.Ask<long>(HowFar.Instance, Ct));
            Assert.True(await started);
        }
        catch
        {
            await reading.CancelAsync();
            try { await started; } catch (OperationCanceledException) { }
            throw;
        }
        Assert.Equal(RecoveryPhases.Started, JsonDocument.Parse(stream.Current).RootElement.GetProperty("phase").GetString());
        var done = await Next(stream);
        Assert.Equal(RecoveryPhases.Completed, done.GetProperty("phase").GetString());
        Assert.Equal("gorch", done.GetProperty("persistenceId").GetString());
        Assert.Equal(2, done.GetProperty("snapshotSequenceNr").GetInt64());
        Assert.Equal(1, done.GetProperty("replayed").GetInt64());
        Assert.Equal(3, done.GetProperty("highestSequenceNr").GetInt64());
        Assert.True(done.GetProperty("durationMs").GetDouble() >= 0);
    }

    [Fact]
    public async Task The_Persistence_Methods_Are_Offered()
    {
        var system = Sys;
        var services = await Plugin(system).DiscoverAsync("akka://embedded", false, Ct);
        var methods = Assert.Single(services, s => s.Name == PersistenceMethods.ServiceName).Methods;
        Assert.Equal(
            ["PersistenceIds", "Events", "FollowEvents", "Tagged", "FollowTagged", "Snapshot", "Recoveries"],
            methods.Select(m => m.Name));
        Assert.Equal([false, false, true, false, true, false, true], methods.Select(m => m.ServerStreaming));
    }

    internal sealed record LogEntry(string Entry, IReadOnlyList<string> Tags);

    internal sealed record Logged(string Entry);

    internal sealed record ShipState(List<string> Entries);

    internal sealed class TakeSnapshot
    {
        public static readonly TakeSnapshot Instance = new();
    }

    internal sealed class HowFar
    {
        public static readonly HowFar Instance = new();
    }

#pragma warning disable CA1812 // instantiated by Akka via Props.Create
    private sealed class ShipActor : ReceivePersistentActor
    {
        private readonly List<string> _entries = [];
        private IActorRef? _snapshotFor;

        public ShipActor(string id)
        {
            PersistenceId = id;
            Recover<Logged>(e => _entries.Add(e.Entry));
            Recover<SnapshotOffer>(o => _entries.AddRange(((ShipState)o.Snapshot).Entries));
            Command<LogEntry>(cmd =>
            {
                object @event = new Logged(cmd.Entry);
                if (cmd.Tags.Count > 0) @event = new Tagged(@event, cmd.Tags);
                Persist(@event, _ =>
                {
                    _entries.Add(cmd.Entry);
                    Sender.Tell(LastSequenceNr);
                });
            });
            Command<TakeSnapshot>(_ =>
            {
                _snapshotFor = Sender;
                SaveSnapshot(new ShipState([.. _entries]));
            });
            Command<SaveSnapshotSuccess>(s => _snapshotFor?.Tell(s.Metadata.SequenceNr));
            Command<HowFar>(_ => Sender.Tell(LastSequenceNr));
        }

        public override string PersistenceId { get; }
    }
#pragma warning restore CA1812
}

/// <summary>Against Akka's in-memory journal and snapshot store.</summary>
public sealed class InMemoryJournalTests() : JournalTests("inmem", InMemory, global::Akka.Persistence.Query.InMemory.InMemoryReadJournal.DefaultConfiguration())
{
    // Held by the actor system: every system has a store of its own.
    private const string InMemory = """
        akka.persistence.journal.plugin = "akka.persistence.journal.inmem"
        akka.persistence.snapshot-store.plugin = "akka.persistence.snapshot-store.inmem"
        bowire.akka.persistence.read-journal = "akka.persistence.query.journal.inmem"
        """;

    protected override string Journal() => InMemory;
}

/// <summary>Against Akka.Persistence.Sql on an in-memory SQLite database, one per actor system.</summary>
public sealed class SqliteJournalTests : JournalTests
{
    // An in-memory SQLite database lives as long as one connection to it is open.
    private readonly List<SqliteConnection> _keepAlive;

    public SqliteJournalTests() : this([]) { }

    private SqliteJournalTests(List<SqliteConnection> keepAlive)
        : base("sqlite", Database(keepAlive), global::Akka.Persistence.Sql.SqlPersistence.DefaultConfiguration) =>
        _keepAlive = keepAlive;

    protected override string Journal() => Database(_keepAlive);

    // A database no other system, test or class shares.
    private static string Database(List<SqliteConnection> keepAlive)
    {
        var connection = $"Data Source=file:pj-{Guid.NewGuid():N}?mode=memory&cache=shared";
        var keep = new SqliteConnection(connection);
        keep.Open();
        keepAlive.Add(keep);
        return $$"""
            akka.persistence.journal.plugin = "akka.persistence.journal.sql"
            akka.persistence.journal.sql {
              connection-string = "{{connection}}"
              provider-name = "SQLite.MS"
              auto-initialize = true
            }
            akka.persistence.query.journal.sql {
              connection-string = "{{connection}}"
              provider-name = "SQLite.MS"
              refresh-interval = 100ms
            }
            akka.persistence.snapshot-store.plugin = "akka.persistence.snapshot-store.sql"
            akka.persistence.snapshot-store.sql {
              connection-string = "{{connection}}"
              provider-name = "SQLite.MS"
              auto-initialize = true
            }
            bowire.akka.persistence.read-journal = "akka.persistence.query.journal.sql"
            """;
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            // The systems first: their journals write to the databases until they end.
            await base.DisposeAsync();
        }
        finally
        {
            foreach (var keep in _keepAlive) await keep.DisposeAsync();
        }
    }
}
