// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// Actors starting, stopping, restarting and resuming (#101), from Akka's own
/// telemetry and the supervisors' failure log.
/// </summary>
public sealed class LifecycleTests
{
    private static readonly Config Telemetry = ConfigurationFactory.ParseString("akka.actor.telemetry.enabled = on");

    private static readonly string[] LifecycleMethodNames = ["Events", "Restarts"];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static (ActorSystem System, LifecycleTracker Tracker) Start(string name, bool telemetry = true)
    {
        var system = telemetry ? ActorSystem.Create(name, Telemetry) : ActorSystem.Create(name);
        return (system, BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).Lifecycle);
    }

    private static async Task<LifecycleEvent> Next(ChannelReader<LifecycleEvent> reader, string kind)
    {
        while (true)
        {
            var e = await reader.ReadAsync(Ct);
            if (e.Kind == kind) return e;
        }
    }

    private static async Task<IActorRef> Worker(ActorSystem system, Directive directive, string name = "sup")
    {
        var supervisor = system.ActorOf(Props.Create(() => new Supervisor(directive)), name);
        return await supervisor.Ask<IActorRef>(Supervisor.Spawn, Ct);
    }

    [Fact]
    public async Task A_Restart_Carries_The_Directive_And_The_Exception_And_Is_Counted()
    {
        var (system, tracker) = Start("lifecycle-restart");
        await using var _ = system.TerminatesOnDispose();
        var reader = tracker.Subscribe(new LifecycleFilter(["/user/sup/*"]), out var token)!;
        try
        {
            var worker = await Worker(system, Directive.Restart);
            var started = await Next(reader, LifecycleKinds.Started);
            Assert.Equal(worker.Path.ToString(), started.Path);
            Assert.Equal(typeof(Crane).FullName, started.ActorType);

            worker.Tell(Crane.Boom);
            var restarted = await Next(reader, LifecycleKinds.Restarted);
            Assert.Equal(worker.Path.ToString(), restarted.Path);
            Assert.Equal("Restart", restarted.Directive);
            Assert.Equal(typeof(InvalidOperationException).FullName, restarted.Failure!.Type);
            Assert.Equal(Crane.Jammed, restarted.Failure.Message);
            Assert.Contains(nameof(Crane), restarted.Failure.StackTrace, StringComparison.Ordinal);

            worker.Tell(Crane.Boom);
            await Next(reader, LifecycleKinds.Restarted);
            var counted = Assert.Single(tracker.Restarts(null, 0));
            Assert.Equal(2, counted.Restarts);
            Assert.Equal(typeof(Crane).FullName, counted.ActorType);
            Assert.Equal(2, tracker.RestartsOf(worker.Path.ToString()));
        }
        finally
        {
            tracker.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task A_Stop_The_Supervisor_Ordered_Carries_Its_Exception_And_A_Plain_Stop_None()
    {
        var (system, tracker) = Start("lifecycle-stop");
        await using var _ = system.TerminatesOnDispose();
        var reader = tracker.Subscribe(new LifecycleFilter(["/user/*/*"]), out var token)!;
        try
        {
            var failing = await Worker(system, Directive.Stop, "sup-stop");
            failing.Tell(Crane.Boom);
            var ordered = await Next(reader, LifecycleKinds.Stopped);
            Assert.Equal(failing.Path.ToString(), ordered.Path);
            Assert.Equal("Stop", ordered.Directive);
            Assert.Equal(Crane.Jammed, ordered.Failure!.Message);

            var quiet = await Worker(system, Directive.Stop, "sup-quiet");
            quiet.Tell(PoisonPill.Instance);
            var plain = await Next(reader, LifecycleKinds.Stopped);
            Assert.Equal(quiet.Path.ToString(), plain.Path);
            Assert.Null(plain.Directive);
            Assert.Null(plain.Failure);
        }
        finally
        {
            tracker.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task A_Resume_Names_The_Actor_Its_Type_And_The_Exception()
    {
        var (system, tracker) = Start("lifecycle-resume");
        await using var _ = system.TerminatesOnDispose();
        var reader = tracker.Subscribe(null, out var token)!;
        try
        {
            var worker = await Worker(system, Directive.Resume);
            worker.Tell(Crane.Boom);
            var resumed = await Next(reader, LifecycleKinds.Resumed);
            Assert.Equal(worker.Path.ToString(), resumed.Path);
            Assert.Equal(typeof(Crane).FullName, resumed.ActorType);
            Assert.Equal("Resume", resumed.Directive);
            Assert.Equal(Crane.Jammed, resumed.Failure!.Message);
            Assert.Empty(tracker.Restarts(null, 0));
        }
        finally
        {
            tracker.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task The_Filter_Keeps_Out_Other_Actor_Types()
    {
        var (system, tracker) = Start("lifecycle-filter");
        await using var _ = system.TerminatesOnDispose();
        var reader = tracker.Subscribe(new LifecycleFilter(actorTypes: ["Crane"]), out var token)!;
        try
        {
            // The supervisor starts first; the first event through is the crane's.
            var worker = await Worker(system, Directive.Restart);
            var first = await reader.ReadAsync(Ct);
            Assert.Equal(worker.Path.ToString(), first.Path);
            Assert.Equal(LifecycleKinds.Started, first.Kind);
        }
        finally
        {
            tracker.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task Restarts_Are_Counted_While_Nobody_Watches()
    {
        var (system, tracker) = Start("lifecycle-unwatched");
        await using var _ = system.TerminatesOnDispose();
        Assert.True(tracker.Start());
        var worker = await Worker(system, Directive.Restart);
        worker.Tell(Crane.Boom);
        // The reply comes from the restarted crane, so the restart was published before it.
        Assert.Equal(Crane.Pong, await worker.Ask<string>(Crane.Ping, Ct));

        // The listener takes events in order: once a later start is through, the restart is counted.
        var reader = tracker.Subscribe(new LifecycleFilter(["/user/marker"]), out var token)!;
        try
        {
            system.ActorOf(Props.Create(() => new Crane()), "marker");
            await Next(reader, LifecycleKinds.Started);
            var counted = Assert.Single(tracker.Restarts(null, 0));
            Assert.Equal(worker.Path.ToString(), counted.Path);
            Assert.Equal(1, counted.Restarts);
        }
        finally
        {
            tracker.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task Without_Telemetry_The_Calls_Say_What_Is_Missing()
    {
        var (system, tracker) = Start("lifecycle-off", telemetry: false);
        await using var _ = system.TerminatesOnDispose();
        Assert.False(tracker.Start());
        Assert.Null(tracker.Subscribe(null, out var none));
        Assert.Null(none);

        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));
        var restarts = await protocol.InvokeAsync("akka://embedded", "Lifecycle", "Restarts", ["{}"], false, ct: Ct);
        Assert.Equal("not-configured", restarts.Status);
        Assert.Contains("akka.actor.telemetry.enabled", restarts.Response, StringComparison.Ordinal);

        var frames = new List<string>();
        await foreach (var frame in protocol.InvokeStreamAsync("akka://embedded", "Lifecycle", "Events", ["{}"], false, ct: Ct))
            frames.Add(frame);
        var error = BowireStreamErrorEnvelope.TryRead(Assert.Single(frames));
        Assert.Equal(BowireStreamErrorKinds.NotConfigured, error!.Kind);
    }

    [Fact]
    public async Task The_Stream_Writes_Camel_Case_Json_Through_The_Protocol()
    {
        var (system, _) = Start("lifecycle-json");
        await using var __ = system.TerminatesOnDispose();
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));

        var services = await protocol.DiscoverAsync("akka://embedded", false, Ct);
        var lifecycle = Assert.Single(services, s => s.Name == "Lifecycle");
        Assert.Equal(LifecycleMethodNames, lifecycle.Methods.Select(m => m.Name));

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        await using var frames = protocol.InvokeStreamAsync("akka://embedded", "Lifecycle", "Events",
            ["""{ "paths": ["/user/json"] }"""], false, ct: cts.Token).GetAsyncEnumerator(cts.Token);
        // The iterator runs up to its first wait inside MoveNextAsync, and it
        // subscribes before that: when the call returns, the events are subscribed.
        var next = frames.MoveNextAsync();
        system.ActorOf(Props.Create(() => new Crane()), "json");
        Assert.True(await next);
        using var doc = JsonDocument.Parse(frames.Current);
        Assert.Equal("started", doc.RootElement.GetProperty("kind").GetString());
        Assert.EndsWith("/user/json", doc.RootElement.GetProperty("path").GetString(), StringComparison.Ordinal);
        Assert.False(doc.RootElement.TryGetProperty("directive", out _));
        await cts.CancelAsync();
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }

#pragma warning disable CA1812 // Akka instantiates these via Props.Create
    private sealed class Supervisor(Directive directive) : UntypedActor
    {
        public const string Spawn = "spawn";

        protected override SupervisorStrategy SupervisorStrategy() => new OneForOneStrategy(_ => directive);

        protected override void OnReceive(object message)
        {
            if (message is Spawn) Sender.Tell(Context.ActorOf(Props.Create(() => new Crane()), "crane"));
        }
    }

    private sealed class Crane : UntypedActor
    {
        public const string Boom = "boom";
        public const string Ping = "ping";
        public const string Pong = "pong";
        public const string Jammed = "dock crane jammed";

        protected override void OnReceive(object message)
        {
            switch (message)
            {
                case Boom: throw new InvalidOperationException(Jammed);
                case Ping: Sender.Tell(Pong); break;
            }
        }
    }
#pragma warning restore CA1812
}
