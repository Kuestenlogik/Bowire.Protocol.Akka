// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// A mailbox's depth and the messages waiting at its head (#28).
/// </summary>
/// <remarks>
/// Looking must not change what the actor gets: the head is read without
/// taking anything off, and the tests hold that a blocked actor, once
/// released, still processes every message in the order it was sent.
/// </remarks>
public sealed class MailboxSnapshotTests
{
    private const string Named = """
        akka.actor.bowire-tap = {
          mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        }
        """;

    private static (ActorSystem System, BowireAkkaExtension Ext) Start(string name)
    {
        var system = ActorSystem.Create(name, ConfigurationFactory.ParseString(Named));
        return (system, BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system));
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // An actor that answered Identify is up, and its mailbox, made with its
    // cell, is in the view.
    private static Task<ActorIdentity> Up(IActorRef actor) => actor.Ask<ActorIdentity>(new Identify(null), Ct);

    private static MailboxSnapshot Single(BowireAkkaExtension ext, IActorRef actor) =>
        Assert.Single(ext.SnapshotMailboxes(actor.Path.ToString(), head: 5, nonEmptyOnly: false));

    [Fact]
    public async Task The_Head_Shows_What_Waits_And_The_Actor_Still_Gets_All_Of_It_In_Order()
    {
        // Declared first, so it is disposed after the system: a held actor may still wait on it.
        using var gate = new ManualResetEventSlim(false);
        var (system, ext) = Start("mb-order");
        await using var _ = system.TerminatesOnDispose();
        var gated = new Gated(gate, expected: 10);
        var actor = system.ActorOf(Props.Create(() => new GatedActor(gated)).WithMailbox("akka.actor.bowire-tap"), "gated");
        // Up first: Tells to an actor not yet started are moved to its mailbox
        // while the first may already run.
        await Up(actor);

        for (var i = 0; i < 10; i++) actor.Tell(i);

        // Message 0 is being processed (and blocks); 1..9 wait.
        await gated.Started.Task.WaitAsync(Ct);
        var snapshot = Single(ext, actor);
        Assert.Equal(9, snapshot.Depth);
        Assert.Equal(["1", "2", "3", "4", "5"], snapshot.Head.Select(q => q.Payload));
        Assert.All(snapshot.Head, q => Assert.Equal(typeof(int).FullName, q.MessageType));

        // Looking twice changes nothing either.
        Assert.Equal(snapshot.Head, Single(ext, actor).Head);

        gate.Set();
        Assert.Equal(Enumerable.Range(0, 10), await gated.All.Task.WaitAsync(Ct));
    }

    [Fact]
    public async Task A_Stopped_Actor_Leaves_The_View()
    {
        var (system, ext) = Start("mb-stop");
        await using var _ = system.TerminatesOnDispose();
        var actor = system.ActorOf(Props.Create<SinkActor>().WithMailbox("akka.actor.bowire-tap"), "short-lived");
        await Up(actor);
        Single(ext, actor);

        // The mailbox is cleaned up as the actor terminates, before anyone
        // watching hears of it, so it is gone when GracefulStop returns.
        await actor.GracefulStop(TimeSpan.FromSeconds(30));
        Assert.Empty(ext.SnapshotMailboxes(actor.Path.ToString(), 0, false));
    }

    [Fact]
    public async Task An_Actor_Recreated_Under_The_Same_Name_Stays_In_The_View()
    {
        // The old mailbox's clean-up must take out itself, not its successor.
        var (system, ext) = Start("mb-recreate");
        await using var _ = system.TerminatesOnDispose();
        var keeper = system.ActorOf(Props.Create<Keeper>(), "keeper");
        var first = await keeper.Ask<IActorRef>(Keeper.Make, Ct);
        await Up(first);
        // The keeper answers once it was told the child is gone: by then the
        // name is free and the old mailbox has been cleaned up.
        await keeper.Ask<string>(Keeper.Stop, Ct);

        var second = await keeper.Ask<IActorRef>(Keeper.Make, Ct);
        await Up(second);
        Assert.Equal(second.Path.ToString(), Single(ext, second).Path);
    }

    [Fact]
    public async Task The_Filters_Narrow_By_Path_And_Leave_Out_Empty_Mailboxes()
    {
        // Declared first, so it is disposed after the system: a held actor may still wait on it.
        using var gate = new ManualResetEventSlim(false);
        var (system, ext) = Start("mb-filter");
        await using var _ = system.TerminatesOnDispose();
        var gated = new Gated(gate, expected: 2);
        var busy = system.ActorOf(Props.Create(() => new GatedActor(gated)).WithMailbox("akka.actor.bowire-tap"), "dock-busy");
        var idle = system.ActorOf(Props.Create<SinkActor>().WithMailbox("akka.actor.bowire-tap"), "dock-idle");
        var master = system.ActorOf(Props.Create<SinkActor>().WithMailbox("akka.actor.bowire-tap"), "harbor-master");
        await Up(busy);
        busy.Tell(1); busy.Tell(2);
        await gated.Started.Task.WaitAsync(Ct);
        await Up(idle);
        await Up(master);

        var docks = ext.SnapshotMailboxes("akka://mb-filter/user/dock", 0, false);
        Assert.Equal(2, docks.Count);
        Assert.Equal(busy.Path.ToString(), docks[0].Path);           // deepest first
        // The path from the root, as the tree and Tell name actors (#124).
        Assert.Equal(docks.Select(m => m.Path), ext.SnapshotMailboxes("/user/dock", 0, false).Select(m => m.Path));

        var queued = ext.SnapshotMailboxes(null, 0, nonEmptyOnly: true);
        Assert.Equal(busy.Path.ToString(), Assert.Single(queued).Path);
        gate.Set();
    }

    [Fact]
    public async Task The_Mailboxes_Method_Answers_In_The_Invoke_Pane()
    {
        var (system, _) = Start("mb-invoke");
        await using var __ = system.TerminatesOnDispose();
        await Up(system.ActorOf(Props.Create<SinkActor>().WithMailbox("akka.actor.bowire-tap"), "one"));
        var plugin = new BowireAkkaProtocol();
        plugin.Initialize(new SingleService(system));

        var result = await plugin.InvokeAsync("akka://embedded", BowireAkkaProtocol.TapServiceName,
            BowireAkkaProtocol.MailboxesMethodName, ["""{ "path": "akka://mb-invoke/user/" }"""], false,
            ct: TestContext.Current.CancellationToken);

        Assert.Equal("OK", result.Status);
        using var doc = JsonDocument.Parse(result.Response!);
        var entry = Assert.Single(doc.RootElement.EnumerateArray());
        Assert.Equal("akka://mb-invoke/user/one", entry.GetProperty("Path").GetString());
        Assert.Equal(0, entry.GetProperty("Depth").GetInt32());
    }

    [Theory]
    [InlineData(null, null, 5, false)]
    [InlineData("""{ "path": "akka://x/user", "head": 500, "nonEmptyOnly": true }""", "akka://x/user", 100, true)]
    [InlineData("""{ "path": "", "head": -3 }""", null, 0, false)]
    [InlineData("[]", null, 5, false)]
    public void A_Request_Out_Of_Range_Falls_Back_Rather_Than_Failing(string? body, string? path, int head, bool nonEmpty)
    {
        Assert.Equal((path, head, nonEmpty), BowireAkkaProtocol.ReadMailboxesRequest(body is null ? [] : [body]));
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }

#pragma warning disable CA1812 // Akka instantiates these via reflection in Props.Create<T>()
    private sealed class SinkActor : UntypedActor
    {
        protected override void OnReceive(object message) { }
    }

    // What a gated actor tells the test: that it started on its first
    // message, and every int once the expected number arrived.
    private sealed class Gated(ManualResetEventSlim gate, int expected)
    {
        public ManualResetEventSlim Gate { get; } = gate;
        public int Expected { get; } = expected;
        public List<int> Received { get; } = [];
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<int[]> All { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class GatedActor(Gated gated) : UntypedActor
    {
        protected override void OnReceive(object message)
        {
            gated.Started.TrySetResult();
            gated.Gate.Wait(TimeSpan.FromSeconds(30));
            if (message is int i) gated.Received.Add(i);
            if (gated.Received.Count == gated.Expected) gated.All.TrySetResult([.. gated.Received]);
        }
    }

    // Makes its child "again", stops it, and answers once it is gone.
    private sealed class Keeper : ReceiveActor
    {
        public const string Make = "make";
        public const string Stop = "stop";

        private IActorRef? _child;
        private IActorRef? _asked;

        public Keeper()
        {
            Receive<string>(m => m == Make, _ =>
            {
                _child = Context.ActorOf(Props.Create<SinkActor>().WithMailbox("akka.actor.bowire-tap"), "again");
                Sender.Tell(_child);
            });
            Receive<string>(m => m == Stop, _ =>
            {
                _asked = Sender;
                Context.Watch(_child!);
                Context.Stop(_child!);
            });
            Receive<Terminated>(_ => _asked!.Tell("gone"));
        }
    }
#pragma warning restore CA1812
}
