// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #138 — an actor with a stash under the tap mailbox: it starts, what it
/// unstashes comes back first and in order, and nothing is tapped twice.
/// </summary>
public sealed class StashTests
{
    private const string Named = """
        akka.loglevel = WARNING
        akka.actor.bowire-tap = {
          mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        }
        """;

    // The global mode: the tap as the default mailbox, and as the mailbox for
    // actors that need a deque, which Akka otherwise gives one of its own.
    private const string Global = """
        akka.loglevel = WARNING
        akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        akka.actor.bowire-tap.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        akka.actor.mailbox.requirements {
          "Akka.Dispatch.IUnboundedDequeBasedMessageQueueSemantics" = akka.actor.bowire-tap
        }
        """;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Named, true)]
    [InlineData(Global, false)]
    public async Task An_Actor_With_A_Stash_Gets_Its_Stashed_Messages_First_And_In_Order(string config, bool named)
    {
        var system = ActorSystem.Create(named ? "stash-named" : "stash-global", ConfigurationFactory.ParseString(config));
        await using var systemEnds = system.TerminatesOnDispose();
        var props = Props.Create(() => new Gatekeeper());
        var keeper = system.ActorOf(named ? props.WithMailbox("akka.actor.bowire-tap") : props, "gatekeeper");

        keeper.Tell("a");
        keeper.Tell("b");
        keeper.Tell("c");
        var got = await keeper.Ask<List<string>>("open", Ct);

        Assert.Equal(["a", "b", "c"], got);
        // On the tap: its mailbox is in the view.
        var ext = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        Assert.Single(ext.SnapshotMailboxes(keeper.Path.ToString(), head: 0, nonEmptyOnly: false));
    }

    [Fact]
    public async Task An_Unstashed_Message_Is_Not_Tapped_Again()
    {
        var system = ActorSystem.Create("stash-tap", ConfigurationFactory.ParseString(Named));
        await using var systemEnds = system.TerminatesOnDispose();
        var ext = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        var keeper = system.ActorOf(Props.Create(() => new Gatekeeper()).WithMailbox("akka.actor.bowire-tap"), "gatekeeper");
        await keeper.Ask<ActorIdentity>(new Identify(null), Ct);
        var reader = ext.Subscribe(new TapFilter([keeper.Path.ToString()], includeDeadLetters: false), out var token);
        try
        {
            keeper.Tell("a");
            keeper.Tell("b");
            Assert.Equal(["a", "b"], await keeper.Ask<List<string>>("open", Ct));
            // The end marker: everything tapped before it is in the reader.
            await keeper.Ask<List<string>>("open", Ct);
            // "open" three times: the first ask, the keeper's own, the marker.

            var tapped = new List<string>();
            while (tapped.Count(p => p == "open") < 3)
            {
                tapped.Add((await reader.ReadAsync(Ct)).Payload);
            }
            Assert.Equal(1, tapped.Count(p => p == "a"));
            Assert.Equal(1, tapped.Count(p => p == "b"));
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task The_Mailbox_View_Shows_Unstashed_Messages_At_The_Head()
    {
        // Declared first, so it is disposed after the system: the held actor waits on it.
        using var gate = new ManualResetEventSlim(false);
        var system = ActorSystem.Create("stash-view", ConfigurationFactory.ParseString(Named));
        await using var systemEnds = system.TerminatesOnDispose();
        var ext = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system);
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var keeper = system.ActorOf(Props.Create(() => new HeldKeeper(gate, held)).WithMailbox("akka.actor.bowire-tap"), "held");
        await keeper.Ask<ActorIdentity>(new Identify(null), Ct);

        keeper.Tell("a");
        keeper.Tell("b");
        keeper.Tell("open");
        keeper.Tell("c");
        // It unstashed a and b and holds on to "open"; c waits behind them.
        await held.Task.WaitAsync(Ct);
        var view = Assert.Single(ext.SnapshotMailboxes(keeper.Path.ToString(), head: 5, nonEmptyOnly: false));

        Assert.Equal(3, view.Depth);
        Assert.Equal(["a", "b", "c"], view.Head.Select(q => q.Payload));
        gate.Set();
    }

#pragma warning disable CA1812 // instantiated by Akka via Props.Create
    // Stashes until "open", unstashes, and holds the thread until the gate opens.
    private sealed class HeldKeeper : ReceiveActor, IWithUnboundedStash
    {
        public IStash Stash { get; set; } = null!;

        public HeldKeeper(ManualResetEventSlim gate, TaskCompletionSource held)
        {
            Receive<string>(m => m == "open", _ =>
            {
                Become(() => ReceiveAny(_ => { }));
                Stash.UnstashAll();
                held.TrySetResult();
                gate.Wait();
            });
            Receive<string>(_ => Stash.Stash());
        }
    }

    // Stashes everything until "open", then takes the stash back and answers
    // what it got after that, in the order it got it.
    private sealed class Gatekeeper : ReceiveActor, IWithUnboundedStash
    {
        public IStash Stash { get; set; } = null!;

        public Gatekeeper()
        {
            Receive<string>(m => m == "open", _ =>
            {
                var got = new List<string>();
                Become(() =>
                {
                    Receive<string>(m => m == "open", _ => Sender.Tell(new List<string>(got)));
                    Receive<string>(got.Add);
                });
                Stash.UnstashAll();
                // Answered after the unstashed messages: "open" again goes behind them.
                Self.Tell("open", Sender);
            });
            Receive<string>(_ => Stash.Stash());
        }
    }
#pragma warning restore CA1812
}
