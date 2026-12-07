// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Diagnostics;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// How long a message waits in the mailbox and how long its actor takes (#103).
/// Every duration is checked against one the test measured itself around a
/// held actor, so the checks are inequalities that cannot race.
/// </summary>
public sealed class MessageTimingTests
{
    private const string TapHocon = """
        akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        """;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static (ActorSystem System, BowireAkkaExtension Extension) Start(string name)
    {
        var system = ActorSystem.Create(name, ConfigurationFactory.ParseString(TapHocon));
        return (system, BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system));
    }

    private static async Task<TappedMessage> Processed(ChannelReader<TappedMessage> reader, string payload)
    {
        while (true)
        {
            var m = await reader.ReadAsync(Ct);
            if (m.Stage == TapStages.Processed && m.Payload == payload) return m;
        }
    }

    /// <summary>
    /// Hold the crane inside a message until the returned function lets it
    /// go; that function says how long the hold lasted, as the test saw it.
    /// </summary>
    private static async Task<Func<double>> Hold(IActorRef crane, SemaphoreSlim gate)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        crane.Tell(new Crane.Hold(entered, gate));
        await entered.Task.WaitAsync(Ct);
        var held = Stopwatch.StartNew();
        return () =>
        {
            var ms = held.Elapsed.TotalMilliseconds;
            gate.Release();
            return ms;
        };
    }

    [Fact]
    public async Task A_Slow_Handler_Shows_In_The_Processing_Time()
    {
        var (system, ext) = Start("timing-slow");
        await using var owned = system.TerminatesOnDispose();
        var crane = system.ActorOf(Props.Create(() => new Crane()), "crane");
        var reader = ext.Subscribe(null, PayloadFormat.None, timings: true, out var token);
        try
        {
            using var gate = new SemaphoreSlim(0);
            var release = await Hold(crane, gate);
            var heldMs = release();

            var processed = await Processed(reader, nameof(Crane.Hold));
            Assert.Equal(TapStages.Processed, processed.Stage);
            Assert.EndsWith("/user/crane", processed.Recipient, StringComparison.Ordinal);
            Assert.True(processed.ProcessingMs >= heldMs, $"processing {processed.ProcessingMs} ms, held {heldMs} ms");
            Assert.NotNull(processed.WaitMs);
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task Messages_Behind_A_Busy_Actor_Show_The_Wait()
    {
        var (system, ext) = Start("timing-backlog");
        await using var owned = system.TerminatesOnDispose();
        var crane = system.ActorOf(Props.Create(() => new Crane()), "crane");
        var reader = ext.Subscribe(null, PayloadFormat.None, timings: true, out var token);
        try
        {
            using var gate = new SemaphoreSlim(0);
            var release = await Hold(crane, gate);
            var queued = Stopwatch.StartNew();
            crane.Tell("lift-1");
            crane.Tell("lift-2");
            var queuedMs = queued.Elapsed.TotalMilliseconds;
            release();
            var sinceQueued = queued.Elapsed.TotalMilliseconds;

            var first = await Processed(reader, "lift-1");
            var second = await Processed(reader, "lift-2");
            // Both waited at least from their enqueue until the hold ended.
            Assert.True(first.WaitMs >= sinceQueued - queuedMs, $"wait {first.WaitMs} ms, queued {sinceQueued - queuedMs} ms before release at least");
            Assert.True(second.WaitMs >= first.WaitMs - queuedMs, "the second waits behind the first");
            Assert.NotNull(second.ProcessingMs);
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task Throughput_Carries_Average_And_P95_Of_Both()
    {
        var (system, ext) = Start("timing-throughput");
        await using var owned = system.TerminatesOnDispose();
        var crane = system.ActorOf(Props.Create(() => new Crane()), "crane");
        var counter = ext.StartCounting();
        // The reader is the handshake: the counter has a timing before its processed event goes out.
        var reader = ext.Subscribe(null, PayloadFormat.None, timings: true, out var token);
        try
        {
            using var gate = new SemaphoreSlim(0);
            var release = await Hold(crane, gate);
            crane.Tell("lift-1");
            var heldMs = release();
            await Processed(reader, "lift-1");

            var actor = Assert.Single(counter.DrainWithTimings(1), a => a.Path.EndsWith("/user/crane", StringComparison.Ordinal));
            Assert.Equal(2, actor.Handled);
            Assert.True(actor.ProcessingP95Ms >= heldMs, $"p95 {actor.ProcessingP95Ms} ms, held {heldMs} ms");
            Assert.True(actor.ProcessingAvgMs >= heldMs / 2, "the hold is one of two");
            Assert.NotNull(actor.WaitAvgMs);
            Assert.NotNull(actor.WaitP95Ms);
        }
        finally
        {
            ext.Unsubscribe(token);
            ext.StopCounting(counter);
        }
    }

    [Fact]
    public async Task Only_A_Reader_That_Asked_Gets_Processed_Events()
    {
        var (system, ext) = Start("timing-optin");
        await using var owned = system.TerminatesOnDispose();
        var crane = system.ActorOf(Props.Create(() => new Crane()), "crane");
        var plain = ext.Subscribe(out var plainToken);
        var timed = ext.Subscribe(null, PayloadFormat.None, timings: true, out var timedToken);
        try
        {
            crane.Tell("lift-1");
            await Processed(timed, "lift-1");
            // Everything for the plain reader is in its channel by now: its enqueue was published first.
            while (plain.TryRead(out var m)) Assert.Null(m.Stage);
        }
        finally
        {
            ext.Unsubscribe(plainToken);
            ext.Unsubscribe(timedToken);
        }
    }

    [Fact]
    public async Task The_Mailbox_View_Shows_The_Messages_Themselves_While_Timed()
    {
        var (system, ext) = Start("timing-peek");
        await using var owned = system.TerminatesOnDispose();
        var crane = system.ActorOf(Props.Create(() => new Crane()), "crane");
        var reader = ext.Subscribe(null, PayloadFormat.None, timings: true, out var token);
        try
        {
            using var gate = new SemaphoreSlim(0);
            var release = await Hold(crane, gate);
            crane.Tell("lift-1");
            // The crane's mailbox: with the tap as every actor's default, the
            // system's own actors may still have their start-up messages queued.
            var snapshot = Assert.Single(ext.SnapshotMailboxes(crane.Path.ToString(), 5, nonEmptyOnly: true));
            var queued = Assert.Single(snapshot.Head);
            Assert.Equal("System.String", queued.MessageType);
            Assert.Equal("lift-1", queued.Payload);
            release();
            await Processed(reader, "lift-1");
        }
        finally
        {
            ext.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task Nobody_Watching_Means_No_Timings()
    {
        var (system, ext) = Start("timing-idle");
        await using var owned = system.TerminatesOnDispose();
        Assert.False(ext.HasSubscribers);
        Assert.False(ext.WantsTimings);
        var counter = ext.StartCounting();
        Assert.True(ext.WantsTimings);
        ext.StopCounting(counter);
        Assert.False(ext.WantsTimings);
    }

#pragma warning disable CA1812 // Akka instantiates it via Props.Create
    private sealed class Crane : UntypedActor
    {
        internal sealed record Hold(TaskCompletionSource Entered, SemaphoreSlim Gate)
        {
            public override string ToString() => nameof(Hold);
        }

        protected override void OnReceive(object message)
        {
            if (message is Hold hold)
            {
                hold.Entered.SetResult();
                hold.Gate.Wait();
            }
        }
    }
#pragma warning restore CA1812
}
