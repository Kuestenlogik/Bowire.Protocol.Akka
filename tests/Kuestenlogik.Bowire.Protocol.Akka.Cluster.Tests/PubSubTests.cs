// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Cluster.Tools.PublishSubscribe;
using Akka.Configuration;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>
/// #114 — Distributed PubSub in a two-node cluster: the topics with their
/// subscribers, following a topic as a stream, and publishing under the
/// host's Tell policy. The waits are the mediator's own acknowledgements and
/// the message arriving.
/// </summary>
public sealed class PubSubTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _nodes = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes) await node.Terminate();
    }

    private async Task<ActorSystem> Node(ActorSystem? seed = null)
    {
        var config = ConfigurationFactory.ParseString("""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            """).WithFallback(DistributedPubSub.DefaultConfig());
        var system = ActorSystem.Create("Bus", config);
        _nodes.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(seed is null ? cluster.SelfAddress : AkkaCluster.Get(seed).SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        return system;
    }

    private static void Allow(ActorSystem system, string path) =>
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).EnableTell(TellPolicy.For([path], OrderJson.Default.Ping));

    [Fact]
    public async Task A_Followed_Topic_Streams_What_Is_Published_To_It_And_Is_Listed_With_Its_Subscriber()
    {
        var a = await Node();
        await Node(seed: a);
        Allow(a, "/system/distributedPubSubMediator/harbor-news");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(30));
        await using var frames = PubSubMethods.SubscribeAsync(a, ["""{ "topic": "harbor-news" }"""], cts.Token).GetAsyncEnumerator(cts.Token);
        // The first MoveNext subscribes and waits for the mediator's ack;
        // publishing runs beside it.
        var next = frames.MoveNextAsync().AsTask();

        // Published after the ack, by the stream's own handshake: the topic is
        // listed with its subscriber only once the mediator acknowledged it.
        var topics = await TopicsWithSubscriber(a, "harbor-news", cts.Token);
        Assert.Equal(1, topics);

        var published = PubSubMethods.Publish(a, [$$"""{ "topic": "harbor-news", "messageType": "{{typeof(Ping).FullName}}", "message": { "text": "tide high" } }"""]);
        Assert.Equal("OK", published.Status);

        Assert.True(await next);
        var frame = JsonDocument.Parse(frames.Current).RootElement;
        Assert.Equal("harbor-news", frame.GetProperty("topic").GetString());
        Assert.Equal(typeof(Ping).FullName, frame.GetProperty("messageType").GetString());
        Assert.True(frame.TryGetProperty("payload", out var payload), frames.Current);
        Assert.Contains("tide high", payload.GetRawText(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Publishing_Needs_A_Policy_That_Names_The_Topic()
    {
        var a = await Node();
        Allow(a, "/system/distributedPubSubMediator/other");

        var result = PubSubMethods.Publish(a, [$$"""{ "topic": "harbor-news", "messageType": "{{typeof(Ping).FullName}}", "message": {} }"""]);

        Assert.Equal("PermissionDenied", result.Status);
        Assert.Contains("/system/distributedPubSubMediator/harbor-news", result.Metadata["error"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Stream_Without_A_Topic_Says_So()
    {
        var a = await Node();

        var frame = Assert.Single(await PubSubMethods.SubscribeAsync(a, ["{}"], Ct).ToListAsync(Ct));

        Assert.Contains("A topic is required.", frame, StringComparison.Ordinal);
    }

    // The topic as Topics lists it, once the stream's subscription is in:
    // waits on the mediator's own subscriber registration through a probe
    // subscription acknowledged before the count is read.
    private static async Task<int> TopicsWithSubscriber(ActorSystem system, string topic, CancellationToken ct)
    {
        var mediator = DistributedPubSub.Get(system).Mediator;
        var probe = system.ActorOf(Props.Create(() => new AckProbe()));
        var ack = await mediator.Ask<SubscribeAck>(new Subscribe(topic + "-probe", probe), TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(ack);
        // The stream subscribed before this probe did, and the mediator
        // handles its messages in order: its subscriber is registered.
        var result = await PubSubMethods.TopicsAsync(system, ct);
        var listed = JsonDocument.Parse(result.Response!).RootElement.EnumerateArray()
            .First(t => t.GetProperty("topic").GetString() == topic);
        return listed.GetProperty("subscribers").GetInt32();
    }

    private sealed class AckProbe : ReceiveActor
    {
        public AckProbe() => ReceiveAny(_ => { });
    }
}
