// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Cluster.Tools.Client;
using Akka.Configuration;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// #141 — the call's trace across the remote tap: a Tell the CLI sends over
/// the relay runs inside the call's trace in the host, and the tapped
/// message's <c>traceparent</c> comes back in the client's frame.
/// </summary>
public sealed class TraceContextTests : IAsyncLifetime
{
    private const string CallTrace = "4bf92f3577b34da6a3ce929d0e0e4736";
    private const string CallParent = "00-" + CallTrace + "-00f067aa0ba902b7-01";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _hosts = [];
    private readonly List<string> _urls = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await BowireAkkaRemoteProtocol.ShutdownAsync(_urls);
        foreach (var host in _hosts) await host.Terminate();
    }

    private async Task<(ActorSystem System, string Url)> Host(string name)
    {
        var config = ConfigurationFactory.ParseString("""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            bowire.akka.remote-tap.allow-tell = on
            akka.actor.bowire-tap = {
              mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
            }
            """).WithFallback(ClusterClientReceptionist.DefaultConfig());
        var system = ActorSystem.Create(name, config);
        _hosts.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(cluster.SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(20), Ct);
        _urls.Add(cluster.SelfAddress.ToString());
        return (system, cluster.SelfAddress.ToString());
    }

    [Fact]
    public async Task A_Tell_Over_The_Relay_Runs_In_The_Calls_Trace_And_Its_Frame_Carries_It_Back()
    {
        var (system, url) = await Host("TraceHost");
        var dock = system.ActorOf(Props.Create(() => new Sink()).WithMailbox("akka.actor.bowire-tap"), "dock");
        await dock.Ask<ActorIdentity>(new Identify(null), cancellationToken: Ct);
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
            .EnableTell(TellPolicy.FromTypeInfos(["/user/dock"], [TellPolicy.ReflectionTypeInfo(typeof(string))]));
        system.EnableBowireRemoteTap();
        var client = new BowireAkkaRemoteProtocol();

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        await using var frames = client.InvokeStreamAsync(url, BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName,
            ["""{ "paths": ["/user/dock"], "nodeEvents": true }"""], false, ct: cts.Token).GetAsyncEnumerator(cts.Token);
        // The relay's confirmation: from here on, what dock receives is in the stream.
        await Until(frames, f => f.TryGetProperty("kind", out var k) && k.GetString() == "node"
            && f.GetProperty("status").GetString() == "subscribed");

        var sent = await client.InvokeAsync(url, BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.TellMethodName,
            ["""{ "path": "/user/dock", "messageType": "System.String", "message": "berth 9" }"""], false,
            new Dictionary<string, string> { ["traceparent"] = CallParent }, Ct);
        Assert.Equal("OK", sent.Status);

        var frame = await Until(frames, f => f.TryGetProperty("Payload", out var p) && p.GetString() == "berth 9");
        Assert.Equal(CallTrace, frame.GetProperty("traceparent").GetString()!.Split('-')[1]);
        await cts.CancelAsync();
    }

    private static async Task<JsonElement> Until(IAsyncEnumerator<string> frames, Func<JsonElement, bool> match)
    {
        while (true)
        {
            Assert.True(await frames.MoveNextAsync(), "the stream ended");
            var frame = JsonDocument.Parse(frames.Current).RootElement;
            if (match(frame)) return frame;
        }
    }

    private sealed class Sink : ReceiveActor
    {
        public Sink() => ReceiveAny(_ => { });
    }
}
