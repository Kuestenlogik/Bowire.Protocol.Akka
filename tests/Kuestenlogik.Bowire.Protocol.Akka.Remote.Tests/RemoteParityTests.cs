// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;
using Akka.Cluster.Tools.Client;
using Akka.Configuration;
using Kuestenlogik.Bowire.Protocol.Akka.Cluster;
using Microsoft.Extensions.DependencyInjection;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// #117 — the standalone CLI over a real ClusterClient connection sees what an
/// embedded workbench sees: the host's plugin lists, answers and streams in
/// the host, and only results cross. Sending stays off unless the host allows
/// it, and then goes under the host's Tell policy.
/// </summary>
public sealed class RemoteParityTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _hosts = [];
    private readonly List<string> _urls = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        // Only this class's connections: the other test classes run in
        // parallel and use connections of their own.
        await BowireAkkaRemoteProtocol.ShutdownAsync(_urls);
        foreach (var host in _hosts) await host.Terminate();
    }

    private async Task<(ActorSystem System, string Url)> Host(string name, string extra = "")
    {
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            {{extra}}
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

    private static ServiceProvider WithCluster() => new ServiceCollection().AddBowireAkkaCluster().BuildServiceProvider();

    [Fact]
    public async Task Discovery_Offers_The_Hosts_Views_And_What_Its_Packages_Add_But_No_Sending()
    {
        var (system, url) = await Host("parity-discover");
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
            .EnableTell(TellPolicy.For(["/user/*"], ParityJson.Default.Ping));
        system.EnableBowireRemoteTap(WithCluster());

        var services = await new BowireAkkaRemoteProtocol().DiscoverAsync(url, false, Ct);

        var names = services.Select(s => s.Name).ToList();
        Assert.Contains("Tap", names);
        Assert.Contains("Tree", names);
        Assert.Contains("Lifecycle", names);
        Assert.Contains("Log", names);
        Assert.Contains("Cluster", names);
        Assert.DoesNotContain("Tell", names);
        var tap = services.Single(s => s.Name == "Tap");
        Assert.Contains(tap.Methods, m => m.Name == BowireAkkaProtocol.MailboxesMethodName);
        Assert.DoesNotContain(tap.Methods, m => m.Name is BowireAkkaProtocol.TellMethodName or BowireAkkaProtocol.AskMethodName);
        Assert.All(services, s => Assert.Equal("akka-remote", s.Package));
    }

    [Fact]
    public async Task A_Unary_Method_Runs_In_The_Host()
    {
        var (system, url) = await Host("parity-invoke");
        system.ActorOf(Props.Create(() => new Dock(null)), "dock");
        system.EnableBowireRemoteTap();

        var result = await new BowireAkkaRemoteProtocol().InvokeAsync(url, "Tree", "Children", ["""{ "path": "/user" }"""], false, ct: Ct);

        Assert.Equal("OK", result.Status);
        Assert.Contains("/user/dock", result.Response, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Stream_Of_The_Hosts_Packages_Crosses_Frame_By_Frame()
    {
        var (system, url) = await Host("parity-stream");
        system.EnableBowireRemoteTap(WithCluster());
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(30));

        // Cluster/Events starts with the current members: the host itself, up.
        await using var frames = new BowireAkkaRemoteProtocol()
            .InvokeStreamAsync(url, "Cluster", "Events", ["{}"], false, ct: cts.Token).GetAsyncEnumerator(cts.Token);

        Assert.True(await frames.MoveNextAsync());
        var frame = JsonDocument.Parse(frames.Current).RootElement;
        Assert.Equal("up", frame.GetProperty("kind").GetString());
        Assert.Equal(url, frame.GetProperty("member").GetProperty("address").GetString());
    }

    [Fact]
    public async Task Sending_Is_Refused_Until_The_Host_Allows_It()
    {
        var (system, url) = await Host("parity-refuse");
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
            .EnableTell(TellPolicy.For(["/user/*"], ParityJson.Default.Ping));
        system.EnableBowireRemoteTap();

        var result = await new BowireAkkaRemoteProtocol().InvokeAsync(url, "Tap", BowireAkkaProtocol.TellMethodName,
            [$$"""{ "path": "/user/dock", "messageType": "{{typeof(Ping).FullName}}", "message": { "text": "x" } }"""], false, ct: Ct);

        Assert.Equal("PermissionDenied", result.Status);
        Assert.Contains("bowire.akka.remote-tap.allow-tell", result.Response, StringComparison.Ordinal);
    }

    [Fact]
    public async Task With_Sending_Allowed_A_Tell_Reaches_The_Actor_Under_The_Hosts_Policy()
    {
        var (system, url) = await Host("parity-tell", "bowire.akka.remote-tap.allow-tell = on");
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        system.ActorOf(Props.Create(() => new Dock(received)), "dock");
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
            .EnableTell(TellPolicy.For(["/user/dock"], ParityJson.Default.Ping));
        system.EnableBowireRemoteTap();

        var result = await new BowireAkkaRemoteProtocol().InvokeAsync(url, "Tap", BowireAkkaProtocol.TellMethodName,
            [$$"""{ "path": "/user/dock", "messageType": "{{typeof(Ping).FullName}}", "message": { "text": "ahoy" } }"""], false, ct: Ct);

        Assert.Equal("OK", result.Status);
        Assert.Equal("ahoy", await received.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct));
    }

    private sealed class Dock : ReceiveActor
    {
        public Dock(TaskCompletionSource<string>? received) => Receive<Ping>(p => received?.TrySetResult(p.Text));
    }
}

internal sealed record Ping(string Text);

[JsonSerializable(typeof(Ping))]
[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
internal sealed partial class ParityJson : JsonSerializerContext;
