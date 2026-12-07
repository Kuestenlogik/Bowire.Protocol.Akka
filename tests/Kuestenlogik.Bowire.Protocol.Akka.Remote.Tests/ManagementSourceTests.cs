// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Akka.Actor;
using Akka.Cluster.Tools.Client;
using Akka.Configuration;
using Akka.Management.Dsl;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// #131 — an Akka.Management URL as the server URL: the CLI finds the relay
/// through the receptionist route and adds the bootstrap's seed nodes, also
/// for a host without the relay.
/// </summary>
public sealed class ManagementSourceTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _hosts = [];
    private readonly List<string> _urls = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await BowireAkkaRemoteProtocol.ShutdownAsync(_urls);
        foreach (var host in _hosts)
        {
            await AkkaManagement.Get(host).Stop();
            await host.Terminate();
        }
    }

    // Akka.Management does not report a port it was given as 0, so the
    // test takes a free one from the OS.
    private static int FreePort()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        return ((IPEndPoint)probe.LocalEndpoint).Port;
    }

    private async Task<(ActorSystem System, string Address, string ManagementUrl)> Host(string name, bool relay)
    {
        var port = FreePort();
        var config = ConfigurationFactory.ParseString($$"""
            akka.actor.provider = cluster
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.management.http { hostname = "127.0.0.1", port = {{port}} }
            akka.loglevel = WARNING
            """).WithFallback(ClusterClientReceptionist.DefaultConfig());
        var system = ActorSystem.Create(name, config);
        _hosts.Add(system);
        var cluster = AkkaCluster.Get(system);
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.RegisterOnMemberUp(() => up.TrySetResult());
        await cluster.JoinAsync(cluster.SelfAddress, Ct);
        await up.Task.WaitAsync(TimeSpan.FromSeconds(20), Ct);
        ClusterClientReceptionist.Get(system);
        if (relay) system.EnableBowireRemoteTap();
        await AkkaManagement.Get(system).Start();
        var address = cluster.SelfAddress.ToString();
        _urls.Add(address);
        return (system, address, $"http://127.0.0.1:{port}");
    }

    [Fact]
    public async Task Through_Akka_Management_The_CLI_Finds_The_Relay_And_The_Seed_Nodes()
    {
        var (system, address, url) = await Host("mgmt-relay", relay: true);
        system.ActorOf(Props.Create(() => new Sink()), "dock");
        var cli = new BowireAkkaRemoteProtocol();

        var services = await cli.DiscoverAsync(url, false, Ct);
        Assert.Contains(services, s => s.Name == "Tree");
        Assert.Contains(services.Single(s => s.Name == "Cluster").Methods, m => m.Name == "SeedNodes");

        // The relay's methods run through the receptionist Akka.Management named.
        var children = await cli.InvokeAsync(url, "Tree", "Children", ["""{ "path": "/user" }"""], false, ct: Ct);
        Assert.Equal("OK", children.Status);
        Assert.Contains("/user/dock", children.Response, StringComparison.Ordinal);

        var seeds = await cli.InvokeAsync(url, "Cluster", "SeedNodes", ["{}"], false, ct: Ct);
        Assert.Equal("OK", seeds.Status);
        var root = JsonDocument.Parse(seeds.Response!).RootElement;
        Assert.Equal(address, root.GetProperty("selfNode").GetString());
        var seed = Assert.Single(root.GetProperty("seedNodes").EnumerateArray());
        Assert.Equal(address, seed.GetProperty("address").GetString());
        Assert.Equal("up", seed.GetProperty("status").GetString());
    }

    [Fact]
    public async Task Without_The_Relay_Discovery_Still_Offers_The_Seed_Nodes()
    {
        var (_, address, url) = await Host("mgmt-bare", relay: false);
        var cli = new BowireAkkaRemoteProtocol();

        var services = await cli.DiscoverAsync(url, false, Ct);

        var cluster = Assert.Single(services);
        Assert.Equal("Cluster", cluster.Name);
        Assert.Equal("SeedNodes", Assert.Single(cluster.Methods).Name);
        var seeds = await cli.InvokeAsync(url, "Cluster", "SeedNodes", ["{}"], false, ct: Ct);
        Assert.Equal(address, JsonDocument.Parse(seeds.Response!).RootElement.GetProperty("selfNode").GetString());
    }

    [Fact]
    public async Task An_Http_URL_That_Is_Not_Akka_Management_Is_Not_Ours()
    {
        // Any HTTP server answers 404 on Akka.Management's routes: a plain
        // ASP.NET host with no endpoints.
        var builder = WebApplication.CreateSlimBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var app = builder.Build();
        await app.StartAsync(Ct);
        try
        {
            Assert.Empty(await new BowireAkkaRemoteProtocol().DiscoverAsync(app.Urls.Single(), false, Ct));
        }
        finally
        {
            // Stop before disposing: Kestrel's Dispose stops the server by blocking a thread (#147).
            await app.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("http://10.0.0.5:8558", "http://10.0.0.5:8558/", "")]
    [InlineData("https://ops.example/akka/?clientHost=10.0.0.9", "https://ops.example/akka/", "clientHost=10.0.0.9")]
    public void A_Management_URL_Keeps_Its_Base_Path_And_The_Clients_Query(string serverAddress, string expectedBase, string query)
    {
        var source = AkkaManagementSource.TryParse(serverAddress);
        Assert.NotNull(source);
        Assert.Equal(expectedBase, source.BaseUri.ToString());
        Assert.Equal(query, source.Query);
    }

    [Fact]
    public void A_Contact_Point_Is_Not_A_Management_URL() =>
        Assert.Null(AkkaManagementSource.TryParse("akka.tcp://Harbor@10.0.0.5:4053"));

    private sealed class Sink : ReceiveActor
    {
        public Sink() => ReceiveAny(_ => { });
    }
}
