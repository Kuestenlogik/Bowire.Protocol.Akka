// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Net.Sockets;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// #148 — discovery first reaches the host's receptionist, and only then
/// gives the relay its time to answer. A host that is not there, or runs no
/// receptionist, says so right away: no ping is spent on it.
/// </summary>
public sealed class RemoteReachTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _hosts = [];
    private readonly List<string> _urls = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        await BowireAkkaRemoteProtocol.ShutdownAsync(_urls);
        foreach (var host in _hosts) await host.Terminate();
    }

    [Fact]
    public async Task A_Port_Nobody_Listens_On_Is_Reported_As_Not_Reachable()
    {
        // A port the system handed out and nobody holds any more.
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        var url = $"akka.tcp://Gone@127.0.0.1:{port}";
        _urls.Add(url);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => new BowireAkkaRemoteProtocol().DiscoverAsync(url, false, Ct));

        Assert.Contains("cannot be reached", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Host_Without_A_Receptionist_Is_Told_What_To_Run()
    {
        var host = ActorSystem.Create("Plain", ConfigurationFactory.ParseString("""
            akka.actor.provider = remote
            akka.remote.dot-netty.tcp { hostname = "127.0.0.1", port = 0 }
            akka.loglevel = WARNING
            """));
        _hosts.Add(host);
        var url = ((ExtendedActorSystem)host).Provider.DefaultAddress.ToString();
        _urls.Add(url);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => new BowireAkkaRemoteProtocol().DiscoverAsync(url, false, Ct));

        Assert.Contains("runs no ClusterClient receptionist", error.Message, StringComparison.Ordinal);
    }
}
