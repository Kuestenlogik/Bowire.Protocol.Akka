// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Akka.Cluster.Tools.Client;
using Akka.Configuration;
using Kuestenlogik.Bowire.Security;
using AkkaCluster = Akka.Cluster.Cluster;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// #110 — the checks against a running cluster node: remoting, the
/// receptionist and the remote tap are found in the live system. The node
/// listens on loopback only, so remoting is reported low and the receptionist
/// and the tap pass; the network-facing cases are read from HOCON in the core
/// tests, so no test opens a port beyond this machine.
/// </summary>
public sealed class SecurityChecksTests : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly List<ActorSystem> _hosts = [];

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var host in _hosts) await host.Terminate();
    }

    private async Task<(ActorSystem System, BowireAkkaProtocol Protocol)> Node(string name, string extra = "")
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
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));
        return (system, protocol);
    }

    private static BowireSecurityCheckResult Check(IReadOnlyList<BowireSecurityCheckResult> results, string id) =>
        Assert.Single(results, r => r.Id == id);

    [Fact]
    public async Task A_Loopback_Node_Reports_Plain_Remoting_And_Nothing_Else()
    {
        var (_, protocol) = await Node("SecNode");
        var results = await protocol.RunSecurityChecksAsync(new BowireSecurityCheckContext("akka://embedded"), Ct);

        var remoting = Check(results, "REMOTING-NO-TLS");
        Assert.Equal(BowireSecurityCheckStatus.Vulnerable, remoting.Status);
        Assert.Equal("low", remoting.Severity);
        Assert.Contains("127.0.0.1:", remoting.Detail, StringComparison.Ordinal);
        Assert.Contains("No ClusterClient receptionist", Check(results, "RECEPTIONIST-OPEN").Detail, StringComparison.Ordinal);
        Assert.Contains("not enabled", Check(results, "REMOTE-TAP-UNTRUSTED").Detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_Receptionist_And_The_Remote_Tap_Are_Found_In_The_Running_System()
    {
        var (system, protocol) = await Node("SecTap", "bowire.akka.remote-tap.allow-tell = on");
        system.EnableBowireRemoteTap();

        var results = await protocol.RunSecurityChecksAsync(new BowireSecurityCheckContext("akka.tcp://SecTap@127.0.0.1:4053"), Ct);

        var receptionist = Check(results, "RECEPTIONIST-OPEN");
        Assert.Equal(BowireSecurityCheckStatus.Safe, receptionist.Status);
        Assert.Contains("A receptionist runs", receptionist.Detail, StringComparison.Ordinal);
        Assert.Contains("from this machine only", receptionist.Detail, StringComparison.Ordinal);
        var tap = Check(results, "REMOTE-TAP-UNTRUSTED");
        Assert.Equal(BowireSecurityCheckStatus.Safe, tap.Status);
        Assert.Contains("The remote tap runs", tap.Detail, StringComparison.Ordinal);
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }
}
