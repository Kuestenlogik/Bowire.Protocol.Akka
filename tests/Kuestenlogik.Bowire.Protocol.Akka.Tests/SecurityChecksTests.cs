// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Akka.Configuration;
using Kuestenlogik.Bowire.Security;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// #110 — the plugin's security checks: what a host's configuration and
/// Tell policy expose. Transports are read from HOCON here, so no test binds
/// a port beyond loopback; the live remote cases are in the Remote tests.
/// </summary>
public sealed class SecurityChecksTests
{
    private const string Remote = "Akka.Remote.RemoteActorRefProvider, Akka.Remote";
    private const string Cluster = "Akka.Cluster.ClusterActorRefProvider, Akka.Cluster";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static BowireSecurityCheckContext Scan(string target) => new(target);

    private static BowireSecurityCheckResult Check(IReadOnlyList<BowireSecurityCheckResult> results, string id) =>
        Assert.Single(results, r => r.Id == id);

    private static (ActorSystem System, BowireAkkaProtocol Protocol) Start(string name)
    {
        var system = ActorSystem.Create(name);
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));
        return (system, protocol);
    }

    // ---- when the plugin answers ----

    [Fact]
    public async Task Without_An_Actor_System_The_Plugin_Answers_Nothing()
    {
        var results = await new BowireAkkaProtocol().RunSecurityChecksAsync(Scan("akka://embedded"), Ct);
        Assert.Empty(results);
    }

    [Theory]
    [InlineData("https://api.example.test")]
    [InlineData("grpc://localhost:5001")]
    public async Task A_Target_Of_Another_Protocol_Gets_No_Akka_Results(string target)
    {
        var (system, protocol) = Start("sec-other-target");
        await using var owned = system.TerminatesOnDispose();
        Assert.Empty(await protocol.RunSecurityChecksAsync(Scan(target), Ct));
    }

    [Theory]
    [InlineData("akka://embedded")]
    [InlineData("akka.tcp://Harbor@10.0.0.5:4053")]
    [InlineData("")]
    public async Task A_Local_System_Without_Tell_Passes_All_Four_Checks(string target)
    {
        var (system, protocol) = Start("sec-local");
        await using var owned = system.TerminatesOnDispose();
        var results = await protocol.RunSecurityChecksAsync(Scan(target), Ct);

        Assert.Equal(["REMOTING-NO-TLS", "RECEPTIONIST-OPEN", "REMOTE-TAP-UNTRUSTED", "TELL-POLICY-WIDE"], results.Select(r => r.Id));
        Assert.All(results, r => Assert.Equal(BowireSecurityCheckStatus.Safe, r.Status));
        Assert.Contains("local", Check(results, "REMOTING-NO-TLS").Detail, StringComparison.Ordinal);
        Assert.All(results, r => Assert.Matches(@"^API\d:2023$", r.OwaspApi));
    }

    // ---- the Tell policy ----

    [Theory]
    [InlineData("/user/dock-*", false, null)]
    [InlineData("/user/crane", false, null)]
    [InlineData("/user/*", true, "medium")]
    [InlineData("*", true, "high")]
    [InlineData("/*", true, "high")]
    public async Task A_Path_Pattern_That_Reaches_Every_Actor_Is_Reported(string pattern, bool wide, string? severity)
    {
        var (system, protocol) = Start("sec-tell-path");
        await using var owned = system.TerminatesOnDispose();
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
            .EnableTell(TellPolicy.FromTypeInfos([pattern], [TellPolicy.ReflectionTypeInfo(typeof(string))]));

        var tell = Check(await protocol.RunSecurityChecksAsync(Scan("akka://embedded"), Ct), "TELL-POLICY-WIDE");

        Assert.Equal(wide ? BowireSecurityCheckStatus.Vulnerable : BowireSecurityCheckStatus.Safe, tell.Status);
        if (wide)
        {
            Assert.Equal(severity, tell.Severity);
            Assert.Contains(pattern, tell.Detail, StringComparison.Ordinal);
            Assert.Equal("CWE-284", tell.Cwe);
            Assert.Contains("bowire.akka.tell.paths", tell.Remediation, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData(typeof(object))]
    [InlineData(typeof(IComparable))]
    [InlineData(typeof(Stream))]
    public async Task A_Message_Type_Any_Message_Fits_Is_Reported(Type type)
    {
        var (system, protocol) = Start("sec-tell-type");
        await using var owned = system.TerminatesOnDispose();
        BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
            .EnableTell(TellPolicy.FromTypeInfos(["/user/crane"], [TellPolicy.ReflectionTypeInfo(type)]));

        var tell = Check(await protocol.RunSecurityChecksAsync(Scan("akka://embedded"), Ct), "TELL-POLICY-WIDE");

        Assert.Equal(BowireSecurityCheckStatus.Vulnerable, tell.Status);
        Assert.Equal("medium", tell.Severity);
        Assert.Contains("object, abstract or an interface", tell.Detail, StringComparison.Ordinal);
    }

    // ---- the transport, read from configuration ----

    [Theory]
    [InlineData("Akka.Actor.LocalActorRefProvider", "", false, false, true)]
    [InlineData(Remote, "akka.remote.dot-netty.tcp { hostname = \"127.0.0.1\", port = 4053 }", true, false, true)]
    [InlineData(Remote, "akka.remote.dot-netty.tcp { hostname = localhost }", true, false, true)]
    [InlineData(Cluster, "akka.remote.dot-netty.tcp { hostname = \"10.0.0.5\", port = 4053 }", true, false, false)]
    [InlineData(Cluster, "akka.remote.dot-netty.tcp { hostname = \"127.0.0.1\", bind-hostname = \"0.0.0.0\" }", true, false, false)]
    [InlineData(Cluster, "akka.remote.dot-netty.tcp { port = 4053 }", true, false, false)]
    [InlineData(Cluster, "akka.remote.dot-netty.tcp { hostname = \"10.0.0.5\", enable-ssl = on }", true, true, false)]
    public void The_Transport_Is_Read_From_The_Configuration(string provider, string hocon, bool remote, bool tls, bool loopback)
    {
        var transport = AkkaSecurityChecks.Transport.Of(ConfigurationFactory.ParseString(hocon), provider);
        Assert.Equal(remote, transport.Remote);
        Assert.Equal(tls, transport.Tls);
        Assert.Equal(loopback, transport.LoopbackOnly);
    }

    [Fact]
    public void Remoting_Reachable_From_The_Network_Without_Tls_Is_Reported_With_Each_Exposure()
    {
        var open = AkkaSecurityChecks.Transport.Of(
            ConfigurationFactory.ParseString("akka.remote.dot-netty.tcp { hostname = \"10.0.0.5\", port = 4053 }"), Cluster);

        var results = AkkaSecurityChecks.Evaluate(open, receptionistRuns: true, remoteTapRuns: true, allowTell: true, allowDown: false, policy: null);

        var remoting = Check(results, "REMOTING-NO-TLS");
        Assert.Equal(BowireSecurityCheckStatus.Vulnerable, remoting.Status);
        Assert.Equal("high", remoting.Severity);
        Assert.Equal("CWE-319", remoting.Cwe);
        Assert.Contains("10.0.0.5:4053", remoting.Detail, StringComparison.Ordinal);
        Assert.Contains("enable-ssl", remoting.Remediation, StringComparison.Ordinal);

        var receptionist = Check(results, "RECEPTIONIST-OPEN");
        Assert.Equal(BowireSecurityCheckStatus.Vulnerable, receptionist.Status);
        Assert.Equal("CWE-306", receptionist.Cwe);

        var tap = Check(results, "REMOTE-TAP-UNTRUSTED");
        Assert.Equal(BowireSecurityCheckStatus.Vulnerable, tap.Status);
        Assert.Equal("critical", tap.Severity);
        Assert.Contains("allow-tell", tap.Detail, StringComparison.Ordinal);
    }

    [Fact]
    public void The_Remote_Tap_Without_Sending_Is_High_Not_Critical()
    {
        var open = AkkaSecurityChecks.Transport.Of(ConfigurationFactory.ParseString("akka.remote.dot-netty.tcp { port = 4053 }"), Cluster);
        var tap = Check(AkkaSecurityChecks.Evaluate(open, false, true, allowTell: false, allowDown: false, null), "REMOTE-TAP-UNTRUSTED");
        Assert.Equal("high", tap.Severity);
        Assert.Contains("all interfaces:4053", tap.Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("allow-tell", tap.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public void The_Remote_Tap_With_Downing_Allowed_Is_Critical_And_Says_Why()
    {
        var open = AkkaSecurityChecks.Transport.Of(ConfigurationFactory.ParseString("akka.remote.dot-netty.tcp { port = 4053 }"), Cluster);
        var tap = Check(AkkaSecurityChecks.Evaluate(open, false, true, allowTell: false, allowDown: true, null), "REMOTE-TAP-UNTRUSTED");
        Assert.Equal("critical", tap.Severity);
        Assert.Contains("down cluster members (bowire.akka.cluster.allow-down = on)", tap.Detail, StringComparison.Ordinal);
        Assert.Contains("bowire.akka.cluster.allow-down off", tap.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("allow-tell", tap.Detail, StringComparison.Ordinal);
    }

    [Fact]
    public void Tls_Makes_Receptionist_And_Remote_Tap_Safe()
    {
        var tls = AkkaSecurityChecks.Transport.Of(
            ConfigurationFactory.ParseString("akka.remote.dot-netty.tcp { hostname = \"10.0.0.5\", enable-ssl = on }"), Cluster);

        var results = AkkaSecurityChecks.Evaluate(tls, true, true, true, true, null);

        Assert.All(results, r => Assert.Equal(BowireSecurityCheckStatus.Safe, r.Status));
        Assert.Contains("over TLS only", Check(results, "REMOTE-TAP-UNTRUSTED").Detail, StringComparison.Ordinal);
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }
}
