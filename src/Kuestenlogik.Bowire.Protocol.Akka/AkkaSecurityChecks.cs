// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using Akka.Actor;
using Akka.Configuration;
using Kuestenlogik.Bowire.Security;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// #110 — what an actor system exposes, read from its own configuration and
/// its running actors: remoting without TLS, a ClusterClient receptionist
/// anyone on the network can talk to, Bowire's remote tap on such a
/// transport, and a Tell policy wider than it needs to be. Read-only:
/// nothing is sent into the system but an <see cref="Identify"/> to see
/// whether an actor runs.
/// </summary>
internal static class AkkaSecurityChecks
{
    /// <summary>The remote tap's relay under <c>/user</c>; <c>BowireRemoteTap.RelayName</c> is this.</summary>
    internal const string RemoteTapRelayName = "bowire-tap-relay";

    private const string Misconfiguration = "API8:2023";
    private const string FunctionLevelAuthorization = "API5:2023";
    private const string ProbeActor = "bowire-security-probe";

    /// <summary>Whether a scan of <paramref name="target"/> is a scan of this plugin's system.</summary>
    internal static bool Covers(string? target) =>
        string.IsNullOrWhiteSpace(target)
        || target.StartsWith("akka://", StringComparison.OrdinalIgnoreCase)
        || target.StartsWith("akka.tcp://", StringComparison.OrdinalIgnoreCase);

    internal static async Task<IReadOnlyList<BowireSecurityCheckResult>> RunAsync(ActorSystem system, CancellationToken ct)
    {
        var config = system.Settings.Config;
        var transport = Transport.Of(config, system.Settings.ProviderClass);
        var receptionist = await RunsAsync(system, "/system/" + ReceptionistName(config), ct).ConfigureAwait(false);
        var tap = await RunsAsync(system, "/user/" + RemoteTapRelayName, ct).ConfigureAwait(false);
        var policy = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).TellPolicy;
        return Evaluate(transport, receptionist, tap, config.GetBoolean("bowire.akka.remote-tap.allow-tell", false),
            config.GetBoolean(AllowDownKey, false), policy);
    }

    /// <summary>The four results from what was read: separate from reading, so each combination can be checked without binding a port.</summary>
    internal static IReadOnlyList<BowireSecurityCheckResult> Evaluate(
        Transport transport, bool receptionistRuns, bool remoteTapRuns, bool allowTell, bool allowDown, TellPolicy? policy) =>
    [
        Remoting(transport),
        Receptionist(transport, receptionistRuns),
        RemoteTap(transport, remoteTapRuns, allowTell, allowDown),
        Tell(policy),
    ];

    private static BowireSecurityCheckResult Remoting(Transport transport)
    {
        const string id = "REMOTING-NO-TLS";
        const string title = "Remoting without TLS";
        if (!transport.Remote)
            return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Safe,
                "The actor system is local (akka.actor.provider is neither remote nor cluster): nothing listens.");
        if (transport.Tls)
            return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Safe,
                $"Remoting listens on {transport.Endpoint} with TLS (akka.remote.dot-netty.tcp.enable-ssl = on).");
        return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Vulnerable,
            $"Remoting listens on {transport.Endpoint} without TLS: messages cross the network in the clear, and any node that reaches the port can join the conversation.")
        {
            Severity = transport.LoopbackOnly ? "low" : "high",
            Cwe = "CWE-319",
            Remediation = "Set akka.remote.dot-netty.tcp.enable-ssl = on with a certificate under akka.remote.dot-netty.tcp.ssl, or bind akka.remote.dot-netty.tcp.hostname to a loopback or private interface.",
        };
    }

    private static BowireSecurityCheckResult Receptionist(Transport transport, bool runs)
    {
        const string id = "RECEPTIONIST-OPEN";
        const string title = "ClusterClient receptionist reachable without restriction";
        if (!runs)
            return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Safe,
                "No ClusterClient receptionist runs in this system.");
        if (transport.Tls || transport.LoopbackOnly)
            return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Safe,
                $"A receptionist runs, reachable on {transport.Endpoint} " + (transport.Tls ? "over TLS only." : "from this machine only."));
        return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Vulnerable,
            $"A ClusterClient receptionist runs and remoting listens on {transport.Endpoint} without TLS: any client that reaches the port can send to every service registered with it.")
        {
            Severity = "high",
            Cwe = "CWE-306",
            Remediation = "Turn on TLS for remoting (akka.remote.dot-netty.tcp.enable-ssl = on), or bind akka.remote.dot-netty.tcp.hostname to an interface only trusted clients reach; register only the services clients need.",
        };
    }

    /// <summary>
    /// The cluster package's setting that lets the workbench down members
    /// (#149). Read here by name: over the remote tap it is one more thing
    /// whoever reaches the port can do.
    /// </summary>
    internal const string AllowDownKey = "bowire.akka.cluster.allow-down";

    private static BowireSecurityCheckResult RemoteTap(Transport transport, bool runs, bool allowTell, bool allowDown)
    {
        const string id = "REMOTE-TAP-UNTRUSTED";
        const string title = "Bowire remote tap on an untrusted transport";
        if (!runs)
            return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Safe,
                "Bowire's remote tap is not enabled in this system.");
        if (transport.Tls || transport.LoopbackOnly)
            return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Safe,
                $"The remote tap runs, reachable on {transport.Endpoint} " + (transport.Tls ? "over TLS only." : "from this machine only."));
        var acts = new List<string>();
        var settings = new List<string>();
        if (allowTell)
        {
            acts.Add("send messages into the system (bowire.akka.remote-tap.allow-tell = on)");
            settings.Add("bowire.akka.remote-tap.allow-tell off unless sending is needed");
        }
        if (allowDown)
        {
            acts.Add($"down cluster members ({AllowDownKey} = on)");
            settings.Add($"{AllowDownKey} off unless downing from the workbench is needed");
        }
        return new(id, title, Misconfiguration, BowireSecurityCheckStatus.Vulnerable,
            $"Bowire's remote tap runs and remoting listens on {transport.Endpoint} without TLS: whoever reaches the port can read the contents of tapped messages"
            + (acts.Count > 0 ? ", and " + string.Join(", and ", acts) + "." : "."))
        {
            Severity = acts.Count > 0 ? "critical" : "high",
            Cwe = "CWE-319",
            Remediation = "Enable the remote tap only on a TLS transport (akka.remote.dot-netty.tcp.enable-ssl = on) or a loopback-bound one"
                + (settings.Count > 0 ? ", and leave " + string.Join(", and ", settings) + "." : "."),
        };
    }

    private static BowireSecurityCheckResult Tell(TellPolicy? policy)
    {
        const string id = "TELL-POLICY-WIDE";
        const string title = "Tell policy wider than it needs to be";
        if (policy is null)
            return new(id, title, FunctionLevelAuthorization, BowireSecurityCheckStatus.Safe,
                "Sending from the workbench is off: no Tell policy.");
        var widePaths = policy.Paths.Where(IsWide).ToList();
        var wideTypes = policy.MessageTypes.Where(t => IsWide(t.Value)).Select(t => t.Key).ToList();
        if (widePaths.Count == 0 && wideTypes.Count == 0)
            return new(id, title, FunctionLevelAuthorization, BowireSecurityCheckStatus.Safe,
                $"The Tell policy names {policy.Paths.Count} path pattern(s) and {policy.MessageTypes.Count} message type(s), none of them open-ended.");
        var parts = new List<string>();
        if (widePaths.Count > 0)
            parts.Add($"path pattern(s) {string.Join(", ", widePaths)} reach every user actor or system actors");
        if (wideTypes.Count > 0)
            parts.Add($"message type(s) {string.Join(", ", wideTypes)} are object, abstract or an interface, so any message can be built");
        return new(id, title, FunctionLevelAuthorization, BowireSecurityCheckStatus.Vulnerable,
            "The Tell policy lets the workbench send more than it needs: " + string.Join("; ", parts) + ".")
        {
            Severity = widePaths.Any(p => TellPolicy.PatternAllows(p, "/system/" + ProbeActor)) ? "high" : "medium",
            Cwe = "CWE-284",
            Remediation = "Name the actors (bowire.akka.tell.paths, or the paths of BowireAkkaExtension.EnableTell) as narrowly as /user/orders-*, and list concrete message types only.",
        };
    }

    /// <summary>A pattern that reaches system actors, or every user actor whatever its name.</summary>
    private static bool IsWide(string pattern) =>
        TellPolicy.PatternAllows(pattern, "/system/" + ProbeActor)
        || (TellPolicy.PatternAllows(pattern, "/user/" + ProbeActor)
            && TellPolicy.PatternAllows(pattern, "/user/" + ProbeActor + "-other/child"));

    private static bool IsWide(Type type) => type == typeof(object) || type.IsInterface || type.IsAbstract;

    private static string ReceptionistName(Config config)
    {
        var name = config.GetString("akka.cluster.client.receptionist.name", "receptionist");
        return string.IsNullOrWhiteSpace(name) ? "receptionist" : name;
    }

    /// <summary>Whether an actor runs at <paramref name="path"/>: an <see cref="Identify"/>, which every selection answers.</summary>
    private static async Task<bool> RunsAsync(ActorSystem system, string path, CancellationToken ct)
    {
        var identity = await system.ActorSelection(path).Ask<ActorIdentity>(new Identify(path), cancellationToken: ct).ConfigureAwait(false);
        return identity.Subject is not null;
    }

    /// <summary>How the system listens, from its configuration.</summary>
    internal sealed record Transport(bool Remote, bool Tls, string Endpoint, bool LoopbackOnly)
    {
        public static Transport Of(Config config, string? providerClass)
        {
            var provider = providerClass ?? "";
            var remote = provider.Contains("Remote", StringComparison.Ordinal) || provider.Contains("Cluster", StringComparison.Ordinal);
            if (!remote) return new(false, false, "", true);
            var tls = config.GetBoolean("akka.remote.dot-netty.tcp.enable-ssl", false);
            var host = config.GetString("akka.remote.dot-netty.tcp.hostname", "");
            var bind = config.GetString("akka.remote.dot-netty.tcp.bind-hostname", "");
            var listen = string.IsNullOrWhiteSpace(bind) ? host : bind;
            var port = config.GetInt("akka.remote.dot-netty.tcp.port", 0);
            var shown = string.IsNullOrWhiteSpace(listen) ? "all interfaces" : listen;
            return new(true, tls, $"{shown}:{port}", IsLoopback(listen));
        }

        private static bool IsLoopback(string host)
        {
            if (string.IsNullOrWhiteSpace(host)) return false;
            if (host.Equals("localhost", StringComparison.OrdinalIgnoreCase)) return true;
            return IPAddress.TryParse(host.Trim('[', ']'), out var ip) && IPAddress.IsLoopback(ip);
        }
    }
}
