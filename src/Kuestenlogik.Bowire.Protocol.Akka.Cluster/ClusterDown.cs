// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Nodes;
using Akka.Actor;
using Akka.Event;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// #149 — <c>Cluster/Down</c>: mark a member down, as an operator does when
/// a node is gone for good and the split-brain resolver has not decided. Off
/// unless the host sets <see cref="AllowKey"/>; this node never downs itself
/// from here; every downing leaves a warning in the host's own log.
/// </summary>
internal static class ClusterDown
{
    internal const string MethodName = "Down";

    /// <summary>The host's setting that allows downing from the workbench, off by default.</summary>
    /// <remarks>The security checks weigh it for the remote tap (REMOTE-TAP-UNTRUSTED).</remarks>
    internal const string AllowKey = AkkaSecurityChecks.AllowDownKey;

    internal static bool Allowed(ActorSystem system) => system.Settings.Config.GetBoolean(AllowKey, false);

    internal static BowireMethodInfo Method() => new(
        Name: MethodName,
        FullName: $"{ClusterMethods.ServiceName}/{MethodName}",
        ClientStreaming: false,
        ServerStreaming: false,
        InputType: new BowireMessageInfo("DownRequest", $"{ClusterMethods.ServiceName}.DownRequest",
        [
            new BowireFieldInfo("address", 1, "string", "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null)
            {
                Description = "The member to down, by address (e.g. akka.tcp://Harbor@10.0.0.5:4053).",
            },
        ]),
        OutputType: new BowireMessageInfo("DownAnswer", $"{ClusterMethods.ServiceName}.DownAnswer", []),
        MethodType: "Unary")
    {
        Summary = $"Mark a member down, for a node that is gone for good. Off unless the host sets {AllowKey} = on; the node answering does not down itself.",
    };

    internal static InvokeResult Down(ActorSystem system, IReadOnlyList<string> jsonMessages)
    {
        if (!ClusterMethods.RunsCluster(system)) return Answer(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
        if (!Allowed(system)) return Answer("PermissionDenied", $"Downing from the workbench is off: set {AllowKey} = on in the host.");

        var address = ReadAddress(jsonMessages);
        if (string.IsNullOrWhiteSpace(address)) return Answer("InvalidArgument", "An address is required.");

        var cluster = global::Akka.Cluster.Cluster.Get(system);
        if (string.Equals(address, cluster.SelfAddress.ToString(), StringComparison.Ordinal))
            return Answer("PermissionDenied", $"{address} is the node answering: it does not down itself from here. Down it from another node, or let it leave.");
        var member = cluster.State.Members.FirstOrDefault(m => string.Equals(m.Address.ToString(), address, StringComparison.Ordinal));
        if (member is null) return Answer("NotFound", $"{address} is not a member of the cluster.");

        var status = ClusterMethods.StatusName(member.Status);
        system.Log.Warning("Bowire: the workbench downed {0} (it was {1}).", address, status);
        cluster.Down(member.Address);
        return new InvokeResult(
            Response: new JsonObject { ["downed"] = address, ["was"] = status }.ToJsonString(),
            DurationMs: 0,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
    }

    private static string? ReadAddress(IReadOnlyList<string> jsonMessages)
    {
        var body = jsonMessages is { Count: > 0 } ? jsonMessages[0] : null;
        if (string.IsNullOrWhiteSpace(body)) return null;
        try
        {
            using var doc = JsonDocument.Parse(body);
            return doc.RootElement.ValueKind == JsonValueKind.Object
                && doc.RootElement.TryGetProperty("address", out var a) && a.ValueKind == JsonValueKind.String
                ? a.GetString()
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static InvokeResult Answer(string status, string reason) => new(
        Response: new JsonObject { ["reason"] = reason }.ToJsonString(),
        DurationMs: 0,
        Status: status,
        Metadata: new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = reason });
}
