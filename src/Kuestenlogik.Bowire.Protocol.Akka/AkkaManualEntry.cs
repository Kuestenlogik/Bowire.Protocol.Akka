// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// How a call to the Akka plugins is entered by hand (#91), for Compose and
/// the freeform form: each call kind is one of the plugin's methods, with the
/// method type it really has and its request as the body example.
/// </summary>
/// <remarks>
/// Nothing here is a field of its own: every option travels in the request
/// body, as it does when the method is picked from discovery, so the example
/// shows them all and the user edits it.
/// </remarks>
public static class AkkaManualEntry
{
    private const string Tap = BowireAkkaProtocol.TapServiceName;

    private static BowireManualCallKind Monitor => new("monitor", "Watch messages", "ServerStreaming")
    {
        Service = Tap,
        Method = BowireAkkaProtocol.MonitorMethodName,
        Description = "Every message landing in a tapped mailbox, and the dead letters, as they happen.",
        BodyExample = """{ "paths": ["/user/*"], "messageTypes": [], "includeDeadLetters": true, "payloadFormat": "auto" }""",
    };

    /// <summary>
    /// The embedded plugin's calls: watching, throughput and the types seen as
    /// streams or snapshots, the mailboxes as a snapshot, the actors' lifecycle
    /// as a stream and their restarts as a snapshot, and Tell as a channel.
    /// Tell works only where the host allows it; the call is refused otherwise.
    /// </summary>
    public static BowireManualEntryForm Embedded { get; } = new(
    [
        Monitor,
        new BowireManualCallKind("throughput", "Throughput", "ServerStreaming")
        {
            Service = Tap,
            Method = BowireAkkaProtocol.ThroughputMethodName,
            Description = "Messages per second per actor, every interval, busiest first.",
            BodyExample = """{ "intervalMs": 1000, "top": 50 }""",
        },
        new BowireManualCallKind("mailboxes", "Mailboxes", "Unary")
        {
            Service = Tap,
            Method = BowireAkkaProtocol.MailboxesMethodName,
            Description = "Depth and the next queued messages of each tap mailbox, without taking any off.",
            BodyExample = """{ "path": "akka://Harbor/user", "head": 5, "nonEmptyOnly": false }""",
        },
        new BowireManualCallKind("types", "Message types seen", "Unary")
        {
            Service = Tap,
            Method = BowireAkkaProtocol.TypesMethodName,
            Description = "The message types the tap has seen while somebody watched.",
            BodyExample = "{}",
        },
        new BowireManualCallKind("tree", "Actor tree", "Unary")
        {
            Service = TreeMethods.ServiceName,
            Method = TreeMethods.ChildrenMethodName,
            Description = "An actor's children a page at a time, each with its type, child count, mailbox depth and restarts.",
            BodyExample = """{ "path": "/user", "pageSize": 100, "pageToken": "" }""",
        },
        new BowireManualCallKind("lifecycle", "Lifecycle events", "ServerStreaming")
        {
            Service = LifecycleMethods.ServiceName,
            Method = LifecycleMethods.EventsMethodName,
            Description = "Actors started, stopped, restarted and resumed, with the directive and the exception behind it. Needs akka.actor.telemetry.enabled = on.",
            BodyExample = """{ "paths": ["/user/*"], "actorTypes": [] }""",
        },
        new BowireManualCallKind("restarts", "Restarts", "Unary")
        {
            Service = LifecycleMethods.ServiceName,
            Method = LifecycleMethods.RestartsMethodName,
            Description = "The actors restarted since the plugin started, most restarts first. Needs akka.actor.telemetry.enabled = on.",
            BodyExample = """{ "paths": [], "actorTypes": [], "top": 50 }""",
        },
        new BowireManualCallKind("log", "Log events", "ServerStreaming")
        {
            Service = LogMethods.ServiceName,
            Method = LogMethods.EventsMethodName,
            Description = "The actor system's own log events as they are logged, from a level up, by source and actor path.",
            BodyExample = """{ "minLevel": "Info", "sources": [], "paths": ["/user/*"] }""",
        },
        new BowireManualCallKind("ask", "Ask", "Unary")
        {
            Service = Tap,
            Method = BowireAkkaProtocol.AskMethodName,
            Description = "Send a message and wait for the reply, with the round trip; only types and actors the host allows.",
            BodyExample = """{ "path": "/user/dock-1", "messageType": "Harbor.Messages.ScheduleArrival", "message": {}, "timeoutMs": 5000 }""",
        },
        new BowireManualCallKind("tell", "Tell", "Duplex")
        {
            Service = Tap,
            Method = BowireAkkaProtocol.TellMethodName,
            Description = "Send messages to an actor and read its replies; only types and actors the host allows.",
            BodyExample = """{ "path": "/user/dock-1", "messageType": "Harbor.Messages.ScheduleArrival", "message": {} }""",
        },
    ])
    {
        UrlPlaceholder = "akka://embedded",
    };

    /// <summary>
    /// The remote plugin's one call: the message stream relayed over
    /// ClusterClient. Its invoke answers <c>stream-only</c>, so it offers no
    /// unary call.
    /// </summary>
    public static BowireManualEntryForm Remote { get; } = new([Monitor])
    {
        UrlPlaceholder = "akka.tcp://Harbor@10.0.0.5:4053?clientHost=10.0.0.9",
    };
}
