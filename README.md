# Kuestenlogik.Bowire.Protocol.Akka

[![CI](https://img.shields.io/github/actions/workflow/status/Kuestenlogik/Bowire.Protocol.Akka/ci.yml?branch=main&label=CI)](https://github.com/Kuestenlogik/Bowire.Protocol.Akka/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Kuestenlogik/Bowire.Protocol.Akka/branch/main/graph/badge.svg)](https://codecov.io/gh/Kuestenlogik/Bowire.Protocol.Akka)
[![NuGet](https://img.shields.io/nuget/v/Kuestenlogik.Bowire.Protocol.Akka)](https://www.nuget.org/packages/Kuestenlogik.Bowire.Protocol.Akka)
[![License](https://img.shields.io/github/license/Kuestenlogik/Bowire.Protocol.Akka)](https://github.com/Kuestenlogik/Bowire.Protocol.Akka/blob/main/LICENSE)
[![Bowire](https://img.shields.io/badge/Bowire-%E2%89%A5%202.2.1%2C%20%3C%203.0-006B9F)](https://github.com/Kuestenlogik/Bowire/blob/main/docs/architecture/compatibility.md)

Bowire protocol plugin for **[Akka.NET](https://getakka.net/)** actor systems. Streams every message that lands in a tap-mailboxed actor's mailbox — plus the actor system's dead letters — into the [Bowire](https://github.com/Kuestenlogik/Bowire) workbench, so you can watch a live actor system the same way you watch gRPC streams or MQTT topics.

## What it does

- **Mailbox tap** — a custom Akka.NET `MailboxType` (`BowireTapMailbox`) wraps the standard unbounded (deque-based, so stashing actors work) queue and forwards every enqueue to a per-actor-system extension. Opt in globally (default-mailbox swap) or per actor (`Props.WithMailbox(...)`).
- **DeadLetters capture** — the extension subscribes to the actor system's `EventStream` and republishes every `Akka.Event.DeadLetter` through the same channel with `IsDeadLetter = true`, so undeliverable messages surface without any per-actor opt-in.
- **`IExtension` integration** — `BowireAkkaExtension` owns the active subscriber list and the dead-letter bridge. When nobody is watching, each enqueue costs a single subscriber-count check; the message is only marshalled once at least one subscriber is attached.
- **Bowire streaming pane** — `BowireAkkaProtocol` exposes two server-streaming methods — `Tap/MonitorMessages` yields `TappedMessage` envelopes as JSON, `Tap/Throughput` messages per second per actor — and one unary method, `Tap/Mailboxes`, that shows what is waiting in each tapped mailbox.
- **Actor tree** — `Tree/Children` lists the live hierarchy a page at a time; the workbench shows it as a tree that loads on expand and follows changes live.
- **Lifecycle** — `Lifecycle/Events` streams actors starting, stopping, restarting and resuming, with the supervisor's directive and the exception behind it; `Lifecycle/Restarts` lists which actors restarted how often. Both read Akka's own actor telemetry.
- **Log** — `Log/Events` streams the actor system's own log events, filterable by level, source and actor path.

## How it works

```
actor mailbox ─enqueue─▶ BowireTapMailbox ─▶ BowireAkkaExtension ─fan-out─▶ subscriber channels ─▶ Tap/MonitorMessages ─JSON─▶ Bowire UI
                                                    ▲
             EventStream DeadLetter ────────────────┘
```

`BowireTapMailbox` wraps Akka's `UnboundedMessageQueue`; the dequeue path is untouched, so the tap never changes delivery order or semantics. On each enqueue it hands a `TappedMessage` to the process-wide `BowireAkkaExtension`, which fans out to every subscribed Bowire client over a bounded, drop-oldest channel — a slow viewer can never stall the actor system. Dead letters reach the same fan-out through an `EventStream` subscription.

## Requirements

- .NET 10
- Akka.NET ≥ 1.5
- A Bowire-enabled host — `Kuestenlogik.Bowire` ≥ 2.13.0, < 3.0 (see the [compatibility matrix](https://github.com/Kuestenlogik/Bowire/blob/main/docs/architecture/compatibility.md))
- From 1.6, the workbench views (actor tree, cluster members) call the plugin through Bowire's widget API `ctx.host.invoke` / `invokeStream` and need Bowire ≥ 2.14

## Install

```sh
dotnet add package Kuestenlogik.Bowire.Protocol.Akka
```

## Use

### 1. Register the actor system in DI

```csharp
using Akka.Actor;
using Microsoft.Extensions.DependencyInjection;

var system = ActorSystem.Create("MyApp", hocon);
builder.Services.AddSingleton(system);
builder.Services.AddBowire(); // discovers this plugin automatically
```

### 2. Opt actors into the tap mailbox

**Per actor** — surgical, only the actors you name are tapped:

```hocon
akka.actor.bowire-tap = {
  mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
}
```

```csharp
var orders = system.ActorOf(
    Props.Create<OrdersActor>().WithMailbox("akka.actor.bowire-tap"),
    "orders");
```

**Globally** — every actor created afterwards is tapped:

```hocon
akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
```

Actors with a stash, persistent actors among them, run on the tap mailbox too: its queue is deque-based, so what an actor unstashes goes back to the head in order, and the mailbox view shows it there. It is tapped once, when it first arrived. In the global mode Akka gives such an actor a mailbox of its own unless the requirement is mapped to the tap as well:

```hocon
akka.actor.bowire-tap.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
akka.actor.mailbox.requirements {
  "Akka.Dispatch.IUnboundedDequeBasedMessageQueueSemantics" = akka.actor.bowire-tap
}
```

Both modes capture dead letters, and they can be combined — an actor that asks for the named tap mailbox explicitly is tapped once, not twice. The dead-letter bridge is created when the first Bowire client subscribes, so it never runs into the actor system's own bootstrap (up to 1.0.21 it was spawned at bootstrap, which the global mode made fail — dead letters were silently missing there). Should creating it ever fail, the actor system's log says so and the next subscriber tries again.

### Or: on Akka.Hosting, without HOCON

A host that builds its actor system with [Akka.Hosting](https://github.com/akkadotnet/Akka.Hosting) adds the separate package **`Kuestenlogik.Bowire.Protocol.Akka.Hosting`** and calls `WithBowire()` on the builder instead of steps 1 and 2:

```sh
dotnet add package Kuestenlogik.Bowire.Protocol.Akka.Hosting
```

```csharp
builder.Services.AddAkka("Harbor", (akka, sp) => akka
    .WithBowire(sp.GetRequiredService<IConfiguration>(), o => o.Tell.Types.Add(HarborJson.Default.ScheduleArrival))
    .WithActors((system, registry) =>
        registry.Register<HarborMasterActor>(system.ActorOf(HarborMasterActor.Build(), "harbor-master"))));
builder.Services.AddBowire();
```

The defaults come from the `Bowire:Akka` configuration section, which code may change after it:

```json
{
  "Bowire": {
    "Akka": {
      "TapAllActors": true,
      "Tell": { "Paths": [ "/user/harbor-master" ], "MessageTypes": [ "Harbor.Messages.CloseBerth, Harbor" ] }
    }
  }
}
```

- `akka.actor.bowire-tap` is always defined, so an actor can ask for it; `TapAllActors` makes the tap the default mailbox, actors with a stash included.
- `Tell.Paths` and `Tell.MessageTypes` are the `bowire.akka.tell` section; `Tell.Types` (code only) adds types with their source-generated JSON type info, so a trimmed or AOT host sends them without reflection. Tell stays off without paths and types.
- What `WithBowire()` writes is the HOCON of steps 1 and 2, so the actor system ends up with the same settings either way. The configuration is read key by key, without the reflection-based binder.
- The actors in Akka.Hosting's `ActorRegistry` carry their key in the actor tree (`names` on each node, a label in the view), and the Tell forms offer the ones the policy allows as targets. Naming allows nothing by itself.

Bowire may be mapped before the host starts: the actor system is Akka.Hosting's DI singleton, and the registry is read on every request, so actors registered while the host starts show up as soon as they are there. A host without Akka.Hosting names its actors itself with `BowireAkkaExtensionProvider.Instance.Apply(system).NameActors(() => …)`.

A runnable host on Akka.Hosting is [`samples/Kuestenlogik.Bowire.Protocol.Akka.Hosting.Sample`](https://github.com/Kuestenlogik/Bowire.Protocol.Akka/tree/main/samples/Kuestenlogik.Bowire.Protocol.Akka.Hosting.Sample) (<http://localhost:5081/bowire>).

### 3. Watch in Bowire

Open the Bowire workbench (`/bowire` in embedded mode, or the `bowire` CLI), pick the **Akka.NET** tab, and stream `Tap/MonitorMessages`. Every message landing in a tapped mailbox — and every dead letter — appears in real time.

To see only part of it, give the request a filter; every field is optional:

```json
{ "paths": ["/user/dock-*"], "messageTypes": ["PortCall*"], "includeDeadLetters": false }
```

`*` stands for any run of characters and a pattern matches the whole value. A path pattern matches the full path (`akka://Harbor/user/dock-*`) or the path from `/user` on; a type pattern the full type name or the simple one. Several patterns of one kind are alternatives, and paths and types must both match. A dead letter's recipient is the dead-letter actor, so a path filter lets dead letters through only if it names that path.

Without discovering first, Compose offers the same calls by hand: watching, throughput, the mailboxes, the types seen, the tree, the lifecycle, the restarts, the log and Tell, each with its request as an example to edit. The remote plugin offers the message stream only.

The filter runs before your stream's buffer, not after it: under load the buffer drops its oldest entries, and what the filter keeps out never takes a place there. A narrow filter therefore also keeps the messages you asked for from being dropped.

### Throughput per actor

`Tap/Throughput` sends a snapshot every interval: the actors that received messages in it, busiest first, each with its count, messages per second and a running total since the stream was opened. The request body is optional:

```json
{ "intervalMs": 1000, "top": 50 }
```

`intervalMs` is clamped to 100–60000; `top: 0` lists every actor. A snapshot looks like:

```json
{
  "Timestamp": "2026-09-28T20:30:01.004Z",
  "IntervalSeconds": 1.002,
  "Actors": [
    { "Path": "akka://Harbor/user/harbor-master", "Messages": 412, "PerSecond": 411.2, "Total": 3950 },
    { "Path": "akka://Harbor/user/dock-1", "Messages": 37, "PerSecond": 36.9, "Total": 402 }
  ]
}
```

For tapped actors, each entry also says how long their messages waited and how long the actor took. `WaitAvgMs`/`WaitP95Ms` cover enqueue to dequeue, and `ProcessingAvgMs`/`ProcessingP95Ms` cover dequeue until the actor is done. `Handled` is the number of messages the actor handled in the interval. That answers whether an actor is slow because messages pile up or because each one takes long:

```json
{ "Path": "akka://Harbor/user/crane-A1", "Messages": 12, "PerSecond": 11.9, "Total": 340, "Handled": 12, "WaitAvgMs": 0.04, "WaitP95Ms": 0.11, "ProcessingAvgMs": 0.21, "ProcessingP95Ms": 0.65 }
```

The tap takes these times without the host doing anything. It reads the enqueue time and the dequeue time, and the actor counts as done when its mailbox next turns to the queue on the same thread. Akka's run loop does that after every message, either for the next one or, at the dispatcher's throughput limit, to check whether more are waiting. The p95 comes from up to 4096 timings per actor and interval, sampled evenly once there are more.

The counts are taken where the tap sees the message, not from the message stream: that stream drops the oldest entries when its reader falls behind, and a figure read off it would be lowest exactly when an actor is busiest. Dead letters count under the dead-letter path. As with the message stream, nothing is counted while nobody watches.

### What is waiting in a mailbox

`Tap/Mailboxes` (in the invoke pane) lists every tapped mailbox with its depth and the oldest queued messages, deepest first:

```json
{ "path": "/user/dock", "head": 5, "nonEmptyOnly": true }
```

`path` is a prefix, from the root as above or with the system's address (`akka://Harbor/user/dock`). All fields are optional; `head` is clamped to 0–100 (default 5). Nothing is taken off a queue: the head is read from a snapshot, and the actor goes on processing every message in the order it was sent. The view knows a mailbox from the moment the actor is created until it stops — registering it is the only cost, once per actor, none per message.

### What the messages would do on the wire

Inside one process Akka never serializes, so a message type that cannot cross the network, or crosses it with a serializer nobody chose, is found only in a cluster. `Serialization/Report` (a stream) finds it before: while it is open, the tap samples the first messages of each tapped type and then every n-th, serializes each with the serializer Akka binds to its type, reads it back, and sends a report every interval:

```json
{ "intervalMs": 2000, "first": 5, "every": 100, "nearPercent": 80 }
```

Each type in the report has its serializer, whether the host bound it on purpose (another serializer than the one `System.Object` falls back to, or a binding for the type or a base class), how many messages were seen and sampled, failures with the last error, and the average and largest size. `findings` flags a type that `fails`, uses the `default-serializer`, comes near the remote transport's `akka.remote.dot-netty.tcp.maximum-frame-size` (`near-frame-size`, from `nearPercent` of it) or is above it (`exceeds-frame-size`); the report names the frame size when the host configures remoting. Messages leaving the node are sampled as they go out when the remoting dispatcher is on the tap mailbox. Serializing happens on the stream's own task, never in the sender's `Tell`; while no report is open nothing is sampled (#118).

### Routers and how they spread their messages

`Routers/List` lists the router actors in path order, each with its router type, whether it is a `pool` (its routees are its children) or a `group` (it sends to actors by path), how many routees it has and whether a resizer changes that. It looks under `/user` by default, or under any actor's `path`; a long list comes a page at a time, `nextPageToken` naming the last router on the page:

```json
{ "path": "/user", "pageSize": 100, "pageToken": "" }
```

`Routers/Routees` (a stream) follows one router: every interval, the routees it names now, each with the messages it got in the interval and since the stream opened, and the messages waiting in its mailbox. A round-robin pool shows even counts; a consistent-hashing one shows where the hashes fall.

```json
{ "path": "/user/workers", "intervalMs": 2000 }
```

The counts come from the tap, so a routee is counted when its mailbox is the tap (for a pool, the routee props' mailbox); an untapped routee is listed with `tapped: false` and no counts. As with throughput, nothing is counted while no stream is open (#108).

### Dispatchers and their threads

`Dispatchers/List` lists the dispatchers actors run on, in id order: the executor its configuration names, whose threads it runs on (`dotnet-thread-pool`, `dedicated` for a fork-join executor or a pinned dispatcher, with how many, or `synchronization-context`), its throughput, how many actors run on it, how many of those have messages waiting and how many messages wait. `Dispatchers/Load` (a stream) samples the same every interval, for all dispatchers or the `ids` asked for, together with the .NET thread pool: its threads, how many are busy and idle, the work items queued for it and those completed in the interval:

```json
{ "intervalMs": 2000, "ids": ["akka.actor.default-dispatcher"] }
```

Every dispatcher on the .NET thread pool shares its threads, so busy and idle are reported once, for the process. Akka does not expose a dedicated thread's state; there, the actors with messages waiting tell how busy the dispatcher is. Each answer reads the actor hierarchy as it is, and nothing is kept between them (#108).

### Messages scheduled to be sent

Akka's scheduler keeps what it scheduled to itself, so seeing it takes an opt-in, as the tap mailbox does. Make Bowire's scheduler the system's:

```hocon
akka.scheduler.implementation = "Kuestenlogik.Bowire.Protocol.Akka.BowireScheduler, Kuestenlogik.Bowire.Protocol.Akka"
```

It hands every call to Akka's own scheduler, built from the same configuration, and keeps a record of each scheduled tell. `Scheduler/Scheduled` lists those still to be sent, in the order they were scheduled: recipient, message type and text, when it was scheduled, when it is due, how often it repeats and how often it fired. An actor timer (`IWithTimers`) shows as Akka's timer message, its text naming the timer's key. Filter by recipient and type as the tap does; a long list comes a page at a time:

```json
{ "paths": ["/user/dock-*"], "messageTypes": ["PortCall"], "pageSize": 100, "pageToken": "" }
```

A one-off leaves the list once it fired or was cancelled, a repeating one once it was cancelled. Scheduled actions carry no message and are not listed. The records are bounded by `bowire.akka.scheduler.max-entries` (default 10000); past it a tell is scheduled as always and counted in `notRecorded`. Without the opt-in the method answers `not-configured` with what to set (#108).

### The actor tree

`Tree/Children` lists an actor's children in name order: each with its type, how many children it has, the messages waiting in its mailbox, its restarts (with actor telemetry on), and whether it is tapped and whether Tell may reach it. It sees every actor, tapped or not, read through Akka's public API. Ask for `/` to get the two guardians, `/user` (the default) or any actor's path:

```json
{ "path": "/user/dock-1", "pageSize": 100, "pageToken": "" }
```

A large parent comes a page at a time: `nextPageToken` names the last child on the page, so a child that starts or stops between two pages never shows twice or goes missing.

In the workbench, the answer comes with the **Actor tree** view: expand an actor to load its children, "show more" for the next page, and with actor telemetry on, the open part of the tree follows starts, stops and restarts live through `Lifecycle/Events`.

A node offers what applies to it, on the row under the pointer: **watch** its messages (`Tap/MonitorMessages` for its path), **watch all** with its descendants, look into its **mailbox** (`Tap/Mailboxes`), and **tell** it a message (`Tap/Tell`) where the host allows it. Watching and the mailbox need a tapped actor. Each opens the method in a new workbench tab with the request filled in; you run it.

### Starts, stops, restarts and the exception behind each

"Why does this actor keep restarting?" `Lifecycle/Events` streams what happens to the actors: each start, stop, restart and resume, with the actor's path and type, and after a failure the supervisor's directive (`Restart`, `Resume` or `Stop`) and the exception, its stack trace and inner exceptions. `Lifecycle/Restarts` lists the actors restarted since the plugin started, most restarts first, each with its latest exception. Both take the tap's patterns, by path and by actor type; `Restarts` also takes `top` (default 50, 0 for all):

```json
{ "paths": ["/user/dock-*"], "actorTypes": ["Crane*"], "top": 10 }
```

An event looks like:

```json
{
  "kind": "restarted",
  "path": "akka://Harbor/user/crane-A1",
  "actorType": "Harbor.Actors.CraneActor",
  "timestamp": "2026-11-29T09:12:04.551Z",
  "directive": "Restart",
  "failure": { "type": "System.InvalidOperationException", "message": "Crane jammed lifting cargo from 103", "stackTrace": "   at Harbor.Actors.CraneActor.OnReceive(Object message) …" }
}
```

The events come from Akka's actor telemetry, which the host switches on; the plugin never changes the actor system's configuration, and without it both calls answer that it is missing:

```hocon
akka.actor.telemetry.enabled = on
```

With it on, Akka publishes an event for every actor that starts, stops or restarts. The plugin counts restarts from the moment it starts in the host, so the first look at `Restarts` is not empty; starts, stops and the supervisors' failure log are subscribed only while somebody watches the stream. The directive comes from the supervisor's failure log, which Akka writes before it acts: a resume and a stop the supervisor ordered carry their exception from there, so a strategy whose logging is switched off leaves a stop without one. This works for every actor, not only tapped ones, and in the embedded plugin; the remote plugin does not offer it yet.

### The actor system's log, next to its messages

`Log/Events` streams the actor system's own log events as they are logged, so cause and effect sit on one timeline with the messages: level, source, the logging type, the actor's path where an actor logged it, the formatted message, timestamp, thread, and an exception with its inner ones. Filter from a level up, by source (an actor's path or a non-actor logger's name, or the logging type by full or simple name) and by actor path:

```json
{ "minLevel": "Warning", "sources": ["Cluster*"], "paths": ["/user/dock-*"] }
```

A path filter keeps out events logged outside any actor. The stream shows what the system logs: the plugin never changes its log configuration, so Debug events appear only where the host's `akka.loglevel` publishes them; the method's description names the level the system runs at. The events are subscribed only while somebody watches.

### Sending a message (off by default)

`Tap/Tell` sends a message to an actor and shows what it sends back — as a duplex channel, or once from the invoke pane (with `replyTimeoutMs` it waits for the first reply). It exists only when the host allows it; the workbench cannot switch it on. Allow it in code:

```csharp
BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
    .EnableTell(new TellPolicy(
        paths: ["/user/dock-*"],
        messageTypes: [typeof(ScheduleArrival), typeof(CloseBerth)]));
```

or in HOCON:

```hocon
bowire.akka.tell {
  paths = ["/user/dock-*"]
  message-types = ["Harbor.Messages.ScheduleArrival, Harbor"]
}
```

Both read each message type by reflection, so neither works in a trimmed or AOT host. There, list the types with their source-generated JSON type info instead. The message is then read without reflection, under the options of your `JsonSerializerContext`:

```csharp
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(ScheduleArrival))]
[JsonSerializable(typeof(CloseBerth))]
partial class HarborJson : JsonSerializerContext;

BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
    .EnableTell(TellPolicy.For(["/user/dock-*"], HarborJson.Default.ScheduleArrival, HarborJson.Default.CloseBerth));
```

For the HOCON section, register the types when you create the actor system. A name in `message-types` that matches a registered type (by full name, with or without its assembly) is read through it; any other name falls back to reflection, which an AOT host refuses with a log line. Registering a type allows nothing by itself: only the names in `message-types` are sent.

```csharp
var setup = BootstrapSetup.Create().WithConfig(config)
    .And(new BowireAkkaSetup(HarborJson.Default.ScheduleArrival));
var system = ActorSystem.Create("Harbor", setup);
```

A request names a concrete actor, one of the listed types, and the message as JSON:

```json
{ "path": "/user/dock-1", "messageType": "Harbor.Messages.ScheduleArrival", "message": { "shipId": 101 } }
```

What the policy decides is all that is decided:

- **Only listed types.** The JSON is deserialized into exactly the type chosen from the list; a `$type` in the body is ignored, so a request cannot name a type the host did not list.
- **Only concrete, local paths.** An actor selection understands more than a path — `*` sends to every match, `..` climbs to the parent (`/user/dock-1/../admin` would pass a `/user/dock-*` pattern), another address sends over the network. None of that is accepted.
- **Every tell is logged** in the actor system's own log, with path and type; enabling Tell logs a warning naming what is allowed.
- `DisableTell()` takes the permission back; an open channel refuses from then on.

The tells come from an actor created for the channel, so a reply to `Sender` arrives in the channel rather than in dead letters.

#### Ask: send and wait for the reply

`Tap/Ask` sends one message under the same policy and waits for the reply:

```json
{ "path": "/user/harbor-master", "messageType": "Harbor.Messages.ScheduleArrival", "message": { "shipId": 7 }, "timeoutMs": 5000 }
```

The answer is the reply, or `timedOut: true` with status `Timeout`. Either way it includes the round trip in milliseconds and the `correlationId` under which the message stream shows request and reply as a pair (see [the envelope](#the-envelope)). `timeoutMs` is 1–30000 and defaults to 5000. A reply that comes after the timeout still shows up in the stream, as a dead letter with the same correlation.

#### A form per message type

With Tell allowed, discovery also lists a **Tell** service. Each allowed type is one of its methods, and its form has the type's fields: names as the JSON carries them, after your context's naming policy; enums as a choice where the type is written by name; nested types as nested forms; lists as repeated fields. Only the path and the reply timeout are left to fill in around it. The form sends exactly its own type; the gateway checks it like any other tell. Two allowed types with the same name appear under their full names.

`Tap/Types` lists the message types the tap has seen while somebody watched, how often, and whether Tell allows each. That shows what flows through the system even where nothing may be sent.

### Holding a flow step to the messages it causes

A Bowire flow step can expect frames on a stream after its call (Bowire 2.13). With Akka, that means the step Tells one actor, and the expectation waits for the message another actor receives in turn. The flow subscribes to the stream before the step. The plugin confirms the subscription once its reader is registered with the actor system, so a message the step causes is never missed. This holds for `Tap/MonitorMessages`, `Lifecycle/Events` and `Log/Events`. Sampled streams such as `Tap/Throughput` start reading at once.

```json
{
  "service": "Tell", "method": "String",
  "body": "{ \"path\": \"/user/dock\", \"message\": \"berth 4\" }",
  "stream": {
    "service": "Tap", "method": "MonitorMessages",
    "body": "{ \"paths\": [\"/user/crane\"] }",
    "match": [
      { "kind": "body-path", "target": "Recipient", "operator": "contains", "expected": "/user/crane" },
      { "kind": "body-path", "target": "Payload", "operator": "contains", "expected": "berth 4" }
    ],
    "timeoutMs": 5000
  }
}
```

The tap's frames carry `Recipient`, `Sender`, `MessageType`, `Payload` and `Timestamp`, as in the stream pane. `bowire test` reports the expectation with the step, naming the stream.

### Replaying a recorded tap

A recording of `Tap/MonitorMessages` plays back into an actor system as a Bowire flow's **Replay** step (Bowire 2.13). Each recorded message is told again to its recipient, an ask is asked again, at the recorded pace or as fast as possible, and into this system or another one. That reproduces the exact sequence of messages that led to a bug.

Every send goes through the host's Tell policy. The first send the policy refuses stops the playback, and the step names that send and the policy's reason.

- Record with `"payloadFormat": "properties"` in the MonitorMessages request. A string message is its own payload. Any other type is rebuilt from the frame's structured payload, so the recipient gets the same message type with the same values.
- Not sent again: dead letters, the processed-timing events, replies (they went to an ask's temporary actor), messages leaving for another node, recipients outside `/user`, and messages of another type recorded without a structured payload. The step counts these as skipped.

### Following one request into the actor system (trace context)

Bowire follows one request across protocols by its W3C trace id (Bowire 2.13): every frame with a top-level `traceparent` joins its trace on the correlated timeline. The tap writes that field from the trace context the message was sent in. That is the sender's `Activity.Current` when the message was enqueued, which is where OpenTelemetry and Phobos instrumentation keep it in-process. A message sent outside any activity has no `traceparent`.

A Tell or Ask from the workbench runs inside the call's trace. The plugin starts an activity whose parent is the call's `traceparent`, so the host's instrumentation and the tap both see the call's trace, with a span of its own. This holds for the invoke pane, the typed Tell forms, the `Tap/Tell` channel, and sends the `bowire` CLI makes over the remote tap: the relay runs them in the host inside the same trace, and the frames it returns keep their `traceparent`.

### Letting an agent ask (MCP)

An agent looking into "why do dead letters pile up?" or "which actor is the bottleneck?" can use the same views as a person in the workbench. Bowire's MCP adapter offers the plugin's methods as MCP tools, each with the typed request of its form. Add the package `Kuestenlogik.Bowire.Protocol.Mcp` and point the adapter at the embedded system:

```csharp
builder.Services.AddBowire();
builder.Services.AddBowireMcpAdapter(o => o.UpstreamServerUrl = "akka://embedded");
// ...
app.MapBowire();
app.MapBowireMcpAdapter();   // /bowire/mcp/adapter
```

The tools are the plugin's own calls, nothing beside them:

| Tool | What it answers |
|---|---|
| `Tree_Children` | an actor's children, a page at a time |
| `Tap_Mailboxes` | depth and the next queued messages per mailbox |
| `Lifecycle_Restarts` | restarts per actor, with the exception behind them |
| `Tap_Types` | the message types seen, and whether Tell allows each |
| `Tell_<Type>`, `Tap_Ask` | send a message, or send and wait for the reply: only when the host's Tell policy allows it, and logged as every tell is |

Without a Tell policy there are no Tell or Ask tools. `Tap/Tell` itself is a channel the client keeps writing into, so it is not a tool. An agent sends through the typed `Tell` forms instead, whose tools spell out the fields of their message type, nested messages and enum values included, so an agent sees the shape it has to send.

The streams are tools too: `Tap_MonitorMessages`, `Tap_Throughput`, `Lifecycle_Events` and `Log_Events`. A call returns a sample of the stream, never the stream itself: the messages that arrive until `_maxFrames` or `_durationMs`, or until the stream ends. The adapter's options cap both bounds (by default 200 frames and 30 s).

### What the actor system exposes (security checks)

The plugin brings its own checks to Bowire's OWASP scan (`bowire scan`, or the workbench's scan). It reads them from the host's actor system: its configuration, the actors that run, and the Tell policy. It sends nothing but an `Identify` to see whether an actor runs. Each result lands under its OWASP entry in the scan report and SARIF, and names the setting to change:

| Check | Reported when | OWASP |
|---|---|---|
| `REMOTING-NO-TLS` | the provider is `remote` or `cluster` and `akka.remote.dot-netty.tcp.enable-ssl` is off. The severity is high when the system listens beyond loopback, low when it listens only on loopback | API8:2023, CWE-319 |
| `RECEPTIONIST-OPEN` | a ClusterClient receptionist runs, and remoting is reachable from the network without TLS | API8:2023, CWE-306 |
| `REMOTE-TAP-UNTRUSTED` | Bowire's remote tap (`EnableBowireRemoteTap`) runs on such a transport. The severity is critical when `bowire.akka.remote-tap.allow-tell = on` or `bowire.akka.cluster.allow-down = on` | API8:2023, CWE-319 |
| `TELL-POLICY-WIDE` | a Tell path pattern reaches every user actor (`/user/*`) or system actors (`*`, `/*`), or a message type is `object`, abstract or an interface | API5:2023, CWE-284 |

The checks run when the plugin sits in a host with an actor system, and the scan's target is `akka://…`, `akka.tcp://…` or empty. For a target of another protocol they answer nothing.

## Who is in the cluster

For a host that runs Akka.Cluster, the separate package **`Kuestenlogik.Bowire.Protocol.Akka.Cluster`** adds a `Cluster` service (hosts without a cluster need not pull in Akka.Cluster):

```bash
dotnet add package Kuestenlogik.Bowire.Protocol.Akka.Cluster
```

```csharp
builder.Services.AddBowireAkkaCluster();
```

- **`Cluster/Members`** — every member as this node sees it: address, roles, status (`joining`, `up`, `weakly-up`, `leaving`, `exiting`, `down`, `removed`), whether this node can reach it, and its app version; the leader and the leader of each role. `{ "roles": ["office"] }` narrows it to members with one of the roles, `{ "nodes": ["akka.tcp://Harbor@10.0.0.5:4053"] }` to members at these addresses.
- **`Cluster/Events`** — members joining, coming up, leaving, exiting, being downed and removed, becoming unreachable and reachable again, and leader and role leader changes, as they happen. It starts with the current members as events; `{ "initialState": false }` follows changes only. `roles` and `nodes` narrow it as for `Members`; with `nodes`, a leader change comes through when the new leader is one of them.
- **`Cluster/Down`** — mark a member down, for a node that is gone for good while the split-brain resolver has not decided: `{ "address": "akka.tcp://Harbor@10.0.0.5:4053" }`. Off unless the host allows it:

  ```hocon
  bowire.akka.cluster.allow-down = on
  ```

  The node answering does not down itself from here. Every downing leaves a warning in the host's log (`Bowire: the workbench downed … (it was up).`). Over the remote tap the host's setting decides as well, and the security checks rate an untrusted remote tap critical while downing is allowed (`REMOTE-TAP-UNTRUSTED`).

In the workbench, a `Cluster/Members` answer comes with the **Cluster members** view (#127): a row per node with its status, roles and app version, the node answering, the leader and the role leaders marked, unreachable nodes highlighted. It follows `Cluster/Events` and reads the members again on every change, so it shows the cluster's own state as it moves.

Both methods also answer a top-level `topology` (#142), which Bowire's **Topology** view draws as a graph when the host loads `Kuestenlogik.Bowire.Topology`:

- a node per member, with its status (up, joining, leaving, down, or unreachable from the answering node), its roles, and the answering node, the leader and the role leaders marked as roles; the address, status and app version as its detail;
- an edge from the answering node to every other member, unreachable where it cannot reach it. Akka.NET publishes only what this node observes, so the graph is this node's view;
- on each node the actions **Watch its events**, which opens `Cluster/Events` with that node in `nodes`, and **Tap its actors**, which opens `Tap/MonitorMessages` with that node in `nodes`. Over the remote tap that is the node's own message stream; the embedded tap shows only its own node, and for another node it answers with one frame that says so;
- on every node but the answering one a **Down it** action, which opens `Cluster/Down` for it, while the host allows downing (#149). Like every action it only fills in the request: you run it.

`Cluster/Events` carries the members after each change in every frame, so the graph follows the cluster as it moves.

The same package adds a `Sharding` service for the entity types this node runs sharding for:

- **`Sharding/Regions`** — which node holds which shard of each type, how many entities each shard has, the shards a region failed to start, and whether entities are remembered (`akka.cluster.sharding.remember-entities`). `{ "entityIds": true }` also lists the entity ids of this node's shards; `typeNames` narrows it to some types.
- **`Sharding/Tell`** — a message to one entity by type name and entity id, through its shard region as a `ShardingEnvelope` (Akka.NET routes it with any message extractor). Off unless the host's Tell policy allows the entity's path, `/system/sharding/<type>/<shard>/<id>`, and the message type:

  ```hocon
  bowire.akka.tell {
    paths = ["/system/sharding/orders/*"]
    message-types = ["Harbor.Orders.Cancel, Harbor"]
  }
  ```

  Every tell is logged like the others.
- **`Sharding/Events`** — shards being allocated and rebalanced, as a stream, from two sources:
  - **The coordinator's decisions** — `allocated` (to which node), `rebalance-started` (from which node), `handed-off` — on every node, once the host wraps the allocation strategy it starts sharding with. The host's strategy decides as before; the wrapper only writes down what it decided and publishes it on the PubSub topic `bowire-sharding`:

    ```csharp
    var settings = ClusterShardingSettings.Create(system);
    var strategy = BowireShardAllocation.Observe(system, "orders",
        ClusterSharding.Get(system).DefaultShardAllocationStrategy(settings));
    await ClusterSharding.Get(system).StartAsync("orders", props, settings, extractor, strategy, PoisonPill.Instance);
    ```
  - **This node's shards** — `shard-started`, `shard-stopped` — from the actor telemetry the lifecycle view uses (`akka.actor.telemetry.enabled = on`), with no change to the host: a handoff shows as a shard stopping on one node and starting on another. Without the wrapper, the stream starts with a notice saying how to get the coordinator's view.

  Akka.NET has no public rebalance event; these two are what it offers without changing it.

And a `PubSub` service for Distributed PubSub, the cluster's message bus:

- **`PubSub/Topics`** — the topics across the cluster, with how many subscribers each has, in all and on each node (`nodes`). Every member's mediator is asked for the topics and subscribers on its own node, so a topic shows from any node without waiting for gossip; an unreachable member is not asked, and one that does not answer in time is listed without a count (#129).
- **`PubSub/Subscribe`** — follow a topic from the workbench: every message published to it from now on, with its type and its payload as JSON. `{ "topic": "harbor-news", "group": "bowire" }` subscribes in a group.
- **`PubSub/Publish`** — publish a message to a topic, under the Tell policy: a topic is allowed by its mediator path, `/system/distributedPubSubMediator/<topic>`, beside the message type.

And a read-only `DistributedData` service for the replicator's state, whose value differs per node until it converges:

- **`DistributedData/Keys`** — the keys the replicator holds.
- **`DistributedData/Get`** — a key's value with its CRDT type and a readable rendering: a counter its number (as text, it may exceed 2^53), a flag its state, a set its elements, a register its value with who wrote it when, a map its entries. From this node's replica by default; `{ "key": "visits", "consistency": "majority" }` (or `all`, or a number of replicas) reads across nodes, which shows whether the replicas agree.
- **`DistributedData/Changes`** — a key's value each time it changes on this node, starting with the current one.

Two incident questions get their own services:

- **`Singletons/Where`** — the cluster singleton managers this node runs, and the node each singleton runs on right now: every member is asked (with `Identify`) whether its manager has the singleton, so the answer is what the cluster says, not a guess from member age. More than one node would be listed — the split brain the resolver is there to prevent.
- **`Singletons/Events`** — a singleton starting or stopping on this node, as a handover brings it here or takes it away (needs `akka.actor.telemetry.enabled = on`).
- **`SplitBrain/Strategy`** — the downing provider and, for the Split Brain Resolver, its active strategy, `stable-after` and the strategy's settings.
- **`SplitBrain/Events`** — members becoming unreachable and reachable again, being downed and removed, and the resolver's decisions as it logs them: which side it keeps, whom it downs, why. The log lines need the log level that carries them (`akka.loglevel = INFO` or lower). Only the node that takes the decision logs it: the leader among the reachable nodes, which is the one with the lowest address. The other nodes show the facts (unreachable, downed, removed) without the reasons, so ask the leader, or follow every node over the remote tap.

On an actor system that does not run the cluster provider, these methods answer that `akka.actor.provider = cluster` is missing. Akka.NET has no data centers, so a member carries none. The views run embedded; over the remote tap they come with #117.

## Event-sourced actors: journal, snapshots, recovery

For a host that runs Akka.Persistence, the separate package **`Kuestenlogik.Bowire.Protocol.Akka.Persistence`** adds a `Persistence` service. It only reads: nothing is written, deleted or replayed into an actor.

```bash
dotnet add package Kuestenlogik.Bowire.Protocol.Akka.Persistence
```

```csharp
builder.Services.AddBowireAkkaPersistence();
```

The journal is read through Akka.Persistence.Query, with the read journal the host names by its plugin id; its configuration is the plugin's own, as for the host's own queries (e.g. `InMemoryReadJournal.DefaultConfiguration()` or `SqlPersistence.DefaultConfiguration` as a fallback):

```hocon
bowire.akka.persistence {
  read-journal = "akka.persistence.query.journal.sql"   # or akka.persistence.query.journal.inmem, ...
  snapshot-store = ""                                   # empty: the system's default snapshot store
  answer-timeout = 5s                                   # how long the snapshot store has to answer
}
```

- **`Persistence/PersistenceIds`** — the persistence ids in the journal, in ordinal order, a page at a time. The journal promises no order, so each page reads all ids and sorts them; the token is the last id of a page.
- **`Persistence/Events`** — the events of one persistence id by sequence number, a page at a time: type, the event as JSON (rendered as the tap renders a payload; `payloadFormat` as there, default `auto`), when it was written, and its tags. The token is the last sequence number of a page.
- **`Persistence/FollowEvents`** — the same events from after a token on, then each new one as it is written. An `Events` page's `nextPageToken` or a followed event's `sequenceNr` resumes it exactly there: page up to the head, then follow live.
- **`Persistence/Tagged`** and **`Persistence/FollowTagged`** — the events with one tag, paged and followed the same way, with the event's `offset` as the cursor; where the read journal offers events by tag.
- **`Persistence/Snapshot`** — the latest snapshot of a persistence id: its sequence number, when it was taken, its type and the snapshot as JSON. It is a load from the snapshot store, as a recovering actor asks it.
- **`Persistence/Recoveries`** — the recovery of persistent actors as it happens: `started`, then `completed` with the snapshot it started from, how many events were replayed, the sequence number it reached and how long it took, or `failed` and why. Read from the tap, so the persistent actors run on the tap mailbox (which serves actors with a stash since #138); `paths` narrows it.

A method whose read journal is not named, or does not offer the query, answers `not-configured` and says why.

## Running streams (Akka.Streams)

For a host that runs Akka.Streams, the separate package **`Kuestenlogik.Bowire.Protocol.Akka.Streams`** adds a `Streams` service:

```bash
dotnet add package Kuestenlogik.Bowire.Protocol.Akka.Streams
```

```csharp
builder.Services.AddBowireAkkaStreams();
```

- **`Streams/Islands`** — every async island of every running materialized stream, a page at a time in path order: the stream it belongs to (`harbor-0`: the materializer's name prefix and the stream's number), its number within the stream, and its **backlog**, the boundary events from its neighbours waiting in its mailbox. A growing backlog in front of an island means it is the slow one. `stream` narrows it to one stream, or to every stream of a materializer by its name prefix. Nothing has to change in the host: islands are actors, found in the actor tree.
- **`Streams/Stages`** — the stages of one island (`island`: a path as `Islands` gives it), each with its name and type, and every connection between them with its state:
  - `waiting-on-demand`: downstream has not asked for the next element, so upstream is backpressured;
  - `waiting-on-input`: downstream asked and upstream has not delivered;
  - `pulling` / `pushing`: a request or an element is on its way;
  - `closed` / `failed`.

  A connection without a `from` or a `to` crosses the island's boundary. A stage's name is the path of every `Named` around it (`plus-one-select`). Akka.NET keeps this state in private fields its island actor alone may touch, so the snapshot is taken inside the island, by a message that runs the way a stage's async callback does; it only reads. An island held up inside a stage cannot answer, and after `bowire.akka.streams.answer-timeout` (default 5 s) the call says so, which already tells where it is stuck. Should a later Akka.NET keep the state elsewhere, the call says it is not available; the islands are still listed.

Akka.Streams counts nothing per stage. Where the host wants numbers, it puts a **meter** into its graph, a flow that passes every element on unchanged, adds no buffer and changes no backpressure:

```csharp
source
    .Via(BowireStreams.Meter<Order>("orders-in"))
    .Via(enrich)
    .Via(BowireStreams.Meter<Order>("orders-enriched"))
    .RunWith(sink, materializer);
```

- **`Streams/Meters`** — the running meters in the order they started, a page at a time: name, island, elements passed through, and the time spent waiting on input (asked upstream, nothing came yet) and on demand (passed an element on, downstream has not asked again). `names` narrows it (`orders-*`).
- **`Streams/Rates`** — per interval (`intervalMs`, default 2000), each meter's elements per second and the share of the interval it waited on input and on demand. Two meters around a stage tell where the time goes: much waiting on demand in front of it and on input behind it means that stage is the slow one.
- **`Streams/Events`** — a meter's stream `running`, `completed`, `failed` (with the reason), `cancelled` by downstream, or `stopped` when it was torn down without either, with the elements it passed until then.

## Standalone: attach the bowire CLI to a running cluster

Everything above runs embedded — the workbench inside the host. To watch a cluster from the standalone `bowire` CLI instead, add the separate package **`Kuestenlogik.Bowire.Protocol.Akka.Remote`** (it brings Akka.Cluster.Tools; embedded-only users don't need it).

In the host, which has to run Akka.Cluster, opt in:

```csharp
using Kuestenlogik.Bowire.Protocol.Akka.Remote;

system.EnableBowireRemoteTap();
```

That starts a relay at `/user/bowire-tap-relay` and registers it with the ClusterClient receptionist. The CLI, with the same package installed as a plugin, connects to a contact point of the cluster:

```bash
bowire --url "akka.tcp://Harbor@10.0.0.5:4053?clientHost=10.0.0.9"
```

and offers what an embedded workbench offers: `Tap/MonitorMessages` with the same filter and `payloadFormat`, `Tap/Mailboxes`, `Tap/Throughput`, the actor tree, lifecycle and log (#117). The host's own plugin answers every call, so filters, rendering and counting run in the host and only results cross the network. To also offer what other packages add — the cluster views of `Kuestenlogik.Bowire.Protocol.Akka.Cluster` — hand the relay the host's services: `system.EnableBowireRemoteTap(app.Services)`. The CLI runs a small actor system of its own that the relay sends back to; `clientHost` is the name it binds and advertises, and it has to be reachable from the cluster (default `localhost`).

- **One tap across the cluster.** Every node that calls `EnableBowireRemoteTap()` serves the message stream, and the CLI subscribes to all of them through the one contact point (#113). Each message names its `node`; `{ "nodes": ["akka.tcp://Harbor@10.0.0.6:4053"] }` narrows the stream to some nodes. A node that joins is picked up at the next renewal (within 10 s), one that leaves drops out; with `{ "nodeEvents": true }` the stream also says so, with a frame per node subscribing and going quiet for longer than the lease.
- **A message across nodes.** A tapped message whose sender lives on another node names that node (`senderNode`). With one more HOCON line on a node, its tap also shows the messages leaving it for other nodes, as Akka.Remote takes them — `direction: "sent"`, with the recipient on the other node:

  ```hocon
  akka.remote.default-remote-dispatcher.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
  ```

  In the CLI's cluster-wide tap, the send on one node and the arrival on another are then tied together: a `kind: "transit"` frame with both nodes, both times and `transitMs`, the time across as the two nodes' clocks tell it (#130). Akka's own traffic between the nodes (heartbeats, gossip) stays out. The message is read out of Akka.Remote's internal `EndpointManager.Send` by reflection; a version of Akka.Remote that changes it shows no sends rather than wrong ones.
- **Through Akka.Management.** A cluster that runs Akka.Management can be reached by its HTTP endpoint instead: `bowire --protocol akka-remote --url http://10.0.0.5:8558` reads the receptionist from `/cluster-client/receptionist` and connects there (a base path and `?clientHost=` carry over), and adds `Cluster/SeedNodes` from `/bootstrap/seed-nodes` (#131). A host without the relay still answers that one method. Akka.Management for .NET serves no member, shard or health routes; members and shards come over the relay, and health checks from Akka.HealthCheck's ASP.NET endpoints can be called with Bowire's REST plugin.
- **Read-only unless the host says otherwise.** Tell, Ask and the other sending methods (the typed Tell forms, `Sharding/Tell`, `PubSub/Publish`) are neither offered nor carried out over the relay until the host sets `bowire.akka.remote-tap.allow-tell = on`. Then the host's Tell policy decides what may be sent where, exactly as embedded, and the host logs every tell. Anyone who can reach the receptionist can then send what the policy allows: turn it on only for a cluster whose ClusterClient access you control. The `Tap/Tell` channel stays embedded-only.
- **Off unless enabled**, and enabling logs a warning.
- **Message contents cross the network.** Akka remoting is not authenticated unless you configure TLS — enable the relay where the network is trusted, or with remoting secured.
- **A CLI that goes away stops being served**: it renews its subscription every 10 s and the relay drops one not renewed for 30 s (`bowire.akka.remote-tap { lease = 30s, heartbeat = 10s }` in the host). The relay's heartbeat keeps ClusterClient's response tunnel, which closes after 30 s of silence, open in quiet times.

## The envelope

Each observation is a `TappedMessage`, serialized to JSON:

```json
{
  "Recipient": "akka://Harbor/user/dock-1",
  "Sender": "akka://Harbor/user/harbor-master",
  "MessageType": "Kuestenlogik.Bowire.Protocol.Akka.Sample.Actors.ScheduleArrival",
  "Payload": "ScheduleArrival { ShipId = 101, ShipName = Nordstern }",
  "Timestamp": "2026-07-06T09:14:22.187Z",
  "IsDeadLetter": false
}
```

`Payload` is the message's `ToString()` — always there, whatever the message is. For its fields, pick a `payloadFormat` in the `MonitorMessages` request (the workbench offers it as a drop-down; it combines with the filter). Each message then also carries `PayloadJson`, the message as a JSON object:

| `payloadFormat` | `PayloadJson` |
|---|---|
| `none` (default) | not sent |
| `auto` | the most readable rendering that works: a JSON serializer the actor system binds to the type on purpose; protobuf's own JSON mapping for a protobuf message (found by reflection — the plugin has no protobuf dependency); the public properties; the instance fields when the properties show nothing; Akka's default JSON as the last resort |
| `properties` | the public properties |
| `fields` | the instance fields, public and private, read by reflection — the object's actual state, also for a class that exposes none of it (auto-property backing fields under the property's name; cycles and depth are cut off) |
| `akka` | what the configured serializer would put on the wire: its JSON as is — for Akka's default a type-preserving format where `17` is `{"$": "I17"}` — or, for a binary serializer such as protobuf or Hyperion, `{ "serializer": ..., "bytes": ..., "base64": ... }` |

The tap sees the message before anything serializes it — inside one process Akka never does — so protobuf or Hyperion bindings need no decoding; they only matter for `akka`, which shows what they would send.

A type registered with its source-generated JSON type info — through `BowireAkkaSetup` or `TellPolicy.For`, as for Tell — is written from it in `auto` and `properties`, under your context's options and without reflection; in `auto` a JSON serializer the actor system binds to the type still comes first. Everything else is read by reflection, and only where the host allows it. A trimmed or AOT publish turns `JsonSerializerIsReflectionEnabledByDefault` off by default, and there an unregistered message has `PayloadJson: null` and its `Payload` string. The plugin itself builds with the trim and AOT analyzers on, and its answers (the stream, mailboxes, throughput, Tell) are written from source-generated type info (#120).

Rendering happens inside the sender's `Tell`, so it only happens while somebody asked for it, and once per message and format however many readers did. A message that will not render in the chosen format, or whose JSON is above 256 KB, has `PayloadJson: null` and is delivered as usual.

With `"timings": true` in the `MonitorMessages` request, every message also comes a second time once its actor has handled it. That second event has `"Stage": "processed"`, `WaitMs` (time in the mailbox) and `ProcessingMs` (time the actor took), and leaves out `PayloadJson`. Without the flag, the stream is as before.

None of this costs anything while nobody watches. Timing begins when a throughput view or a reader with `timings` subscribes, and until then the tap mailbox queues messages exactly as Akka's own does. Measured with 2 million messages through one tapped actor and nobody watching: about 109 ns per message before timings existed and about 101 ns after. The check whether anybody watches no longer takes a lock, which more than pays for the rest.

While somebody does watch, the tap takes no lock per message either: the list of readers and counters is replaced as a whole when one comes or goes, and each message reads it once. A throughput view with no message reader counts each message by its actor's path and never turns the message into text. With one throughput view open on the same benchmark, the cost fell from about 730 ns to about 495 ns per message; most of what remains is taking the times (#125).

A message that is part of an ask also carries `CorrelationId` and `Role`. The correlation is the path of the temporary actor Akka creates for each ask. `Role` is `ask` on the request, whose sender is that actor, and `reply` on the answer:

```json
{ "Recipient": "akka://Harbor/user/harbor-master", "Sender": "akka://Harbor/temp/c", "MessageType": "...", "Payload": "...", "CorrelationId": "akka://Harbor/temp/c", "Role": "ask" }
```

Requests are marked for every ask, also between actors inside the system, as long as the asked actor is tapped. A reply goes to the temporary actor, which has no mailbox to tap. The tap therefore sees the reply to an ask from the workbench (`Tap/Ask`, or `Tap/Tell` with `replyTimeoutMs`) and a reply that came too late, which ends up in dead letters. It does not see the reply to an ask inside the system that was answered in time.

## Sample

A runnable end-to-end sample lives under [`samples/Kuestenlogik.Bowire.Protocol.Akka.Sample`](https://github.com/Kuestenlogik/Bowire.Protocol.Akka/tree/main/samples/Kuestenlogik.Bowire.Protocol.Akka.Sample) — three actors in a small harbour workflow plus a 2-second port-call ticker, so the live stream is never quiet.

```sh
dotnet run --project samples/Kuestenlogik.Bowire.Protocol.Akka.Sample
```

Then open <http://localhost:5080/bowire> and stream the Akka.NET tab.

## Documentation

- [ROADMAP.md](https://github.com/Kuestenlogik/Bowire.Protocol.Akka/blob/main/ROADMAP.md) — shipped and planned versions
- [COVERAGE.md](https://github.com/Kuestenlogik/Bowire.Protocol.Akka/blob/main/COVERAGE.md) — what the plugin taps from Akka's surface, and what it deliberately doesn't (yet)

## License

[Apache-2.0](https://github.com/Kuestenlogik/Bowire.Protocol.Akka/blob/main/LICENSE)
