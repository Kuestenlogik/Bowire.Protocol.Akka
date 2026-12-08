# Akka.NET coverage

What this plugin covers from the Akka.NET surface, and what it deliberately doesn't (yet).

## Tap surface — what shows up in the Bowire stream

| Source | Carrier | Tested | Notes |
|--------|---------|:-:|-------|
| **Mailbox enqueue** | `BowireTapMailbox` → `BowireTapMessageQueue` | ✅ | Custom `MailboxType` wraps the standard unbounded queue, deque-based so actors with a stash run on it (#138). Every `Enqueue` forwards a `TappedMessage` to the per-`ActorSystem` extension. |
| **DeadLetters** | `BowireAkkaExtension/DeadLetterListener` | ✅ | Subscribes to the system's `EventStream`, republishes every `Akka.Event.DeadLetter` as a `TappedMessage` with `IsDeadLetter = true`. |
| **Remote tap** (standalone CLI) | `Kuestenlogik.Bowire.Protocol.Akka.Remote` — relay behind the ClusterClient receptionist | ✅ | Opt-in on the host (`EnableBowireRemoteTap`), read-only; filter and payload rendering in the host; lease + heartbeat so a vanished CLI stops being served (#27, `RemoteTapTests` against a real one-node cluster over loopback). |
| Cluster gossip / membership | cluster event stream | ⏳ | Not tapped. |
| **Persistence** — journal, snapshots, recovery | `Kuestenlogik.Bowire.Protocol.Akka.Persistence` — Akka.Persistence.Query, the snapshot store, the tap of persistent actors | ✅ | Read-only: persistence ids and events paged by a stable cursor and followed live from it, events by tag, the latest snapshot, recovery started / completed / failed with replay count and duration (#106, `JournalTests` against the in-memory journal and Akka.Persistence.Sql on SQLite). |
| **Akka.Streams** — islands, stages, meters | `Kuestenlogik.Bowire.Protocol.Akka.Streams` — the actor tree, a snapshot taken inside the island, opt-in `BowireStreams.Meter` | ✅ | Islands with their backlog through the public API; stages and who waits on whom by reflection on private interpreter fields, read on the island's own thread; rates, waits and stream ends from meters the host places (#107, `IslandTests`, `StageTests`, `MeterTests`). |
| ActorSystem lifecycle (start, terminate) | `EventStream` `Terminated` | ⏳ | Optional addition once the cluster track lands. |

## Opt-in modes

| Mode | Wiring | Tested |
|------|--------|:-:|
| **Per-actor mailbox** | `Props.WithMailbox("akka.actor.bowire-tap")` + HOCON config block | ✅ |
| **Global default mailbox** | `akka.actor.default-mailbox.mailbox-type = "...BowireTapMailbox..."` | ✅ taps and dead letters (`BowireTapModesTests`) |
| **Mixed** (default tap + actor-specific override) | Both wirings active simultaneously | ✅ each message exactly once (`BowireTapModesTests`) |
| **Akka.Hosting** | `Kuestenlogik.Bowire.Protocol.Akka.Hosting` — `WithBowire()` on the `AkkaConfigurationBuilder`, defaults from `Bowire:Akka`; `ActorRegistry` keys as actor names | ✅ the generated HOCON equals the hand-written one and gives the same Tell policy; tap, Tell and names in a host started after Bowire (#162, `WithBowireTests`) |

Until #33 / #36 the global-default row was ticked while every mailbox test used `Props.WithMailbox` — and that untested mode was the one in which dead-letter capture was silently off.

## Tap envelope (`TappedMessage`)

| Field | Source | Tested |
|-------|--------|:-:|
| `Recipient` | `IActorRef.Path` of the receiving actor, as a string; `…/deadLetters` for a dead letter | ✅ |
| `Sender` | `IActorRef.Path` of the sender, as a string; `<deadLetters>` when there is no sender | ✅ |
| `MessageType` | CLR type name (FQN) of the message | ✅ |
| `Payload` | the message's `ToString()` — a string, not a JSON object | ✅ |
| `PayloadJson` | the message as a JSON object in the format the subscriber picked — `auto`, `properties`, `fields` (reflection, private fields too) or `akka` (the configured serializer's wire output; base64 for binary ones) (#30); null when it will not render or is above 256 KB. Rendered once per message and format, never without a subscriber that asked; protobuf messages in protobuf's own JSON under `auto` (`TypedPayloadTests`). |
| `Timestamp` | UTC `DateTime` at enqueue (or when the `DeadLetter` was republished) | ✅ |
| `IsDeadLetter` | `true` for `EventStream`-republished `DeadLetter`s, else `false` | ✅ |

The stream serialises this record with `System.Text.Json` defaults, so the keys on the wire are exactly these names, PascalCase.

## Plugin contract — `IBowireProtocol`

| Method | Behaviour | Tested |
|--------|-----------|:-:|
| `DiscoverAsync` | Returns one synthetic service `Tap` with two server-streaming methods, `MonitorMessages` and `Throughput`. | ✅ |
| `InvokeStreamAsync` — `MonitorMessages` | Hooks the `BowireAkkaExtension`'s broadcast channel and yields each `TappedMessage` as JSON until cancellation. Multi-subscriber safe. Optional per-subscriber filter by path and message type, applied before the channel (`TapFilterTests`). | ✅ |
| `InvokeStreamAsync` — `Throughput` | A `ThroughputSnapshot` per interval: messages, messages/s and running total per actor path, counted at the tap (not from the dropping channel) — every message counted under load (`ThroughputTests`). | ✅ |
| `InvokeAsync` — `Mailboxes` | Depth and the oldest queued messages of each tap mailbox, deepest first, filterable by path prefix; read from a snapshot, nothing dequeued — a released actor still gets every message in order (`MailboxSnapshotTests`). | ✅ |
| `InvokeAsync` — anything else | Returns synthetic "use the streaming method" guidance. | ✅ |
| `OpenChannelAsync` — `Tell` | Duplex channel: each sent JSON is a tell, replies to the channel's own actor come back (#32). Only when the host allows it; only listed types into only matching, concrete, local paths — `..`, wildcards, other addresses and `$type` refused (`TellTests`). Every tell logged. | ✅ |
| `OpenChannelAsync` — anything else | Returns `null`. | ✅ |

## Coverage measurement

Run from the repo root:

```bash
dotnet test --collect:"XPlat Code Coverage" --results-directory artifacts/cov
```

Latest snapshot (xunit.v3 + Akka.TestKit, 8 tests):

| Component | Line | Branch |
|-----------|:----:|:------:|
| `BowireTapMailbox` | 100 % | 100 % |
| `BowireAkkaExtensionProvider` | 100 % | 100 % |
| `BowireAkkaExtension/DeadLetterListener` | 100 % | 100 % |
| `BowireTapMessageQueue` | 87 % | 62 % |
| `BowireAkkaExtension` | 90 % | 59 % |
| `BowireAkkaProtocol` | 77 % | 75 % |
| **Package total** | **87 %** | **62 %** |

The branch gap is the optional-subscriber paths — branches that fire only when 0 / 1 / many subscribers are attached at the moment of an enqueue, which the steady-state test suite doesn't multiplex against. Lifting them needs an integration-style test that spins up two `InvokeStreamAsync` consumers in parallel; on the 1.1.0 list.
