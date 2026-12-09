# Roadmap

Version numbers are the published NuGet package versions of
`Kuestenlogik.Bowire.Protocol.Akka`, which track the git release tags.

## Shipped

- **1.0.0** — embedded mode, `EventStream`-style mailbox tap, JSON envelope
  of recipient / sender / message type / payload / timestamp.
- **1.0.1** — `DeadLetters` capture via `EventStream` subscription, with the
  `IsDeadLetter` flag on the envelope.
- **1.0.2 – 1.0.21** — dependency, packaging, and CI maintenance; no
  protocol changes.
- **1.1.0** — everything planned for 1.1.0 and 1.2.0, in one release:
  - `Tap/Throughput` — messages per second per actor, counted at the tap (#29).
  - `Tap/Mailboxes` — depth and head of each tap mailbox, nothing dequeued (#28).
  - A filter on `Tap/MonitorMessages` per actor path and message type,
    applied before the stream's buffer (#31).
  - `PayloadJson` in a format the user picks — auto, properties, fields
    (reflection), or what the configured serializer puts on the wire (#30).
  - `Tap/Tell` — send into the actor system, only what the host allows (#32).
  - New package `Kuestenlogik.Bowire.Protocol.Akka.Remote` — the standalone
    `bowire` CLI attaches to a running cluster over ClusterClient (#27).
  - Dead letters also in the global-default mailbox mode, the documented wire
    keys match the code, tests for every wiring mode (#33, #34, #36).
- **1.2.0** — Tell in trimmed and AOT hosts through registered JSON type info
  (#90), a form per message type (#105), hand entry (#91).
- **1.4.0** — the v1.3 and v1.4 milestones in one release:
  - See what runs: the actor tree and its view (#100, #124), lifecycle and
    supervision (#101), the log (#102), mailbox wait and processing time
    (#103), Ask (#104), MCP tools (#109).
  - New package `Kuestenlogik.Bowire.Protocol.Akka.Cluster`: membership and
    its view (#111, #127), sharding (#112, #128), distributed pubsub (#114,
    #129), distributed data (#115), singletons and split brain (#116).
  - The remote tap: every method (#117), one tap across nodes (#113), a
    message followed across them (#130), Akka.Management as a way in (#119,
    #131).
- **1.5.0** *(current)* — deeper, on Bowire 2.13:
  - The tap's answers and payloads in trimmed and AOT hosts (#120).
  - Serialization diagnostics (#118); routers, dispatchers and the
    scheduler (#108); actors with a stash on the tap (#138).
  - New packages `Kuestenlogik.Bowire.Protocol.Akka.Persistence` (journal,
    snapshots and recovery, #106) and `Kuestenlogik.Bowire.Protocol.Akka.Streams`
    (islands, stages and meters, #107).
  - Security checks for Bowire's OWASP scan (#110), the tap confirming its
    subscription for flow expectations (#139), replaying a recorded tap
    (#140), trace context in tapped messages (#141).
  - The cluster's members as a topology (#142), with each node's events and
    downing from the graph (#149).

## Planned

- **1.6** — hosts on Akka.Hosting: the tap, Tell and the `ActorRegistry` from
  the builder (#162); cluster metrics per node in the topology (#163); the
  leases a system uses (#164); the whole journal by offset, paged and
  followed live (#165). The workbench views call the plugin through
  Bowire's `bowire.invoke.v1` widget API and need Bowire 2.14.

---

Planned work is tracked as issues on the Kuestenlogik
**[Bowire project board](https://github.com/orgs/Kuestenlogik/projects)**,
not in this repository's issue tracker.
