// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Security.Cryptography;
using Akka.Actor;
using Akka.Configuration;
using Kuestenlogik.Bowire;
using Kuestenlogik.Bowire.Protocol.Akka;
using Kuestenlogik.Bowire.Protocol.Akka.Sample.Actors;
using Kuestenlogik.Bowire.Protocol.Mcp;

// Three-actor harbour workflow that streams every message into the
// Bowire workbench's Akka.NET tab:
//
//   HarborMasterActor ──ScheduleArrival──▶ DockActor ──StartUnload──▶ CraneActor
//           ▲                                                                 │
//           └─────────── PortCallClosed ◀── UnloadComplete ◀──────────────────┘
//
// A background ticker schedules a fresh port call every two seconds so
// the live stream never goes quiet.
//
// Browse:
//   1. Open http://localhost:5080/bowire
//   2. Pick the "Akka.NET" protocol tab
//   3. Stream the Tap → MonitorMessages method
//   4. Or schedule an arrival yourself: Tell → ScheduleArrival
//   5. Watch the crane jam and restart: Lifecycle → Events, or Lifecycle → Restarts
//   6. See what runs: Tree → Children, and the Actor tree view below the answer
//   7. Or let an agent ask: point an MCP client at /bowire/mcp/adapter

// Wire BowireTapMailbox as the global default — every actor created
// after this lands in the Bowire stream automatically, including
// system-internal actors. Dead letters reach the same stream: the
// plugin creates its dead-letter bridge when the first Bowire client
// subscribes, after the actor system is up, rather than during its
// bootstrap (where the global mode made it fail before #33).
// Akka's actor telemetry feeds Lifecycle → Events and Restarts: the crane
// jams every fifth lift and is restarted by its supervisor.
const string TapHocon = """
    akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
    akka.actor.telemetry.enabled = on
    """;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton<ActorSystem>(_ =>
    ActorSystem.Create("Harbor", ConfigurationFactory.ParseString(TapHocon)));
builder.Services.AddBowire();
// The same methods as MCP tools for an agent (#109): the tree, mailboxes,
// restarts and, where the policy allows, Tell and Ask, each with its typed
// request; streams as a bounded sample from Bowire 2.12 on.
builder.Services.AddBowireMcpAdapter(o => o.UpstreamServerUrl = "akka://embedded");

var app = builder.Build();
app.MapBowire();
app.MapBowireMcpAdapter();   // http://localhost:5080/bowire/mcp/adapter

var system = app.Services.GetRequiredService<ActorSystem>();

// Master gets bound to the dock after construction (forward-decl), so
// PortCallClosed can flow back. Order: crane → master → dock → bind.
var crane = system.ActorOf(CraneActor.Build(), "crane-A1");
var master = system.ActorOf(HarborMasterActor.Build(), "harbor-master");
var dock = system.ActorOf(DockActor.Build(crane, master), "dock-1");
master.Tell(new BindDock(dock));

// The workbench may schedule an arrival at the harbour master itself: the
// Tell service offers a ScheduleArrival form, built from HarborJson.
BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
    .EnableTell(TellPolicy.For(["/user/harbor-master"], HarborJson.Default.ScheduleArrival));

// Background scheduler — random ship every 2 s.
_ = Task.Run(async () =>
{
    var ships = new[]
    {
        (Id: 101, Name: "Nordstern"),
        (Id: 102, Name: "Isabella"),
        (Id: 103, Name: "Aurora"),
    };
    while (!app.Lifetime.ApplicationStopping.IsCancellationRequested)
    {
        var ship = ships[RandomNumberGenerator.GetInt32(ships.Length)];
        master.Tell(new ScheduleArrival(ship.Id, ship.Name));
        await Task.Delay(2000, app.Lifetime.ApplicationStopping);
    }
});

app.Lifetime.ApplicationStopping.Register(() => system.Terminate().Wait(TimeSpan.FromSeconds(5)));

app.Run();
