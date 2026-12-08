// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Security.Cryptography;
using Akka.Actor;
using Akka.Hosting;
using Kuestenlogik.Bowire;
using Kuestenlogik.Bowire.Protocol.Akka.Hosting;
using Kuestenlogik.Bowire.Protocol.Akka.Sample.Actors;

// The harbour of the plain sample, on Akka.Hosting (#162): no HOCON, no
// ActorSystem built by hand.
//
//   - appsettings.json, section Bowire:Akka, taps every actor and lets the
//     workbench send to the harbour master;
//   - WithBowire() adds the message type in code, with its source-generated
//     JSON type info, so the Tell form is built without reflection;
//   - the actors registered in the ActorRegistry show their key in the actor
//     tree and are offered as Tell targets.
//
// Browse:
//   1. Open http://localhost:5081/bowire, pick the "Akka.NET" tab
//   2. Tree → Children: harbor-master, dock-1 and crane-A1 with their registry names
//   3. Tell → ScheduleArrival: the path field offers the harbour master

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddAkka("Harbor", (akka, sp) => akka
    .WithBowire(sp.GetRequiredService<IConfiguration>(), o => o.Tell.Types.Add(HarborJson.Default.ScheduleArrival))
    .AddHocon("akka.actor.telemetry.enabled = on", HoconAddMode.Append)
    .WithActors((system, registry) =>
    {
        var crane = system.ActorOf(CraneActor.Build(), "crane-A1");
        var master = system.ActorOf(HarborMasterActor.Build(), "harbor-master");
        var dock = system.ActorOf(DockActor.Build(crane, master), "dock-1");
        master.Tell(new BindDock(dock));
        registry.Register<CraneActor>(crane);
        registry.Register<HarborMasterActor>(master);
        registry.Register<DockActor>(dock);
    }));
builder.Services.AddBowire();

var app = builder.Build();
app.MapBowire();

// A port call every two seconds, so the stream never goes quiet. The
// registry hands out the harbour master once Akka.Hosting has started it.
_ = Task.Run(async () =>
{
    var registry = app.Services.GetRequiredService<IReadOnlyActorRegistry>();
    var master = await registry.GetAsync<HarborMasterActor>(app.Lifetime.ApplicationStopping);
    var ships = new[] { (Id: 101, Name: "Nordstern"), (Id: 102, Name: "Isabella"), (Id: 103, Name: "Aurora") };
    while (!app.Lifetime.ApplicationStopping.IsCancellationRequested)
    {
        var ship = ships[RandomNumberGenerator.GetInt32(ships.Length)];
        master.Tell(new ScheduleArrival(ship.Id, ship.Name));
        await Task.Delay(2000, app.Lifetime.ApplicationStopping);
    }
});

app.Run();
