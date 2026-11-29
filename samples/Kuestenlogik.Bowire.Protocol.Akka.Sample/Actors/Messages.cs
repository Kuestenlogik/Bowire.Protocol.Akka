// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Text.Json.Serialization;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka.Sample.Actors;

internal sealed record ScheduleArrival(int ShipId, string ShipName);
internal sealed record DockShip(int ShipId, string ShipName);
internal sealed record StartUnload(int ShipId);
internal sealed record UnloadComplete(int ShipId);
internal sealed record PortCallClosed(int ShipId, TimeSpan TotalDuration);
internal sealed record BindDock(IActorRef Dock);

/// <summary>
/// The messages the workbench may send (Program.cs enables Tell for them),
/// with source-generated JSON type info: Tell reads them without reflection,
/// and the workbench builds their form from it.
/// </summary>
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(ScheduleArrival))]
internal sealed partial class HarborJson : JsonSerializerContext;
