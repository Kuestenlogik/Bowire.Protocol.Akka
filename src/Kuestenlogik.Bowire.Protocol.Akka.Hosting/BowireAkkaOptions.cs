// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Hosting;

/// <summary>
/// What <see cref="BowireAkkaHostingExtensions.WithBowire(global::Akka.Hosting.AkkaConfigurationBuilder, IConfiguration?, Action{BowireAkkaOptions}?)"/>
/// sets up in the actor system (#162): the same as the plugin's HOCON
/// section, written in code or read from the <c>Bowire:Akka</c>
/// configuration section.
/// </summary>
public sealed class BowireAkkaOptions
{
    /// <summary>The configuration section the options are read from: <c>Bowire:Akka</c>.</summary>
    public const string SectionName = "Bowire:Akka";

    /// <summary>
    /// Tap every actor (the tap mailbox as the default mailbox), not only the
    /// actors that ask for <c>akka.actor.bowire-tap</c>. Actors with a stash
    /// are mapped to the tap too. Default false; configuration key
    /// <c>Bowire:Akka:TapAllActors</c>.
    /// </summary>
    public bool TapAllActors { get; set; }

    /// <summary>What the workbench may send; nothing unless paths and types are given.</summary>
    public BowireAkkaTellOptions Tell { get; } = new();

    /// <summary>
    /// The options from a configuration section (<c>Bowire:Akka</c>):
    /// <c>TapAllActors</c>, <c>Tell:Paths</c> and <c>Tell:MessageTypes</c>.
    /// Read key by key, without reflection, so a trimmed host reads them too.
    /// </summary>
    public static BowireAkkaOptions From(IConfiguration? section)
    {
        var options = new BowireAkkaOptions();
        if (section is null) return options;
        if (bool.TryParse(section["TapAllActors"], out var tapAll)) options.TapAllActors = tapAll;
        foreach (var path in Values(section.GetSection("Tell:Paths"))) options.Tell.Paths.Add(path);
        foreach (var type in Values(section.GetSection("Tell:MessageTypes"))) options.Tell.MessageTypes.Add(type);
        return options;
    }

    private static IEnumerable<string> Values(IConfigurationSection list) =>
        list.GetChildren()
            .Select(c => c.Value)
            .Where(v => !string.IsNullOrWhiteSpace(v))
            .Select(v => v!.Trim());
}

/// <summary>
/// The Tell policy (#32): the actors the workbench may send to and the
/// message types it may send, as <c>bowire.akka.tell</c> lists them.
/// </summary>
public sealed class BowireAkkaTellOptions
{
    /// <summary>Path patterns, e.g. <c>/user/dock-*</c>; configuration key <c>Bowire:Akka:Tell:Paths</c>.</summary>
    public IList<string> Paths { get; } = [];

    /// <summary>
    /// Message types by name (<c>Harbor.ScheduleArrival, Harbor</c>), read by
    /// reflection unless <see cref="Types"/> registers them; configuration key
    /// <c>Bowire:Akka:Tell:MessageTypes</c>.
    /// </summary>
    public IList<string> MessageTypes { get; } = [];

    /// <summary>
    /// Message types with their source-generated JSON type info: allowed, and
    /// read without reflection, so a trimmed or AOT host can send them. Code
    /// only; a type named in <see cref="MessageTypes"/> as well is read through
    /// its type info.
    /// </summary>
    public IList<JsonTypeInfo> Types { get; } = [];
}
