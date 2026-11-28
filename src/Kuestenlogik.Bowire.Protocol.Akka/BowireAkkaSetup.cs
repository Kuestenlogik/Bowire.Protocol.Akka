// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Serialization.Metadata;
using Akka.Actor.Setup;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// What a host hands the Bowire extension when it creates its actor system
/// (#90): the source-generated JSON type info of the message types that the
/// <c>bowire.akka.tell</c> HOCON section names.
/// </summary>
/// <remarks>
/// <para>
/// HOCON names a type by string, which a trimmed host cannot resolve and an
/// AOT host cannot read by reflection. A name that matches a type given here
/// is read through its <see cref="JsonTypeInfo"/>; any other name falls back
/// to <see cref="Type.GetType(string, bool)"/> and reflection, where the host
/// allows that. Registering a type allows nothing by itself: only the names in
/// <c>bowire.akka.tell.message-types</c> are sent.
/// </para>
/// <code>
/// var setup = BootstrapSetup.Create().WithConfig(config)
///     .And(new BowireAkkaSetup(HarborJson.Default.ScheduleArrival));
/// var system = ActorSystem.Create("harbor", setup);
/// </code>
/// </remarks>
public sealed class BowireAkkaSetup : Setup
{
    /// <summary>Register <paramref name="tellTypes"/> for the names the HOCON section lists.</summary>
    public BowireAkkaSetup(params IEnumerable<JsonTypeInfo> tellTypes)
    {
        ArgumentNullException.ThrowIfNull(tellTypes);
        TellTypes = [.. tellTypes];
    }

    /// <summary>The registered message types, each with its source-generated JSON type info.</summary>
    public IReadOnlyList<JsonTypeInfo> TellTypes { get; }

    /// <summary>
    /// The registered type a HOCON name means: its full name, or its full name
    /// and assembly (<c>Harbor.ScheduleArrival, Harbor</c>, with or without
    /// version, culture and key).
    /// </summary>
    internal JsonTypeInfo? Find(string name)
    {
        var trimmed = name.Trim();
        foreach (var info in TellTypes)
        {
            var fullName = info.Type.FullName;
            if (fullName is null) continue;
            if (string.Equals(trimmed, fullName, StringComparison.Ordinal)) return info;
            if (!trimmed.StartsWith(fullName + ",", StringComparison.Ordinal)) continue;
            var assembly = trimmed[(fullName.Length + 1)..].Split(',')[0].Trim();
            if (string.Equals(assembly, info.Type.Assembly.GetName().Name, StringComparison.Ordinal)) return info;
        }
        return null;
    }
}
