// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Akka.Actor;
using Akka.Configuration;
using Akka.Hosting;
using Microsoft.Extensions.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Hosting;

/// <summary>
/// Bowire for a host that builds its actor system with Akka.Hosting (#162):
/// <c>services.AddAkka("name", (builder, sp) => builder.WithBowire(...))</c>.
/// </summary>
public static class BowireAkkaHostingExtensions
{
    /// <summary>
    /// Set up the Bowire tap in the actor system, from code and configuration:
    /// the tap mailbox (for every actor with <see cref="BowireAkkaOptions.TapAllActors"/>),
    /// the Tell policy, and the message types' JSON type info for a trimmed
    /// host. What it writes is the plugin's own HOCON, so the result is the
    /// one the HOCON section gives. The actors of the <see cref="ActorRegistry"/>
    /// appear in the actor tree under their keys and are offered as Tell
    /// targets where the policy allows them.
    /// </summary>
    /// <param name="builder">The Akka.Hosting builder.</param>
    /// <param name="configuration">
    /// The whole configuration, read at its <c>Bowire:Akka</c> section, or a
    /// section of it, read as it is. Its values are the defaults that
    /// <paramref name="configure"/> may change. Null reads nothing.
    /// </param>
    /// <param name="configure">Changes in code, applied after the configuration.</param>
    public static AkkaConfigurationBuilder WithBowire(
        this AkkaConfigurationBuilder builder,
        IConfiguration? configuration = null,
        Action<BowireAkkaOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var options = BowireAkkaOptions.From(SectionOf(configuration));
        configure?.Invoke(options);

        builder.AddHocon(ConfigurationFactory.ParseString(BowireAkkaHocon.For(options)), HoconAddMode.Prepend);
        if (options.Tell.Types.Count > 0) builder.AddSetup(new BowireAkkaSetup(options.Tell.Types));

        // The registry is filled while the host starts; naming reads it on
        // every request, so an actor registered later is named then too.
        builder.AddStartup((system, registry) =>
            BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system)
                .NameActors(() => RegistryNames(registry)));
        return builder;
    }

    /// <summary>A section is read as it is; the whole configuration is read at its <c>Bowire:Akka</c> section.</summary>
    internal static IConfiguration? SectionOf(IConfiguration? configuration) => configuration switch
    {
        null => null,
        IConfigurationSection section => section,
        _ => configuration.GetSection(BowireAkkaOptions.SectionName),
    };

    /// <summary>
    /// Each registered actor under its key's name: the type's name, or its
    /// full name where two keys share one.
    /// </summary>
    internal static IEnumerable<KeyValuePair<string, IActorRef>> RegistryNames(IEnumerable<KeyValuePair<Type, IActorRef>> registry)
    {
        var entries = registry.ToList();
        var shared = entries
            .GroupBy(e => KeyName(e.Key), StringComparer.Ordinal)
            .Where(g => g.Count() > 1)
            .Select(g => g.Key)
            .ToHashSet(StringComparer.Ordinal);
        return entries.Select(e => new KeyValuePair<string, IActorRef>(
            shared.Contains(KeyName(e.Key)) ? e.Key.FullName ?? KeyName(e.Key) : KeyName(e.Key),
            e.Value));
    }

    /// <summary>A key type's name without the generic arity (<c>Handler`1</c> is <c>Handler</c>).</summary>
    internal static string KeyName(Type key)
    {
        var name = key.Name;
        var tick = name.IndexOf('`', StringComparison.Ordinal);
        return tick < 0 ? name : name[..tick];
    }
}
