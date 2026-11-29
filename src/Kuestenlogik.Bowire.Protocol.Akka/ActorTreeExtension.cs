// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using Kuestenlogik.Bowire.Semantics.Extensions;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The actor tree as a workbench view (#100): mounts on a <c>Tree/Children</c>
/// answer, whose nodes the plugin marks as <see cref="Kind"/>.
/// </summary>
[BowireExtension]
public sealed class ActorTreeExtension : IBowireUiExtension
{
    /// <summary>The semantic kind the plugin gives a <c>Tree/Children</c> answer's nodes.</summary>
    public const string Kind = "akka.actor-tree";

    /// <inheritdoc />
    public string Id => "kuestenlogik.akka-tree";

    /// <inheritdoc />
    public string BowireApiRange => "1.x";

    /// <inheritdoc />
    public IReadOnlyList<string> Kinds { get; } = [Kind];

    /// <inheritdoc />
    public ExtensionCapabilities Capabilities => ExtensionCapabilities.Viewer;

    /// <inheritdoc />
    public string BundleResourceName => "wwwroot/actor-tree.js";

    /// <inheritdoc />
    public string? StylesResourceName => "wwwroot/actor-tree.css";
}
