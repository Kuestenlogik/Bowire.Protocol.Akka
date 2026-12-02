// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// The tap's answers — the message stream, the mailboxes and the throughput —
/// written without reflection (#120), so they arrive in a trimmed or AOT host
/// too. Default options: the names are the records' own, as they were written
/// by reflection before.
/// </summary>
[JsonSerializable(typeof(TappedMessage))]
[JsonSerializable(typeof(IReadOnlyList<MailboxSnapshot>))]
[JsonSerializable(typeof(ThroughputSnapshot))]
internal sealed partial class TapJson : JsonSerializerContext;
