// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Kuestenlogik.Bowire.Semantics;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// The tap's fields as schema hints (Kuestenlogik/Bowire#1048): Bowire's
/// sequence view draws who sent what to whom from them, and pairs an ask
/// with its reply.
/// </summary>
public sealed class TapSchemaHintsTests
{
    [Fact]
    public void A_Monitor_Stream_Names_Its_Parties_Its_Time_And_The_Ask_Pairing()
    {
        var hints = new BowireAkkaProtocol()
            .GetSchemaHints(BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName)
            .ToDictionary(a => a.Key.JsonPath, a => a.Semantic.Kind, StringComparer.Ordinal);

        Assert.Equal(new Dictionary<string, string>
        {
            ["$.Sender"] = "message.sender",
            ["$.Recipient"] = "message.recipient",
            ["$.CorrelationId"] = "message.correlation",
            ["$.Role"] = "message.role",
            ["$.Timestamp"] = "timeseries.timestamp",
        }, hints);
    }

    [Theory]
    [InlineData("Tap", "Mailboxes")]
    [InlineData("Tree", "Children")]
    [InlineData("Lifecycle", "Events")]
    public void Other_Methods_Get_No_Hints(string service, string method)
    {
        Assert.Empty(new BowireAkkaProtocol().GetSchemaHints(service, method));
    }

    [Fact]
    public void Every_Hinted_Path_Is_A_Field_Of_A_Tapped_Ask()
    {
        // The hints name the fields as the tap writes them: an ask carries all five.
        var ask = new TappedMessage("akka://H/user/dock", "akka://H/temp/a", "System.String", "ping", DateTime.UtcNow)
        {
            CorrelationId = "akka://H/temp/a",
            Role = AskRoles.Ask,
        };
        using var doc = JsonDocument.Parse(JsonSerializer.Serialize(ask));

        foreach (var hint in new BowireAkkaProtocol().GetSchemaHints(BowireAkkaProtocol.TapServiceName, BowireAkkaProtocol.MonitorMethodName))
        {
            Assert.True(doc.RootElement.TryGetProperty(hint.Key.JsonPath[2..], out _), hint.Key.JsonPath);
            Assert.Equal(AnnotationSource.Plugin, hint.Source);
        }
    }
}
