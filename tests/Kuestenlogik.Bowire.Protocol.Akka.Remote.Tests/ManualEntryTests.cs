// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Text.Json;
using Kuestenlogik.Bowire.ManualEntry;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// The hand-entry forms of both Akka plugins (#91), as a Bowire host serves
/// them. A form the host finds wrong is not served at all, so being listed is
/// the check that it passes.
/// </summary>
public sealed class ManualEntryTests : IAsyncLifetime
{
    private WebApplication _app = null!;
    private HttpClient _http = null!;

    public async ValueTask InitializeAsync()
    {
        // The contribution and the protocol scans read loaded assemblies.
        _ = typeof(BowireManualEntryEndpointContribution).Assembly;
        _ = typeof(BowireAkkaProtocol).Assembly;
        _ = typeof(BowireAkkaRemoteProtocol).Assembly;
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
        builder.Services.AddBowire();
        _app = builder.Build();
        _app.MapBowire("bowire");
        await _app.StartAsync(TestContext.Current.CancellationToken);
        _http = new HttpClient { BaseAddress = new Uri(_app.Urls.First()) };
    }

    public async ValueTask DisposeAsync()
    {
        _http.Dispose();
        // Stop before disposing: Kestrel's Dispose stops the server by blocking a thread (#147).
        await _app.StopAsync(CancellationToken.None);
        await _app.DisposeAsync();
    }

    private async Task<Dictionary<string, JsonElement>> Forms()
    {
        using var response = await _http.GetAsync(
            new Uri("/bowire/api/v1/manual-entry-forms?pageSize=200", UriKind.Relative), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        return json.RootElement.GetProperty("forms").EnumerateArray()
            .ToDictionary(f => f.GetProperty("protocol").GetString()!, f => f.Clone());
    }

    private static Dictionary<string, string> Kinds(JsonElement form) =>
        form.GetProperty("callKinds").EnumerateArray()
            .ToDictionary(k => $"{k.GetProperty("service").GetString()}/{k.GetProperty("method").GetString()}", k => k.GetProperty("methodType").GetString()!);

    [Fact]
    public async Task The_Embedded_Plugin_Offers_Each_Method_With_Its_Real_Method_Type()
    {
        var forms = await Forms();
        Assert.True(forms.ContainsKey("akka"), "the embedded form was not served: the host found it wrong");
        Assert.Equal(new Dictionary<string, string>
        {
            ["Tap/MonitorMessages"] = "ServerStreaming",
            ["Tap/Throughput"] = "ServerStreaming",
            ["Tap/Mailboxes"] = "Unary",
            ["Tap/Types"] = "Unary",
            ["Tree/Children"] = "Unary",
            ["Lifecycle/Events"] = "ServerStreaming",
            ["Lifecycle/Restarts"] = "Unary",
            ["Log/Events"] = "ServerStreaming",
            ["Tap/Ask"] = "Unary",
            ["Tap/Tell"] = "Duplex",
        }, Kinds(forms["akka"]));
    }

    [Fact]
    public async Task The_Remote_Plugin_Offers_The_Stream_Only()
    {
        // Its invoke answers stream-only, so the freeform form must not offer Unary.
        var forms = await Forms();
        Assert.True(forms.ContainsKey("akka-remote"), "the remote form was not served: the host found it wrong");
        Assert.Equal(new Dictionary<string, string> { ["Tap/MonitorMessages"] = "ServerStreaming" }, Kinds(forms["akka-remote"]));
    }

    [Fact]
    public async Task Every_Body_Example_Is_Json()
    {
        foreach (var form in (await Forms()).Where(f => f.Key.StartsWith("akka", StringComparison.Ordinal)).Select(f => f.Value))
        {
            foreach (var kind in form.GetProperty("callKinds").EnumerateArray())
            {
                using var _ = JsonDocument.Parse(kind.GetProperty("bodyExample").GetString()!);
            }
        }
    }
}
