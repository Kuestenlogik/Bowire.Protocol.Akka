// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Text.Json;
using Kuestenlogik.Bowire.Semantics.Detectors;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>The actor tree view (#100) as a Bowire host serves it, and the detector that mounts it.</summary>
/// <remarks>
/// Not side by side with <see cref="McpToolsTests"/>, the other class that maps
/// a host: Bowire 2.11's MCP adapter reads the plugins of whichever host in the
/// process mapped last (https://github.com/Kuestenlogik/Bowire/issues/1089,
/// fixed in 2.12). Drop the collection with the bump to 2.12.
/// </remarks>
[Collection("Bowire host")]
public sealed class ActorTreeViewTests : IAsyncLifetime
{
    private WebApplication _app = null!;
    private HttpClient _http = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        // The extension scan reads loaded assemblies.
        _ = typeof(ActorTreeExtension).Assembly;
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
        builder.Services.AddBowire();
        _app = builder.Build();
        _app.MapBowire("bowire");
        await _app.StartAsync(Ct);
        _http = new HttpClient { BaseAddress = new Uri(_app.Urls.First()) };
    }

    public async ValueTask DisposeAsync()
    {
        _http.Dispose();
        await _app.DisposeAsync();
    }

    [Fact]
    public async Task The_Host_Lists_The_View_For_Its_Kind()
    {
        using var json = JsonDocument.Parse(await _http.GetStringAsync(new Uri("/bowire/api/ui/extensions", UriKind.Relative), Ct));
        var list = json.RootElement.ValueKind == JsonValueKind.Array ? json.RootElement : json.RootElement.GetProperty("extensions");
        var tree = Assert.Single(list.EnumerateArray(), e => e.GetProperty("id").GetString() == "kuestenlogik.akka-tree");
        Assert.Contains(tree.GetProperty("kinds").EnumerateArray(), k => k.GetString() == ActorTreeExtension.Kind);
    }

    [Theory]
    [InlineData("actor-tree.js", "kuestenlogik.akka-tree")]
    [InlineData("actor-tree.css", ".akka-tree")]
    public async Task The_Host_Serves_The_Bundle_And_Its_Styles(string asset, string expected)
    {
        using var response = await _http.GetAsync(new Uri($"/bowire/api/ui/extensions/kuestenlogik.akka-tree/{asset}", UriKind.Relative), Ct);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Contains(expected, await response.Content.ReadAsStringAsync(Ct), StringComparison.Ordinal);
    }

    [Fact]
    public void The_Detector_Marks_A_Children_Answer_And_Nothing_Else()
    {
        var detector = new ActorTreeDetector();
        using var page = JsonDocument.Parse("""{ "parent": { "path": "/user" }, "nodes": [] }""");
        var hit = Assert.Single(detector.Detect(new DetectionContext("Tree", "Children", "*", page.RootElement)));
        Assert.Equal("$.nodes", hit.Key.JsonPath);
        Assert.Equal(ActorTreeExtension.Kind, hit.Semantic.Kind);

        Assert.Empty(detector.Detect(new DetectionContext("Other", "Children", "*", page.RootElement)));
        using var other = JsonDocument.Parse("""{ "items": [] }""");
        Assert.Empty(detector.Detect(new DetectionContext("Tree", "Children", "*", other.RootElement)));
    }
}
