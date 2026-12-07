// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>The actor tree view (#100) as a Bowire host serves it, and the detector that mounts it.</summary>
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
        // Stop before disposing: Kestrel's Dispose stops the server by blocking a thread (#147).
        await _app.StopAsync(CancellationToken.None);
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
    public async Task The_Plugin_Says_A_Children_Answers_Nodes_Are_The_Tree()
    {
        // The plugin's schema hints, as the host resolves them for the method
        // before it was ever called (Bowire 2.12).
        using var json = JsonDocument.Parse(await _http.GetStringAsync(
            new Uri("/bowire/api/semantics/effective?service=Tree&method=Children", UriKind.Relative), Ct));
        var hint = Assert.Single(json.RootElement.GetProperty("annotations").EnumerateArray(),
            a => a.GetProperty("semantic").GetString() == ActorTreeExtension.Kind);
        Assert.Equal("$.nodes", hint.GetProperty("jsonPath").GetString());
        Assert.Equal("plugin", hint.GetProperty("source").GetString());

        Assert.DoesNotContain(new BowireAkkaProtocol().GetSchemaHints("Tree", "Other"), a => a.Semantic.Kind == ActorTreeExtension.Kind);
    }
}
