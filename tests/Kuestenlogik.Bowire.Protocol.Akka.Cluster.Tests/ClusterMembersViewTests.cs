// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster.Tests;

/// <summary>The members view (#127) as a Bowire host serves it, and the detector that mounts it.</summary>
public sealed class ClusterMembersViewTests : IAsyncLifetime
{
    private WebApplication _app = null!;
    private HttpClient _http = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        // The extension scan reads loaded assemblies.
        _ = typeof(ClusterMembersExtension).Assembly;
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
        builder.Services.AddBowireAkkaCluster();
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
        var view = Assert.Single(list.EnumerateArray(), e => e.GetProperty("id").GetString() == "kuestenlogik.akka-cluster-members");
        Assert.Contains(view.GetProperty("kinds").EnumerateArray(), k => k.GetString() == ClusterMembersExtension.Kind);
    }

    [Theory]
    [InlineData("cluster-members.js", "kuestenlogik.akka-cluster-members")]
    [InlineData("cluster-members.css", ".akka-members")]
    public async Task The_Host_Serves_The_Bundle_And_Its_Styles(string asset, string expected)
    {
        using var response = await _http.GetAsync(new Uri($"/bowire/api/ui/extensions/kuestenlogik.akka-cluster-members/{asset}", UriKind.Relative), Ct);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Contains(expected, await response.Content.ReadAsStringAsync(Ct), StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_Plugin_Says_A_Members_Answers_Members_Are_The_View()
    {
        // The cluster services' schema hints reach the host through the
        // plugin, before the method was ever called (Bowire 2.12).
        using var json = JsonDocument.Parse(await _http.GetStringAsync(
            new Uri("/bowire/api/semantics/effective?service=Cluster&method=Members", UriKind.Relative), Ct));
        var hint = Assert.Single(json.RootElement.GetProperty("annotations").EnumerateArray(),
            a => a.GetProperty("semantic").GetString() == ClusterMembersExtension.Kind);
        Assert.Equal("$.members", hint.GetProperty("jsonPath").GetString());

        var services = new BowireAkkaClusterServices();
        Assert.Empty(services.SchemaHints("Cluster", "Events"));
        Assert.Empty(services.SchemaHints("Tree", "Members"));
    }
}
