// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Text.Json;
using Kuestenlogik.Bowire.Semantics.Detectors;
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
    public void The_Detector_Marks_A_Members_Answer_And_Nothing_Else()
    {
        var detector = new ClusterMembersDetector();
        using var state = JsonDocument.Parse("""{ "self": "akka.tcp://Quay@10.0.0.5:4053", "members": [] }""");
        var hit = Assert.Single(detector.Detect(new DetectionContext("Cluster", "Members", "*", state.RootElement)));
        Assert.Equal("$.members", hit.Key.JsonPath);
        Assert.Equal(ClusterMembersExtension.Kind, hit.Semantic.Kind);

        Assert.Empty(detector.Detect(new DetectionContext("Cluster", "SeedNodes", "*", state.RootElement)));
        Assert.Empty(detector.Detect(new DetectionContext("Tree", "Members", "*", state.RootElement)));
        // The answer of a host without a cluster: no members to show.
        using var unavailable = JsonDocument.Parse("""{ "reason": "not a cluster" }""");
        Assert.Empty(detector.Detect(new DetectionContext("Cluster", "Members", "*", unavailable.RootElement)));
    }
}
