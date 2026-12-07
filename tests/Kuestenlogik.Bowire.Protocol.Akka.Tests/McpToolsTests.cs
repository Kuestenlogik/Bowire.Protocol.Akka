// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Net;
using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;
using Kuestenlogik.Bowire.Protocol.Mcp;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>
/// The plugin's methods as MCP tools (#109): an agent lists and calls them
/// through Bowire's MCP adapter, the same calls the workbench makes, under
/// the same Tell policy.
/// </summary>
public sealed class McpToolsTests() : AkkaTestKit("mcp-harbor", ConfigurationFactory.ParseString(TapHocon))
{
    private const string TapHocon = """
        akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
        """;

    private BowireAkkaExtension _extension = null!;
    private WebApplication _app = null!;
    private HttpClientTransport _transport = null!;
    private McpClient _client = null!;
    private readonly TaskCompletionSource<string> _docked = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        _extension = BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)Sys);
        var dock = Sys.ActorOf(Props.Create(() => new Dock(_docked)), "dock-1");
        var master = Sys.ActorOf(Props.Create(() => new Dock(new TaskCompletionSource<string>())), "harbor-master");
        // Each answers Identify once its cell, and with it the tap mailbox, is up.
        await dock.Ask<ActorIdentity>(new Identify(1), Ct);
        await master.Ask<ActorIdentity>(new Identify(2), Ct);
        _extension.EnableTell(TellPolicy.FromTypeInfos(["/user/dock-*"], [TellPolicy.ReflectionTypeInfo(typeof(string))]));

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
        builder.Services.AddSingleton(Sys);
        builder.Services.AddBowire();
        builder.Services.AddBowireMcpAdapter(o => o.UpstreamServerUrl = "akka://embedded");
        _app = builder.Build();
        _app.MapBowire();
        _app.MapBowireMcpAdapter("/mcp");
        await _app.StartAsync(Ct);

        _transport = new HttpClientTransport(new HttpClientTransportOptions { Endpoint = new Uri(_app.Urls.First() + "/mcp") });
        _client = await McpClient.CreateAsync(_transport, cancellationToken: Ct);
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            await _client.DisposeAsync();
            await _transport.DisposeAsync();
            // Stop before disposing: Kestrel's Dispose stops the server by blocking a thread (#147).
            await _app.StopAsync(CancellationToken.None);
            await _app.DisposeAsync();
        }
        finally
        {
            // The web host first, then the system it serves.
            await base.DisposeAsync();
        }
    }

    private async Task<string> Call(string tool, object arguments)
    {
        var args = JsonSerializer.Deserialize<Dictionary<string, object?>>(JsonSerializer.Serialize(arguments))!;
        var result = await _client.CallToolAsync(tool, args, cancellationToken: Ct);
        Assert.NotEqual(true, result.IsError);
        return ((TextContentBlock)Assert.Single(result.Content)).Text;
    }

    [Fact]
    public async Task The_Views_And_Under_The_Policy_Tell_And_Ask_Are_Tools()
    {
        var tools = (await _client.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();

        Assert.Contains("Tree_Children", tools);
        Assert.Contains("Lifecycle_Restarts", tools);
        Assert.Contains("Tap_Mailboxes", tools);
        Assert.Contains("Tap_Types", tools);
        Assert.Contains("Tell_String", tools);   // the typed form; Tap/Tell is a duplex channel
        Assert.Contains("Tap_Ask", tools);
    }

    [Fact]
    public async Task The_Streams_Are_Tools_Too()
    {
        var tools = (await _client.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();

        Assert.Contains("Tap_MonitorMessages", tools);
        Assert.Contains("Tap_Throughput", tools);
        Assert.Contains("Lifecycle_Events", tools);
        Assert.Contains("Log_Events", tools);
    }

    [Fact]
    public async Task A_Stream_Answers_With_A_Sample_Bounded_By_Max_Frames()
    {
        // Throughput sends a snapshot every interval whatever happens, so the
        // sample fills on its own: two frames, cut by the cap.
        using var sample = JsonDocument.Parse(await Call("Tap_Throughput", new { intervalMs = 100, _maxFrames = 2, _durationMs = 20000 }));

        Assert.Equal(2, sample.RootElement.GetProperty("frameCount").GetInt32());
        Assert.True(sample.RootElement.GetProperty("truncated").GetBoolean());
        Assert.False(sample.RootElement.GetProperty("streamEnded").GetBoolean());
        Assert.Equal(2, sample.RootElement.GetProperty("frames").GetArrayLength());
    }

    [Fact]
    public async Task Without_A_Policy_There_Is_No_Tell_Or_Ask_To_Call()
    {
        var policy = _extension.TellPolicy!;
        _extension.DisableTell();
        try
        {
            var tools = (await _client.ListToolsAsync(cancellationToken: Ct)).Select(t => t.Name).ToList();
            Assert.Contains("Tree_Children", tools);
            Assert.DoesNotContain("Tell_String", tools);
            Assert.DoesNotContain("Tap_Ask", tools);
        }
        finally
        {
            _extension.EnableTell(policy);
        }
    }

    [Fact]
    public async Task The_Tree_Answers_With_The_Hosts_Actors()
    {
        using var page = JsonDocument.Parse(await Call("Tree_Children", new { path = "/user" }));

        var names = page.RootElement.GetProperty("nodes").EnumerateArray().Select(n => n.GetProperty("name").GetString());
        Assert.Contains("dock-1", names);
        Assert.Contains("harbor-master", names);
    }

    [Fact]
    public async Task The_Mailboxes_Answer_By_The_Path_From_The_Root()
    {
        using var mailboxes = JsonDocument.Parse(await Call("Tap_Mailboxes", new { path = "/user/dock" }));

        var entry = Assert.Single(mailboxes.RootElement.EnumerateArray());
        Assert.EndsWith("/user/dock-1", entry.GetProperty("Path").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_Tell_The_Policy_Allows_Reaches_The_Actor()
    {
        await Call("Tell_String", new { path = "/user/dock-1", message = "berth 4" });

        Assert.Equal("berth 4", await _docked.Task.WaitAsync(Ct));
    }

    [Fact]
    public async Task A_Tell_The_Policy_Does_Not_Allow_Is_Refused()
    {
        var answer = await Call("Tell_String", new { path = "/user/harbor-master", message = "berth 4" });

        Assert.Contains("is not an actor this system allows messages to", answer, StringComparison.Ordinal);
    }

#pragma warning disable CA1812 // Akka instantiates it through Props.Create
    private sealed class Dock(TaskCompletionSource<string> received) : UntypedActor
    {
        protected override void OnReceive(object message)
        {
            if (message is string s) received.TrySetResult(s);
        }
    }
#pragma warning restore CA1812
}
