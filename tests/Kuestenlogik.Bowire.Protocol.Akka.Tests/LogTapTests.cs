// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Configuration;
using Akka.Event;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>The actor system's own log events (#102): levels, sources, paths, exceptions.</summary>
public sealed class LogTapTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static (ActorSystem System, LogTap Log) Start(string name, string level = "DEBUG")
    {
        var system = ActorSystem.Create(name, ConfigurationFactory.ParseString($"akka.loglevel = {level}"));
        return (system, BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system).Log);
    }

    /// <summary>The next entry with the test's marker in it; the system logs things of its own in between.</summary>
    private static async Task<LogEntry> Next(ChannelReader<LogEntry> reader)
    {
        while (true)
        {
            var entry = await reader.ReadAsync(Ct);
            if (entry.Message.Contains(Harbor.Marker, StringComparison.Ordinal)) return entry;
        }
    }

    // Logged and acknowledged: once Ask returns, the event is on the stream.
    private static Task<string> Say(IActorRef actor, LogLevel level, string text, Exception? cause = null) =>
        actor.Ask<string>(new Harbor.Say(level, text, cause), Ct);

    [Fact]
    public async Task Events_Below_The_Minimum_Level_Are_Left_Out()
    {
        var (system, log) = Start("log-levels");
        await using var _ = system.TerminatesOnDispose();
        var harbor = system.ActorOf(Props.Create(() => new Harbor()), "harbor");
        var reader = log.Subscribe(new LogFilter(LogLevel.WarningLevel), out var token);
        try
        {
            await Say(harbor, LogLevel.DebugLevel, "debug");
            await Say(harbor, LogLevel.InfoLevel, "info");
            await Say(harbor, LogLevel.WarningLevel, "warning");
            await Say(harbor, LogLevel.ErrorLevel, "error");
            var warning = await Next(reader);
            Assert.Equal("Warning", warning.Level);
            Assert.EndsWith("warning", warning.Message, StringComparison.Ordinal);
            Assert.Equal(harbor.Path.ToString(), warning.Source);
            Assert.Equal(harbor.Path.ToString(), warning.Path);
            Assert.Equal(typeof(Harbor).FullName, warning.LogClass);
            Assert.Equal("Error", (await Next(reader)).Level);
        }
        finally
        {
            log.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task A_Path_Filter_Lets_Through_Only_That_Actor()
    {
        var (system, log) = Start("log-paths");
        await using var _ = system.TerminatesOnDispose();
        var a = system.ActorOf(Props.Create(() => new Harbor()), "dock-a");
        var b = system.ActorOf(Props.Create(() => new Harbor()), "dock-b");
        var reader = log.Subscribe(new LogFilter(paths: ["/user/dock-b"]), out var token);
        try
        {
            await Say(a, LogLevel.InfoLevel, "from a");
            await Say(b, LogLevel.InfoLevel, "from b");
            Assert.Equal(b.Path.ToString(), (await Next(reader)).Path);
        }
        finally
        {
            log.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task A_Source_Filter_Matches_The_Logging_Type_Too()
    {
        var (system, log) = Start("log-sources");
        await using var _ = system.TerminatesOnDispose();
        var harbor = system.ActorOf(Props.Create(() => new Harbor()), "harbor");
        var reader = log.Subscribe(new LogFilter(sources: ["Harbor"]), out var token);
        try
        {
            system.Log.Info("{0} outside any actor", Harbor.Marker);
            await Say(harbor, LogLevel.InfoLevel, "inside");
            var entry = await Next(reader);
            Assert.Equal(harbor.Path.ToString(), entry.Path);
        }
        finally
        {
            log.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task An_Event_Outside_Any_Actor_Has_No_Path()
    {
        var (system, log) = Start("log-outside");
        await using var _ = system.TerminatesOnDispose();
        var reader = log.Subscribe(null, out var token);
        try
        {
            system.Log.Info("{0} outside any actor", Harbor.Marker);
            var entry = await Next(reader);
            Assert.Null(entry.Path);
            Assert.False(string.IsNullOrEmpty(entry.Source));
        }
        finally
        {
            log.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task An_Exception_Comes_With_Its_Type_Message_And_Cause()
    {
        var (system, log) = Start("log-exception");
        await using var _ = system.TerminatesOnDispose();
        var harbor = system.ActorOf(Props.Create(() => new Harbor()), "harbor");
        var reader = log.Subscribe(null, out var token);
        try
        {
            var cause = new InvalidOperationException("berth occupied", new TimeoutException("pilot late"));
            await Say(harbor, LogLevel.ErrorLevel, "could not moor", cause);
            var entry = await Next(reader);
            Assert.Equal(typeof(InvalidOperationException).FullName, entry.Exception!.Type);
            Assert.Equal("berth occupied", entry.Exception.Message);
            Assert.Equal(typeof(TimeoutException).FullName, entry.Exception.Cause!.Type);
        }
        finally
        {
            log.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task The_Stream_Leaves_The_Systems_Log_Level_As_It_Was()
    {
        var (system, log) = Start("log-unchanged", level: "INFO");
        await using var _ = system.TerminatesOnDispose();
        var harbor = system.ActorOf(Props.Create(() => new Harbor()), "harbor");
        var reader = log.Subscribe(null, out var token);
        try
        {
            Assert.Equal(LogLevel.InfoLevel, log.SystemLevel);
            // Debug is not published at Info: the first entry through is the info.
            await Say(harbor, LogLevel.DebugLevel, "debug");
            await Say(harbor, LogLevel.InfoLevel, "info");
            Assert.Equal("Info", (await Next(reader)).Level);
            Assert.Equal(LogLevel.InfoLevel, log.SystemLevel);
        }
        finally
        {
            log.Unsubscribe(token);
        }
    }

    [Fact]
    public async Task The_Protocol_Streams_Camel_Case_Json_And_Reads_The_Level_By_Name()
    {
        var (system, _) = Start("log-json");
        await using var __ = system.TerminatesOnDispose();
        var harbor = system.ActorOf(Props.Create(() => new Harbor()), "harbor");
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));

        var services = await protocol.DiscoverAsync("akka://embedded", false, Ct);
        var method = Assert.Single(Assert.Single(services, s => s.Name == "Log").Methods);
        Assert.Equal("Events", method.Name);
        Assert.True(method.ServerStreaming);

        await using var frames = protocol.InvokeStreamAsync("akka://embedded", "Log", "Events",
            ["""{ "minLevel": "warning", "paths": ["/user/harbor"] }"""], false, ct: Ct).GetAsyncEnumerator(Ct);
        // The iterator subscribes before its first wait, so the events are subscribed when MoveNextAsync returns.
        var next = frames.MoveNextAsync();
        await Say(harbor, LogLevel.InfoLevel, "info");
        await Say(harbor, LogLevel.WarningLevel, "warning");
        Assert.True(await next);
        using var doc = JsonDocument.Parse(frames.Current);
        Assert.Equal("Warning", doc.RootElement.GetProperty("level").GetString());
        Assert.EndsWith("/user/harbor", doc.RootElement.GetProperty("path").GetString(), StringComparison.Ordinal);
        Assert.False(doc.RootElement.TryGetProperty("exception", out _));
    }

    [Theory]
    [InlineData("Debug", LogLevel.DebugLevel)]
    [InlineData("info", LogLevel.InfoLevel)]
    [InlineData("WARN", LogLevel.WarningLevel)]
    [InlineData("ErrorLevel", LogLevel.ErrorLevel)]
    public void Level_Names_Are_Read_Either_Way(string name, LogLevel level) =>
        Assert.Equal(level, LogTap.Parse(name));

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }

#pragma warning disable CA1812 // Akka instantiates it via Props.Create
    private sealed class Harbor : UntypedActor
    {
        public const string Marker = "[harbor-test]";

        internal sealed record Say(LogLevel Level, string Text, Exception? Cause);

        private readonly ILoggingAdapter _log = Context.GetLogger();

        protected override void OnReceive(object message)
        {
            if (message is not Say say) return;
            var text = $"{Marker} {say.Text}";
            switch (say.Level)
            {
                case LogLevel.DebugLevel: _log.Debug(text); break;
                case LogLevel.InfoLevel: _log.Info(text); break;
                case LogLevel.WarningLevel: _log.Warning(text); break;
                default: _log.Error(say.Cause, text); break;
            }
            Sender.Tell("logged");
        }
    }
#pragma warning restore CA1812
}
