// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json;
using Akka.Actor;
using Akka.Configuration;

namespace Kuestenlogik.Bowire.Protocol.Akka.Tests;

/// <summary>The live actor hierarchy (#100): children by page, and what each node says about its actor.</summary>
public sealed class ActorTreeTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static (ActorSystem System, BowireAkkaExtension Extension) Start(string name, string hocon = "")
    {
        var system = ActorSystem.Create(name, ConfigurationFactory.ParseString(hocon));
        return (system, BowireAkkaExtensionProvider.Instance.Apply((ExtendedActorSystem)system));
    }

    [Fact]
    public async Task The_Root_Has_The_Two_Guardians()
    {
        var (system, ext) = Start("tree-root");
        await using var _ = system.TerminatesOnDispose();
        var page = ext.Tree.Children("/", 0, null);
        Assert.Equal("/", page.Parent!.Name);
        Assert.Equal(["system", "user"], page.Nodes.Select(n => n.Name));
        Assert.Null(page.NextPageToken);
    }

    [Fact]
    public async Task User_Lists_The_Actors_In_Name_Order_With_Type_And_Children()
    {
        var (system, ext) = Start("tree-user");
        await using var _ = system.TerminatesOnDispose();
        var parent = system.ActorOf(Props.Create(() => new Berth()), "berth-b");
        system.ActorOf(Props.Create(() => new Berth()), "berth-a");
        await parent.Ask<IActorRef>(Berth.SpawnChild, Ct);

        var page = ext.Tree.Children("/user", 0, null);
        Assert.Equal(["berth-a", "berth-b"], page.Nodes.Select(n => n.Name));
        var b = page.Nodes[1];
        Assert.Equal("/user/berth-b", b.Path);
        Assert.Equal(typeof(Berth).FullName, b.ActorType);
        Assert.Equal(1, b.Children);
        Assert.False(b.Tapped);
        Assert.False(b.TellAllowed);

        var child = Assert.Single(ext.Tree.Children("akka://tree-user/user/berth-b", 0, null).Nodes);
        Assert.Equal("/user/berth-b/child", child.Path);
    }

    [Fact]
    public async Task The_Mailbox_Depth_Is_What_Waits_Behind_A_Busy_Actor()
    {
        var (system, ext) = Start("tree-depth");
        await using var _ = system.TerminatesOnDispose();
        var busy = system.ActorOf(Props.Create(() => new Berth()), "busy");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var gate = new SemaphoreSlim(0);
        busy.Tell(new Berth.Hold(entered, gate));
        await entered.Task.WaitAsync(Ct);
        for (var i = 0; i < 3; i++) busy.Tell("queued");

        Assert.Equal(3, Assert.Single(ext.Tree.Children("/user", 0, null).Nodes).MailboxDepth);
        gate.Release();
    }

    [Fact]
    public async Task Pages_Follow_Each_Other_By_Name_And_A_New_Child_Before_The_Token_Is_Not_Shown_Twice()
    {
        var (system, ext) = Start("tree-pages");
        await using var _ = system.TerminatesOnDispose();
        foreach (var name in new[] { "d", "b", "e", "a", "c" }) system.ActorOf(Props.Create(() => new Berth()), name);

        var first = ext.Tree.Children("/user", 2, null);
        Assert.Equal(["a", "b"], first.Nodes.Select(n => n.Name));
        Assert.Equal("b", first.NextPageToken);

        // Starts between two pages, before the cursor: it was not there for page one and is not on page two.
        system.ActorOf(Props.Create(() => new Berth()), "aa");
        var second = ext.Tree.Children("/user", 2, first.NextPageToken);
        Assert.Equal(["c", "d"], second.Nodes.Select(n => n.Name));
        var third = ext.Tree.Children("/user", 2, second.NextPageToken);
        Assert.Equal(["e"], third.Nodes.Select(n => n.Name));
        Assert.Null(third.NextPageToken);
    }

    [Theory]
    [InlineData("/user/nobody")]
    [InlineData("/user/*")]
    [InlineData("/user/../system")]
    [InlineData("akka://elsewhere/user")]
    public async Task A_Path_That_Names_No_Single_Actor_Here_Has_No_Parent(string path)
    {
        var (system, ext) = Start("tree-missing-" + Math.Abs(path.GetHashCode(StringComparison.Ordinal)));
        await using var _ = system.TerminatesOnDispose();
        var page = ext.Tree.Children(path, 0, null);
        Assert.Null(page.Parent);
        Assert.Empty(page.Nodes);
    }

    [Fact]
    public async Task A_Node_Shows_Its_Restarts_Its_Tap_And_Whether_Tell_Reaches_It()
    {
        var (system, ext) = Start("tree-flags", """
            akka.actor.telemetry.enabled = on
            akka.actor.default-mailbox.mailbox-type = "Kuestenlogik.Bowire.Protocol.Akka.BowireTapMailbox, Kuestenlogik.Bowire.Protocol.Akka"
            """);
        await using var _ = system.TerminatesOnDispose();
        ext.EnableTell(TellPolicy.FromTypeInfos(["/user/crane"], [TellPolicy.ReflectionTypeInfo(typeof(string))]));
        var reader = ext.Lifecycle.Subscribe(new LifecycleFilter(["/user/crane"]), out var token)!;
        try
        {
            var crane = system.ActorOf(Props.Create(() => new Berth()), "crane");
            crane.Tell(Berth.Boom);
            while ((await reader.ReadAsync(Ct)).Kind != LifecycleKinds.Restarted) { }
        }
        finally
        {
            ext.Lifecycle.Unsubscribe(token);
        }

        var node = Assert.Single(ext.Tree.Children("/user", 0, null).Nodes);
        Assert.Equal(1, node.Restarts);
        Assert.True(node.Tapped);
        Assert.True(node.TellAllowed);
    }

    [Fact]
    public async Task The_Protocol_Answers_A_Page_As_Camel_Case_Json_And_Not_Found_For_No_Actor()
    {
        var (system, _) = Start("tree-json");
        await using var __ = system.TerminatesOnDispose();
        system.ActorOf(Props.Create(() => new Berth()), "dock");
        var protocol = new BowireAkkaProtocol();
        protocol.Initialize(new SingleService(system));

        var found = await protocol.InvokeAsync("akka://embedded", "Tree", "Children", ["""{ "path": "/user" }"""], false, ct: Ct);
        Assert.Equal("OK", found.Status);
        using var doc = JsonDocument.Parse(found.Response!);
        var node = Assert.Single(doc.RootElement.GetProperty("nodes").EnumerateArray());
        Assert.Equal("/user/dock", node.GetProperty("path").GetString());
        Assert.False(doc.RootElement.TryGetProperty("nextPageToken", out _));

        var missing = await protocol.InvokeAsync("akka://embedded", "Tree", "Children", ["""{ "path": "/user/none" }"""], false, ct: Ct);
        Assert.Equal("NotFound", missing.Status);
    }

    private sealed class SingleService(ActorSystem system) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(ActorSystem) ? system : null;
    }

#pragma warning disable CA1812 // Akka instantiates it via Props.Create
    private sealed class Berth : UntypedActor
    {
        public const string SpawnChild = "spawn";
        public const string Boom = "boom";

        internal sealed record Hold(TaskCompletionSource Entered, SemaphoreSlim Gate);

        protected override void OnReceive(object message)
        {
            switch (message)
            {
                case SpawnChild: Sender.Tell(Context.ActorOf(Props.Create(() => new Berth()), "child")); break;
                case Boom: throw new InvalidOperationException("berth flooded");
                case Hold hold:
                    hold.Entered.SetResult();
                    hold.Gate.Wait();
                    break;
            }
        }
    }
#pragma warning restore CA1812
}
