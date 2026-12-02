// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Akka.Actor;
using Akka.Cluster;
using Akka.Cluster.Tools.PublishSubscribe;
using Kuestenlogik.Bowire.Models;

namespace Kuestenlogik.Bowire.Protocol.Akka.Cluster;

/// <summary>
/// The <c>PubSub</c> service (#114): Distributed PubSub, the cluster's message
/// bus. <c>Topics</c> lists the topics with their subscribers, <c>Subscribe</c>
/// follows a topic from the workbench, <c>Publish</c> sends to one under the
/// host's Tell policy.
/// </summary>
internal static class PubSubMethods
{
    internal const string ServiceName = "PubSub";
    internal const string TopicsMethodName = "Topics";
    internal const string SubscribeMethodName = "Subscribe";
    internal const string PublishMethodName = "Publish";

    /// <summary>Where the mediator keeps a topic's actor; the Tell policy allows a topic by this path.</summary>
    internal const string TopicPathPrefix = "/system/distributedPubSubMediator/";

    private static readonly TimeSpan AskTimeout = TimeSpan.FromSeconds(5);

    internal static bool IsPubSub(string service) => string.Equals(service, ServiceName, StringComparison.Ordinal);

    internal static BowireServiceInfo Service(string package) => new(
        Name: ServiceName,
        Package: package,
        Methods:
        [
            new BowireMethodInfo(
                Name: TopicsMethodName,
                FullName: $"{ServiceName}/{TopicsMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("TopicsRequest", $"{ServiceName}.TopicsRequest", []),
                OutputType: new BowireMessageInfo("Topics", $"{ServiceName}.Topics", []),
                MethodType: "Unary")
            {
                Summary = "The topics of Distributed PubSub across the cluster, with how many subscribers each has: in all, and on each node, as that node's mediator counts them. A node that does not answer is listed without a count.",
            },
            new BowireMethodInfo(
                Name: SubscribeMethodName,
                FullName: $"{ServiceName}/{SubscribeMethodName}",
                ClientStreaming: false,
                ServerStreaming: true,
                InputType: new BowireMessageInfo("SubscribeRequest", $"{ServiceName}.SubscribeRequest",
                [
                    Field("topic", 1, "string", "The topic to follow."),
                    Field("group", 2, "string", "Subscribe in this group (each message reaches one member of a group); empty for a subscriber of its own."),
                ]),
                OutputType: new BowireMessageInfo("TopicMessage", $"{ServiceName}.TopicMessage", []),
                MethodType: "ServerStreaming")
            {
                Summary = "The messages published to a topic, from now on, with their type and payload as JSON.",
            },
            new BowireMethodInfo(
                Name: PublishMethodName,
                FullName: $"{ServiceName}/{PublishMethodName}",
                ClientStreaming: false,
                ServerStreaming: false,
                InputType: new BowireMessageInfo("PublishRequest", $"{ServiceName}.PublishRequest",
                [
                    Field("topic", 1, "string", "The topic."),
                    Field("messageType", 2, "string", "A message type the host's Tell policy allows, by full name."),
                    Field("message", 3, "string", "The message as JSON."),
                ]),
                OutputType: new BowireMessageInfo("Published", $"{ServiceName}.Published", []),
                MethodType: "Unary")
            {
                Summary = "Publish a message to a topic. Needs a Tell policy whose paths allow the topic (/system/distributedPubSubMediator/<topic>) and the message type.",
            },
        ]);

    private static BowireFieldInfo Field(string name, int number, string type, string description) =>
        new(name, number, type, "optional", IsMap: false, IsRepeated: false, MessageType: null, EnumValues: null) { Description = description };

    internal static async Task<InvokeResult> TopicsAsync(ActorSystem system, CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system)) return Refused(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
        // #129 / #133 — a mediator counts the subscribers registered on its
        // own node (CountSubscribers), so every member's mediator is asked:
        // the topics it knows and its subscribers to each. Unreachable
        // members are not asked; one that does not answer in time is listed
        // without a count.
        var state = global::Akka.Cluster.Cluster.Get(system).State;
        var unreachable = state.Unreachable.Select(m => m.Address).ToHashSet();
        var nodes = state.Members
            .Where(m => m.Status is MemberStatus.Up or MemberStatus.WeaklyUp or MemberStatus.Leaving && !unreachable.Contains(m.Address))
            .Select(m => m.Address)
            .OrderBy(a => a.ToString(), StringComparer.Ordinal)
            .ToList();
        var answers = await Task.WhenAll(nodes.Select(a => NodeTopicsAsync(system, a, ct))).ConfigureAwait(false);

        var topics = answers.SelectMany(n => n.Counts?.Keys ?? Enumerable.Empty<string>())
            .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)
            .Select(topic =>
            {
                List<NodeSubscribers> perNode = [.. answers.Select(n => new NodeSubscribers(n.Address,
                    n.Counts is null ? null : n.Counts.TryGetValue(topic, out var c) ? c : 0))];
                return new TopicInfo(topic, perNode.Sum(n => n.Subscribers ?? 0), perNode);
            })
            .ToList();
        return new InvokeResult(
            Response: JsonSerializer.Serialize(topics, PubSubJson.Default.ListTopicInfo),
            DurationMs: 0,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["topics"] = topics.Count.ToString(CultureInfo.InvariantCulture),
                ["nodes"] = nodes.Count.ToString(CultureInfo.InvariantCulture),
                ["unanswered"] = answers.Count(n => n.Counts is null).ToString(CultureInfo.InvariantCulture),
            });
    }

    // One node's mediator: its topics and its own subscribers to each, or
    // no counts when it does not answer in time.
    private static async Task<(string Address, Dictionary<string, int>? Counts)> NodeTopicsAsync(ActorSystem system, Address node, CancellationToken ct)
    {
        var mediator = system.ActorSelection(new RootActorPath(node) / "system" / "distributedPubSubMediator");
        try
        {
            var current = await mediator.Ask<CurrentTopics>(GetTopics.Instance, AskTimeout, ct).ConfigureAwait(false);
            var counts = new Dictionary<string, int>(StringComparer.Ordinal);
            foreach (var topic in current.Topics)
            {
                // CountSubscribers is in the mediator's Internal namespace but
                // a public message it answers: the subscribers on its node.
                counts[topic] = await mediator.Ask<int>(new global::Akka.Cluster.Tools.PublishSubscribe.Internal.CountSubscribers(topic), AskTimeout, ct).ConfigureAwait(false);
            }
            return (node.ToString(), counts);
        }
        catch (AskTimeoutException)
        {
            return (node.ToString(), null);
        }
    }

    /// <summary>A topic's messages from now on until cancelled.</summary>
    internal static async IAsyncEnumerable<string> SubscribeAsync(
        ActorSystem system, IReadOnlyList<string> jsonMessages, [EnumeratorCancellation] CancellationToken ct)
    {
        if (!ClusterMethods.RunsCluster(system) || system is not ExtendedActorSystem ext)
        {
            yield return BowireStreamErrorEnvelope.Frame(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
            yield break;
        }
        var (topic, group) = ReadSubscribe(jsonMessages);
        if (string.IsNullOrEmpty(topic))
        {
            yield return BowireStreamErrorEnvelope.Frame("InvalidArgument", "A topic is required.");
            yield break;
        }
        var channel = Channel.CreateUnbounded<TopicMessage>(new UnboundedChannelOptions { SingleReader = true });
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var mediator = DistributedPubSub.Get(system).Mediator;
        var subscriber = system.ActorOf(Props.Create(() => new TopicSubscriber(ext, topic, channel.Writer, subscribed)));
        mediator.Tell(new Subscribe(topic, subscriber, string.IsNullOrEmpty(group) ? null : group), subscriber);
        try
        {
            // The mediator's SubscribeAck is the handshake: from here on, a
            // publish reaches the stream.
            await subscribed.Task.WaitAsync(AskTimeout, ct).ConfigureAwait(false);
            await foreach (var message in channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                yield return JsonSerializer.Serialize(message, PubSubJson.Default.TopicMessage);
            }
        }
        finally
        {
            mediator.Tell(new Unsubscribe(topic, subscriber, string.IsNullOrEmpty(group) ? null : group));
            system.Stop(subscriber);
        }
    }

    private static (string? Topic, string? Group) ReadSubscribe(IReadOnlyList<string> jsonMessages)
    {
        try
        {
            using var doc = JsonDocument.Parse(jsonMessages is { Count: > 0 } && !string.IsNullOrWhiteSpace(jsonMessages[0]) ? jsonMessages[0] : "{}");
            var root = doc.RootElement;
            return (Text(root, "topic"), Text(root, "group"));
        }
        catch (JsonException)
        {
            return (null, null);
        }
    }

    /// <summary>One message to a topic, where the host's Tell policy allows the topic and the type.</summary>
    internal static InvokeResult Publish(ActorSystem system, IReadOnlyList<string> jsonMessages)
    {
        if (!ClusterMethods.RunsCluster(system)) return Refused(BowireStreamErrorKinds.NotConfigured, ClusterMethods.UnavailableReason);
        if (system is not ExtendedActorSystem ext) return Refused("Error", "The actor system is not an extended one.");
        var extension = BowireAkkaExtensionProvider.Instance.Apply(ext);
        var policy = extension.TellPolicy;
        if (policy is null) return Refused("PermissionDenied", "Tell is off: the host has not enabled a Tell policy.");

        string? topic, messageType;
        JsonElement message;
        try
        {
            using var doc = JsonDocument.Parse(jsonMessages is { Count: > 0 } ? jsonMessages[0] : "{}");
            var root = doc.RootElement;
            topic = Text(root, "topic");
            messageType = Text(root, "messageType");
            message = root.TryGetProperty("message", out var m)
                ? (m.ValueKind == JsonValueKind.String ? JsonElement.Parse(m.GetString()!) : m.Clone())
                : default;
        }
        catch (JsonException ex)
        {
            return Refused("InvalidArgument", "The request is not valid JSON: " + ex.Message);
        }
        if (string.IsNullOrEmpty(topic) || string.IsNullOrEmpty(messageType))
            return Refused("InvalidArgument", "topic and messageType are required.");
        var path = TopicPathPrefix + Uri.EscapeDataString(topic);
        if (!policy.AllowsPath(path)) return Refused("PermissionDenied", $"The Tell policy does not allow {path}.");
        if (!policy.MessageTypes.ContainsKey(messageType))
            return Refused("PermissionDenied", $"The Tell policy does not allow the message type {messageType}.");
        object? read;
        try
        {
            read = policy.Read(messageType, message);
        }
        catch (JsonException ex)
        {
            return Refused("InvalidArgument", $"The message does not read as {messageType}: {ex.Message}");
        }
        if (read is null) return Refused("InvalidArgument", $"The message reads as no {messageType}.");

        var mediator = DistributedPubSub.Get(system).Mediator;
        mediator.Tell(new Publish(topic, read));
        extension.AuditTell(new TellTarget(system.ActorSelection(mediator.Path), path, read));
        return new InvokeResult(
            Response: JsonSerializer.Serialize(new Published(topic, messageType), PubSubJson.Default.Published),
            DurationMs: 0,
            Status: "OK",
            Metadata: new Dictionary<string, string>(StringComparer.Ordinal));
    }

    private static string? Text(JsonElement root, string name) =>
        root.ValueKind == JsonValueKind.Object && root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static InvokeResult Refused(string status, string reason) => new(
        Response: JsonSerializer.Serialize(new ClusterUnavailable(reason), PubSubJson.Default.ClusterUnavailable),
        DurationMs: 0,
        Status: status,
        Metadata: new Dictionary<string, string>(StringComparer.Ordinal) { ["error"] = reason });
}

/// <summary>Receives a topic's messages for one stream.</summary>
internal sealed class TopicSubscriber : ReceiveActor
{
    public TopicSubscriber(ExtendedActorSystem system, string topic, ChannelWriter<TopicMessage> writer, TaskCompletionSource subscribed)
    {
        Receive<SubscribeAck>(_ => subscribed.TrySetResult());
        Receive<UnsubscribeAck>(_ => { });
        ReceiveAny(message => writer.TryWrite(new TopicMessage(
            Topic: topic,
            MessageType: message.GetType().FullName ?? message.GetType().Name,
            Payload: PayloadRenderer.Render(system, message, PayloadFormat.Auto),
            Sender: Sender.IsNobody() ? null : Sender.Path.ToString(),
            At: DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture))));
    }
}

/// <summary>A topic and its subscribers: in all, and on each node.</summary>
internal sealed record TopicInfo(string Topic, int Subscribers, IReadOnlyList<NodeSubscribers> Nodes);

/// <summary>A node's subscribers to a topic; none when the node did not answer.</summary>
internal sealed record NodeSubscribers(string Address, int? Subscribers);

/// <summary>One message published to a followed topic.</summary>
internal sealed record TopicMessage(string Topic, string MessageType, JsonElement? Payload, string? Sender, string At);

/// <summary>What <c>PubSub/Publish</c> sent.</summary>
internal sealed record Published(string Topic, string MessageType);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(List<TopicInfo>))]
[JsonSerializable(typeof(TopicMessage))]
[JsonSerializable(typeof(Published))]
[JsonSerializable(typeof(ClusterUnavailable))]
internal sealed partial class PubSubJson : JsonSerializerContext;
