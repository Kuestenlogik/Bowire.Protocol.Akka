// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Akka.Actor;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// #130 — a message leaving this node for an actor on another. Akka.Remote
/// hands every such message to <c>/system/endpointManager</c> wrapped in its
/// <c>EndpointManager.Send</c>, which then passes it on to the writer of the
/// connection. When the host gives the remoting dispatcher the tap mailbox
/// (<c>akka.remote.default-remote-dispatcher.mailbox-type</c>), the tap sees
/// these envelopes; this reads the message, its recipient and its sender out
/// of the first one.
/// </summary>
/// <remarks>
/// <c>EndpointManager.Send</c> is internal to Akka.Remote, so its three
/// properties are read by reflection, looked up once per type. A version of
/// Akka.Remote without them shows no sends, rather than wrong ones.
/// </remarks>
internal static class RemoteSend
{
    private const string SendTypeName = "Akka.Remote.EndpointManager+Send";
    private const string FirstHop = "/system/endpointManager";

    private sealed record Accessors(PropertyInfo Message, PropertyInfo Recipient, PropertyInfo Sender);

    private static readonly ConcurrentDictionary<Type, Accessors?> Cache = new();

    /// <summary>Whether <paramref name="message"/> is Akka.Remote's envelope of an outgoing message, at any hop.</summary>
    internal static bool IsSend(object message) =>
        string.Equals(message.GetType().FullName, SendTypeName, StringComparison.Ordinal);

    /// <summary>
    /// The outgoing message, its recipient on the other node and its sender,
    /// when <paramref name="recipientPath"/> is the first hop; false for the
    /// hops after it and for a Send this version cannot read.
    /// </summary>
    internal static bool TryRead(object send, string recipientPath, out object? message, out IActorRef? recipient, out IActorRef? sender)
    {
        message = null;
        recipient = null;
        sender = null;
        if (!recipientPath.EndsWith(FirstHop, StringComparison.Ordinal)) return false;
        if (Cache.GetOrAdd(send.GetType(), Lookup) is not { } accessors) return false;
        message = accessors.Message.GetValue(send);
        recipient = accessors.Recipient.GetValue(send) as IActorRef;
        sender = accessors.Sender.GetValue(send) as IActorRef;
        return recipient is not null;
    }

    // The type is Akka.Remote's, internal, and reached only through the
    // message object; the dependency keeps its properties in a trimmed host.
    [DynamicDependency(DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.NonPublicProperties, SendTypeName, "Akka.Remote")]
    [UnconditionalSuppressMessage("Trimming", "IL2070",
        Justification = "The type is EndpointManager.Send, whose properties the DynamicDependency above keeps; a type without them finds nothing and the tap leaves the send out. https://github.com/Kuestenlogik/Bowire.Protocol.Akka/issues/120")]
    private static Accessors? Lookup(Type type)
    {
        const BindingFlags Flags = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;
        var message = type.GetProperty("Message", Flags);
        var recipient = type.GetProperty("Recipient", Flags);
        var sender = type.GetProperty("SenderOption", Flags);
        return message is null || recipient is null || sender is null ? null : new Accessors(message, recipient, sender);
    }
}
