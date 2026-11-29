// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text.Json.Serialization;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>What happened to an actor (#101).</summary>
public static class LifecycleKinds
{
    /// <summary>The actor was created and its <c>PreStart</c> ran.</summary>
    public const string Started = "started";

    /// <summary>The actor stopped, by itself, by its parent, or by its supervisor's Stop.</summary>
    public const string Stopped = "stopped";

    /// <summary>The actor failed and its supervisor restarted it.</summary>
    public const string Restarted = "restarted";

    /// <summary>The actor failed and its supervisor let it carry on with its state.</summary>
    public const string Resumed = "resumed";
}

/// <summary>
/// One event in an actor's life (#101), as <c>Lifecycle/Events</c> streams it.
/// </summary>
/// <param name="Kind">One of <see cref="LifecycleKinds"/>.</param>
/// <param name="Path">Absolute path of the actor.</param>
/// <param name="ActorType">The actor's type, as its props name it.</param>
/// <param name="Timestamp">UTC time the plugin learned of it.</param>
/// <param name="Directive">
/// What the supervisor decided, where the event follows a failure:
/// <c>Restart</c>, <c>Resume</c> or <c>Stop</c>. Null for a start and for a
/// stop nobody's failure caused.
/// </param>
/// <param name="Failure">The exception behind the directive, where there is one.</param>
public sealed record LifecycleEvent(
    string Kind,
    string Path,
    string ActorType,
    DateTime Timestamp,
    string? Directive = null,
    ActorFailure? Failure = null);

/// <summary>An exception, as text: type, message, stack trace, and what caused it.</summary>
/// <param name="Type">Full name of the exception type.</param>
/// <param name="Message">Its message.</param>
/// <param name="StackTrace">Its stack trace, where it was thrown.</param>
/// <param name="Cause">The inner exception, a few levels deep.</param>
public sealed record ActorFailure(string Type, string Message, string? StackTrace, ActorFailure? Cause = null)
{
    private const int MaxDepth = 4;

    /// <summary>The failure of <paramref name="exception"/>, its inner exceptions down to a few levels.</summary>
    public static ActorFailure Of(Exception exception) => Of(exception, 0);

    private static ActorFailure Of(Exception exception, int depth)
    {
        ArgumentNullException.ThrowIfNull(exception);
        var cause = exception.InnerException is { } inner && depth < MaxDepth ? Of(inner, depth + 1) : null;
        return new ActorFailure(exception.GetType().FullName ?? exception.GetType().Name, exception.Message, exception.StackTrace, cause);
    }
}

/// <summary>How often one actor was restarted (#101), as <c>Lifecycle/Restarts</c> lists it.</summary>
/// <param name="Path">Absolute path of the actor.</param>
/// <param name="ActorType">The actor's type, as its props name it.</param>
/// <param name="Restarts">Restarts since the plugin started counting.</param>
/// <param name="LastRestart">UTC time of the latest one.</param>
/// <param name="LastFailure">The exception behind the latest one.</param>
public sealed record ActorRestarts(string Path, string ActorType, long Restarts, DateTime LastRestart, ActorFailure LastFailure);

/// <summary>Why a lifecycle call has nothing to answer: the system does not publish the events.</summary>
internal sealed record LifecycleUnavailable(string Unavailable);

/// <summary>
/// The lifecycle answers, written without reflection: the plugin's newer
/// calls are ready for trimmed and AOT hosts from the start (#120 is the rest).
/// </summary>
[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(LifecycleEvent))]
[JsonSerializable(typeof(List<ActorRestarts>))]
[JsonSerializable(typeof(LifecycleUnavailable))]
internal sealed partial class LifecycleJson : JsonSerializerContext;
