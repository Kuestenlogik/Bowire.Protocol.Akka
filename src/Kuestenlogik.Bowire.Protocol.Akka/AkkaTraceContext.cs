// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Diagnostics;
using Kuestenlogik.Bowire.Tracing;

namespace Kuestenlogik.Bowire.Protocol.Akka;

/// <summary>
/// #141 — W3C trace context between Bowire and the actor system, through
/// <see cref="Activity.Current"/>, where OpenTelemetry and Phobos keep it
/// in-process. A tap reads it when a message is enqueued, which runs on the
/// sender's thread, inside the sender's activity. A send from the workbench
/// runs inside an activity whose parent is the call's <c>traceparent</c>, so
/// the host's instrumentation and the tap both see the call's trace.
/// </summary>
internal static class AkkaTraceContext
{
    /// <summary>The activity a send from the workbench runs in.</summary>
    internal const string SendActivityName = "Kuestenlogik.Bowire.Protocol.Akka.Send";

    /// <summary>The current activity's <c>traceparent</c>, or null outside a W3C activity.</summary>
    internal static string? Current() =>
        Activity.Current is { IdFormat: ActivityIdFormat.W3C } activity ? activity.Id : null;

    /// <summary>
    /// Start an activity under the <c>traceparent</c> in <paramref name="metadata"/>;
    /// null when it carries none. An <see cref="Activity"/> is started directly,
    /// not through an <see cref="ActivitySource"/>, so it exists whether or not
    /// the host listens.
    /// </summary>
    internal static Scope? Begin(IEnumerable<KeyValuePair<string, string>>? metadata)
    {
        var parent = BowireTraceContext.Find(metadata);
        if (parent is null || !BowireTraceContext.TryParse(parent, out _, out _)) return null;
        var previous = Activity.Current;
        Activity? activity = null;
        try
        {
            activity = new Activity(SendActivityName);
            activity.SetIdFormat(ActivityIdFormat.W3C);
            activity.SetParentId(parent);
            activity.Start();
            var scope = new Scope(activity, previous);
            activity = null; // the scope owns it now
            return scope;
        }
        finally
        {
            activity?.Dispose();
        }
    }

    /// <summary>Stops the activity and puts back the one that was current before.</summary>
    internal sealed class Scope(Activity activity, Activity? previous) : IDisposable
    {
        public string TraceParent => activity.Id!;

        public void Dispose()
        {
            activity.Dispose(); // stops it
            Activity.Current = previous;
        }
    }
}
