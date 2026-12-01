// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using Akka.Actor;
using Akka.TestKit;

namespace Kuestenlogik.Bowire.Protocol.Akka.Remote.Tests;

/// <summary>
/// Akka.TestKit on xunit v3: there is no Akka.TestKit.Xunit3, and the xunit2
/// base class would conflict, so the plain <see cref="TestKitBase"/> with its
/// assertions routed to xunit. Probes stand in for the CLI side; their
/// Expect* calls return as the message arrives, the time is only the bound
/// for failing.
/// </summary>
internal sealed class XunitTestKit(ActorSystem system) : TestKitBase(new XunitAssertions(), system, "testActor");

internal sealed class XunitAssertions : ITestKitAssertions
{
    private static string Text(string format, object[] args) =>
        args is { Length: > 0 } ? string.Format(CultureInfo.InvariantCulture, format, args) : format;

    public void Fail(string format = "", params object[] args) => Assert.Fail(Text(format, args));

    public void AssertTrue(bool condition, string format = "", params object[] args) => Assert.True(condition, Text(format, args));

    public void AssertFalse(bool condition, string format = "", params object[] args) => Assert.False(condition, Text(format, args));

    public void AssertEqual<T>(T expected, T actual, string format = "", params object[] args) => Assert.Equal(expected, actual);

    public void AssertEqual<T>(T expected, T actual, Func<T, T, bool> comparer, string format = "", params object[] args)
    {
        ArgumentNullException.ThrowIfNull(comparer);
        Assert.True(comparer(expected, actual), Text(format, args));
    }

    public Exception AssertThrows(Action action) => Assert.ThrowsAny<Exception>(action);

    public TException AssertThrows<TException>(Action action) where TException : Exception => Assert.Throws<TException>(action);

    public Task<Exception> AssertThrowsAsync(Func<Task> func) => Assert.ThrowsAnyAsync<Exception>(func);

    public Task<TException> AssertThrowsAsync<TException>(Func<Task> func) where TException : Exception => Assert.ThrowsAsync<TException>(func);
}
