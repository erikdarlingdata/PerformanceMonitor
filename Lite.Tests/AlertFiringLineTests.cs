/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Alerting;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10047: how a firing is logged. Lite's connection sender (<c>SendConnectionAlert</c>) is a private method on the
/// main window and cannot be driven without one, so these test the shared choice it makes: a recovery name is a
/// RESOLVED line at Information, and a fault name is a TRIGGERED line at Warning, exactly as before.
/// </summary>
public class AlertFiringLineTests
{
    [Fact]
    public void ServerRestored_IsARecovery_LoggedAsResolvedWithTheDetailText()
    {
        var entry = AlertFiringLine.For(
            "SQL01", "Server Restored", "Critical", "Online", muted: false, recoveryMessage: "Connection restored");

        Assert.True(entry.IsRecovery);
        Assert.Equal("ALERT RESOLVED Server Restored on SQL01: Connection restored", entry.Line);
    }

    [Fact]
    public void ServerUnreachable_IsAFault_LoggedAsTriggeredAtItsSeverity()
    {
        var entry = AlertFiringLine.For(
            "SQL01", "Server Unreachable", "Critical", "Login timeout expired", muted: true,
            recoveryMessage: "Connection lost");

        Assert.False(entry.IsRecovery);
        Assert.Equal("ALERT TRIGGERED [Critical] Server Unreachable on SQL01: Login timeout expired [muted]", entry.Line);
    }
}
