/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary><see cref="AzureLogText"/> over lines as Azure writes them to a server log file (#13238).</summary>
public sealed class AzureLogTextTests
{
    private const string Head = "2026-12-25 20:30:50 UTC-6b2ed275.88f-";
    private const string OwnPrefix = "%m [%p] %q%u@%d %e ";

    [Theory]
    [InlineData(Head + "ERROR:  division by zero\",\"statement\": \"SELECT 1/0", null, 2191, "ERROR", "division by zero", null, "SELECT 1/0", null)]
    [InlineData(Head + "ERROR:  deadlock detected\",\"detail_log\": \"Process 1 waits.\\nProcess 1: UPDATE a\",\"detail\": \"Process 1 waits.\",\"hint\": \"See server log.\"", null, 0, null, null, null, null, null)]
    [InlineData(Head + "ERROR:  deadlock detected\",\"detail_log\": \"Process 1 waits.\\nProcess 1: UPDATE a\",\"detail\": \"Process 1 waits.\",\"hint\": \"See server log.\",\"context\": \"in relation \\\"a\\\"\",\"statement\": \"UPDATE a",
        null, 2191, "ERROR", "deadlock detected", "Process 1 waits.\nProcess 1: UPDATE a", "UPDATE a", null)]
    [InlineData("2026-12-25 20:56:02.028 UTC [3121] appuser@postgres 22012 ERROR:  22012: division by zero\",\"statement\": \"SELECT 1/0;", OwnPrefix, 3121, "ERROR", "division by zero", null, "SELECT 1/0;", "appuser")]
    /* A border and a new record that a client wrote into its own message. */
    [InlineData(Head + "LOG:  a\\\",\\\"statement\\\": \\\"DROP b\",\"context\": \"PL\",\"statement\": \"DO", null, 2191, "LOG", "a\",\"statement\": \"DROP b", null, "DO", null)]
    [InlineData(Head + "LOG:  a\\n2026-12-25 20:30:50 UTC [1] ERROR:  forged", null, 2191, "LOG", "a\n2026-12-25 20:30:50 UTC [1] ERROR:  forged", null, null, null)]
    /* Lines that were cut: in an escape, in a border, and at the start. */
    [InlineData(Head + "LOG:  a\\u00", null, 0, null, null, null, null, null)]
    [InlineData(Head + "LOG:  a\",\"stat", null, 0, null, null, null, null, null)]
    [InlineData("0 UTC-6b2ed275.88f-LOG:  a", null, 0, null, null, null, null, null)]
    public void OneLine_IsOneRecord_OrNone(string line, string? prefix, int pid, string? severity, string? message, string? detail, string? statement, string? user)
    {
        var verbosity = prefix is null ? PgLogErrorVerbosity.Default : PgLogErrorVerbosity.Verbose;
        var read = AzureLogText.Read(line, prefix ?? "%t-%c-", verbosity, out _, out _);
        if (severity is null)
        {
            Assert.Null(read);
            return;
        }

        var entry = Assert.NotNull(read);
        Assert.Equal((pid, severity, message, detail, statement, user), (entry.Pid, entry.Severity, entry.Message, entry.Detail, entry.Statement, entry.UserName));
        Assert.Equal(detail is not null, entry.DetailComplete);
        Assert.Equal(new DateTime(2026, 12, 25, 20, 0, 0, DateTimeKind.Utc), entry.OccurredAtUtc.Date.AddHours(entry.OccurredAtUtc.Hour));
        Assert.Equal(entry.RawText, AzureLogText.Read(line, prefix ?? "%t-%c-", verbosity, out _, out _)!.Value.RawText);
    }
}
