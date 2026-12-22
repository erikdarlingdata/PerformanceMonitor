// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.IO;
using Xunit;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #4605: the Custom Views runner runs the hourly-raw-edges count guard and passes its verdict. These pins read the
/// runner's source (line endings normalized) because the guard's value is its order and its scope: the guard and the panel
/// statement share one REPEATABLE READ READ ONLY transaction, the guard runs under its own shorter statement_timeout that is
/// put back before the panel statement, the guard's scope is bound only from the normalized server scope, and any fault
/// returns no verdict.
/// </summary>
public class ComposeHourlyEdgesRunnerTests
{
    private static string Source(params string[] relative) =>
        RepoFile.ReadRepoFile(relative).Replace("\r\n", "\n");

    /* #6390 S2c: the run core moved to Storage; the rules read the endpoints and the runner as one text. */
    private static string Web() => Source("Darling", "PerformanceMonitor.Darling.Service", "DarlingWebEndpoints.cs") + Source("Darling", "PerformanceMonitor.Darling.Storage", "Compose", "ComposePanelRunner.cs");

    private static string Resolver()
    {
        var code = Web();
        var at = code.IndexOf("internal static async Task<ComposeHourlyEdgesVerdict?> ResolveHourlyEdgesVerdictAsync(", StringComparison.Ordinal);
        Assert.True(at >= 0, "ResolveHourlyEdgesVerdictAsync not found");
        var end = code.IndexOf("internal static async Task<JsonArray> RunComposedQueryAsync(", at, StringComparison.Ordinal);
        Assert.True(end > at);
        return code[at..end];
    }

    [Fact]
    public void TheGuardScope_IsBoundOnlyFromTheNormalizedServerScope()
    {
        var body = Resolver();

        Assert.Contains("var scope = ComposeSourceRouter.NormalizeServerScope(serverScope);", body, StringComparison.Ordinal);
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Matches(body, @"\bserverScope\b").Count); // the parameter and the one normalize call
    }

    [Fact]
    public void TheGuardTimeout_IsTheSmallerOf15sAndTheComposeDeadline_FromAnIntegerCount()
    {
        Assert.Equal(15, ComposePanelRunner.HourlyEdgesGuardSeconds(60));
        Assert.Equal(15, ComposePanelRunner.HourlyEdgesGuardSeconds(15));
        Assert.Equal(8, ComposePanelRunner.HourlyEdgesGuardSeconds(8));
        Assert.Equal(1, ComposePanelRunner.HourlyEdgesGuardSeconds(0));
        Assert.Equal("SET LOCAL statement_timeout = '8s'", ComposePanelRunner.HourlyEdgesGuardTimeoutSql(8));
    }

    [Fact]
    public void TheGuardAndThePanel_ShareOneRepeatableReadReadOnlyTransactionOnOneConnection()
    {
        var code = Web();
        var begin = code.IndexOf("BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead", StringComparison.Ordinal);
        var readOnly = code.IndexOf("HourlyEdgesReadOnlySql, StorageCommandDeadlines", begin, StringComparison.Ordinal);
        var guard = code.IndexOf("await ResolveHourlyEdgesVerdictAsync(connection, candidate", readOnly, StringComparison.Ordinal);

        Assert.True(begin > 0 && readOnly > begin && guard > readOnly, "transaction begins, is made read only, then the guard runs on the same connection");
        Assert.Contains("SET TRANSACTION READ ONLY", code, StringComparison.Ordinal);
        Assert.Contains("NpgsqlConnection? sharedConnection = null)", code, StringComparison.Ordinal);
        Assert.Contains("var connection = sharedConnection ?? ownedConnection!;", code, StringComparison.Ordinal);
        Assert.Contains("HourlyEdges: snapshot?.Verdict", code, StringComparison.Ordinal);
        Assert.Contains("if (hourlyEdgesCandidate is not null)", code, StringComparison.Ordinal);
        Assert.Contains("HourlyEdgesSnapshot? hourlyEdgesSnapshot = null;", code, StringComparison.Ordinal);
    }
}
