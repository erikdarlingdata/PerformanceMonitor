/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live fact mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #12054: <c>PG_JIT_SHARE</c>, the finding for a statement whose JIT compile time is a large share of its execution plus JIT time. The
/// decision fires at or above both bars and is quiet below either, and quiet when the source reported no JIT figure. The share never passes 100
/// percent. The key is not a setting, so <c>audit_config</c> lists no row for it, and it scores past 0.5 and roots its own card whose remedy names
/// <c>jit_above_cost</c> and <c>jit = off</c>. The collector emits the fact from stored rows.
/// </summary>
public sealed class PgJitShareFindingTests
{
    private static JitShareFinding.Statement Stmt(long id, long execMs, double? jitMs) => new(id, execMs, jitMs);

    [Fact]
    public void Decide_FiresAtBothBars_NamesTheWorstShare_AndCountsEveryStatementOverThem()
    {
        var verdict = JitShareFinding.Decide(
        [
            Stmt(1, 15_000, 5_000),   /* 5 s over 20 s of execution plus JIT: 25%, exactly at both bars */
            Stmt(2, 10_000, 8_000),   /* 8 s over 18 s: 44%, the worst */
            Stmt(3, 100_000, 6_000),  /* 6%: under the share bar */
        ]);

        Assert.NotNull(verdict);
        Assert.Equal(2, verdict!.Count);
        Assert.Equal(2, verdict.Worst.QueryId);
        Assert.Equal(8_000d / 18_000d, verdict.WorstShare, 6);
    }

    [Theory]
    [InlineData(75_000L, 24_999.0)]    /* just under the share bar (24,999 of 99,999), over the floor */
    [InlineData(10_000L, 4_999.0)]     /* a 50% share, just under the five-second floor */
    [InlineData(100L, 90.0)]           /* a large share of almost nothing */
    public void Decide_IsQuietBelowEitherBar(long execMs, double jitMs) =>
        Assert.Null(JitShareFinding.Decide([Stmt(1, execMs, jitMs)]));

    /* #12054: generation is not part of total_exec_time while optimization and emission are, so JIT time can pass execution time. The share is over
       execution plus JIT time, so it stays under 100 percent: 10 s of JIT against 2 s of execution is 83%, not 500%. */
    [Fact]
    public void Decide_ReadsTheShareOverExecutionPlusJitTime_SoItNeverPasses100Percent()
    {
        var verdict = JitShareFinding.Decide([Stmt(1, 2_000, 10_000)]);

        Assert.NotNull(verdict);
        Assert.Equal(10_000d / 12_000d, verdict!.WorstShare, 6);
        Assert.True(verdict.WorstShare < 1);
    }

    [Fact]
    public void Decide_IsQuietWhenTheSourceReportedNoJitFigure_AndForAnIdleStatement() =>
        Assert.Null(JitShareFinding.Decide([Stmt(1, 50_000, null), Stmt(2, 0, 9_000)]));

    [Fact]
    public void TheKeyIsNotASettingRow_AndTheFactRootsItsOwnCard_WhoseRemedyNamesTheSettingAndTheOffSwitch()
    {
        var fact = new Fact { Key = PgTargetFactKeys.JitShare, Value = 0.4, Source = PgTargetSources.ConfigSource, ObjectName = "777", ServerId = 1 };
        fact.Metadata[JitShareFinding.StatementsKey] = 2;
        fact.Metadata[JitShareFinding.JitTimeMsKey] = 8_000;
        fact.Metadata[JitShareFinding.TotalExecMsKey] = 20_000;
        fact.BaseSeverity = PgTargetScorer.ScoreBase(fact);
        fact.Severity = fact.BaseSeverity;

        /* audit_config lists the facts whose key starts with the CONFIG_PG_ prefix as setting rows (DarlingMcpTools), so a measured finding stays out of it. */
        Assert.False(fact.Key.StartsWith(PgTargetFactKeys.ConfigPrefix, StringComparison.Ordinal));
        Assert.Null(PgTargetFactKeys.ConfigPgSettingName(PgTargetFactKeys.JitShare));

        /* It scores past 0.5 and so roots a card without being an advisory root. */
        Assert.True(fact.Severity >= 0.5);
        Assert.False(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.JitShare));
        var stories = new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories([fact]);
        Assert.Contains(stories, story => story.RootFactKey == PgTargetFactKeys.JitShare);

        var block = PgTargetAdvice.Compose(PgTargetFactKeys.JitShare, new Dictionary<string, Fact> { [fact.Key] = fact });
        Assert.NotNull(block);
        Assert.Equal("JIT compilation takes at least 40% of one statement's time", block!.Headline);
        Assert.Contains("queryid 777", block.Investigation);
        Assert.Contains("8,000 ms compiling with JIT out of 20,000 ms", block.Investigation);
        Assert.Contains("and 1 other statement over the same bars", block.Investigation);
        Assert.Contains("`jit_above_cost`", block.Remediation);
        Assert.Contains("jit = off", block.Remediation);
        Assert.Null(block.RemediationTsql);
    }

    [Fact]
    public async Task Collector_EmitsTheFact_ForAJitHeavyStatement_AndStaysQuietBelowTheBarsAndWithNoJitFigure()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live JIT share fact pin.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string name = "darling-pg-jit-share-e2e";
            var serverId = ServerIdHelper.GetDeterministicHashCode(name);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, name, MonitoredEngineKind.Postgres, 17, ct);

            var windowEnd = DateTime.UtcNow.AddMinutes(-1);
            windowEnd = new DateTime(windowEnd.Year, windowEnd.Month, windowEnd.Day, windowEnd.Hour, windowEnd.Minute, 0, DateTimeKind.Utc);
            var windowStart = windowEnd.AddHours(-4);
            var naiveEnd = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);
            var t0 = naiveEnd.AddMinutes(-60);
            var t1 = naiveEnd.AddMinutes(-59);

            var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (postgres)
            {
                var collector = new PgTargetFactCollector(postgres);
                var context = new AnalysisContext
                {
                    ServerId = serverId, ServerName = name, TimeRangeStart = windowStart, TimeRangeEnd = windowEnd, ServerUtcOffset = TimeSpan.Zero,
                };

                /* Under the share bar (2 s of 22 s), under the five-second floor (4 s of JIT), and a statement from a target with no JIT columns. */
                await SeedAsync(connection, ct, serverId, name, 11, t0, t1, deltaMs: 20_000, jitBefore: 1_000, jitAfter: 3_000);
                await SeedAsync(connection, ct, serverId, name, 12, t0, t1, deltaMs: 10_000, jitBefore: 1_000, jitAfter: 5_000);
                await SeedAsync(connection, ct, serverId, name, 13, t0, t1, deltaMs: 20_000, jitBefore: null, jitAfter: null);
                Assert.DoesNotContain(await collector.CollectFactsAsync(context), f => f.Key == PgTargetFactKeys.JitShare);

                /* 8 s of JIT over 20 s of execution in the window: 8 of 28 s, 29%, over both bars. The first sample is the baseline of the difference. */
                await SeedAsync(connection, ct, serverId, name, 14, t0, t1, deltaMs: 20_000, jitBefore: 2_000, jitAfter: 10_000);
                var fact = Assert.Single(await collector.CollectFactsAsync(context), f => f.Key == PgTargetFactKeys.JitShare);
                Assert.Equal(8_000d / 28_000d, fact.Value, 6);
                Assert.Equal("14", fact.ObjectName);
                Assert.Equal(1, fact.Metadata[JitShareFinding.StatementsKey]);
                Assert.Equal(8_000, fact.Metadata[JitShareFinding.JitTimeMsKey]);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /* Two samples of one statement: the first has no measured interval and carries the cumulative JIT time the window's difference starts
       from, the second carries the window's execution time. Null leaves both JIT columns NULL. */
    private static async Task SeedAsync(
        NpgsqlConnection connection, System.Threading.CancellationToken ct, int serverId, string name, long queryId,
        DateTime t0, DateTime t1, long deltaMs, double? jitBefore, double? jitAfter)
    {
        await InsertAsync(connection, ct, serverId, name, queryId, t0, deltaCalls: 0, deltaMs: 0, jitBefore);
        await InsertAsync(connection, ct, serverId, name, queryId, t1, deltaCalls: 40, deltaMs: deltaMs, jitAfter);
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, System.Threading.CancellationToken ct, int serverId, string name, long queryId,
        DateTime at, long deltaCalls, long deltaMs, double? jitMs)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned, delta_calls, delta_total_exec_time_ms, delta_rows,
     jit_functions, jit_time_ms)
VALUES ($1, $2, $3, $4, $5, 16384, 10, TRUE, 100, 5000, 91.5, 250, $6, $7, 0,
        $8, $9)", connection);
        var jit = jitMs.HasValue;
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(name);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(deltaCalls);
        command.Parameters.AddWithValue(deltaMs);
        command.Parameters.AddWithValue(jit ? (object)10L : DBNull.Value);
        command.Parameters.AddWithValue(jit ? (object)jitMs!.Value : DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }
}
