/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12098: restart history for a PostgreSQL target, from the postmaster start time every pg_write_stats row carries, with the cause read from the
/// lifecycle log lines. The classifier half is pure. The reader and the alert's read run on the live store.
/// </summary>
public sealed class PgRestartHistoryParserTests
{
    private const string P = "2026-09-18 03:07:12.345 UTC ";

    [Theory]
    [InlineData("server process (PID 4242) was terminated by signal 9: Killed")]
    [InlineData("database system was not properly shut down; automatic recovery in progress")]
    [InlineData("database system is ready to accept connections")]
    [InlineData("database system is ready to accept read-only connections")]
    [InlineData("received fast shutdown request")]
    [InlineData("received immediate shutdown request")]
    [InlineData("received smart shutdown request")]
    [InlineData("received promote request")]
    [InlineData("selected new timeline ID: 7")]
    [InlineData("archive recovery complete")]
    public void TheServersOwnStartStopAndCrashLines_AreKeptAsTheLifecycleFamily(string message)
    {
        var events = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(P + "[1] LOG:  " + message + "\n");

        var kept = Assert.Single(events);
        Assert.Equal(PgLogFamilies.Lifecycle, kept.Family);
    }

    [Fact]
    public void AShutdownLineThatIsNotARequest_IsStillDropped()
    {
        var events = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(P + "[1] LOG:  database system is shut down\n");

        Assert.Empty(events);
    }

    [Fact]
    public void Promotions_PairEachRequestWithItsOwnTimelineAndEnd_AndIgnoreARestartsLines()
    {
        var t = new DateTime(2026, 9, 18, 3, 0, 0, DateTimeKind.Utc);
        var lines = new List<(DateTime, string)>
        {
            (t.AddMinutes(1), "database system is ready to accept connections"),
            (t.AddMinutes(10), "received promote request"),
            (t.AddMinutes(10).AddSeconds(2), "selected new timeline ID: 5"),
            (t.AddMinutes(10).AddSeconds(3), "archive recovery complete"),
            (t.AddMinutes(10).AddSeconds(4), "database system is ready to accept connections"),
            (t.AddMinutes(40), "received promote request"),
            (t.AddMinutes(40).AddSeconds(2), "selected new timeline ID: 6"),
        };

        var promotions = DarlingPgWriteStatsReader.Promotions(lines);

        Assert.Equal(2, promotions.Count);
        Assert.Equal(t.AddMinutes(10), promotions[0].RequestedUtc);
        Assert.Equal(5, promotions[0].NewTimelineId);
        Assert.Equal(t.AddMinutes(10).AddSeconds(3), promotions[0].CompletedUtc);
        Assert.Equal(6, promotions[1].NewTimelineId);
        Assert.Null(promotions[1].CompletedUtc);
        Assert.Empty(DarlingPgWriteStatsReader.Promotions(new List<(DateTime, string)> { (t, "database system is ready to accept connections") }));
    }

    [Fact]
    public void TheCause_PutsAKillBeforeCrashRecoveryBeforeAnAskedForStop()
    {
        var all = new[]
        {
            "received fast shutdown request",
            "database system was not properly shut down; automatic recovery in progress",
            "server process (PID 7) was terminated by signal 9: Killed",
        };

        Assert.Contains("out-of-memory killer", DarlingPgWriteStatsReader.RestartCause(all));
        Assert.Contains("crash recovery", DarlingPgWriteStatsReader.RestartCause(all.Take(2)));
        Assert.Equal("a fast shutdown was requested", DarlingPgWriteStatsReader.RestartCause(all.Take(1)));
        Assert.Contains("signal 11", DarlingPgWriteStatsReader.RestartCause(new[] { "server process (PID 7) was terminated by signal 11: Segmentation fault" }));
        Assert.Null(DarlingPgWriteStatsReader.RestartCause(new[] { "database system is ready to accept connections" }));
    }
}

[Collection("live-postgres")]
public sealed class PgRestartHistoryLiveTests
{
    private const int ServerId = 912098;
    private const string ServerName = "pg-restart-history-12098";

    [Fact]
    public async Task ARestart_IsListedWithItsCause_AndTheAlertReadSeesIt()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the restart history test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);

            /* Samples every 5 minutes. The postmaster that started 3 days before the first sample is replaced by one that started 13 minutes
               after it, so the restart sits between the samples at minute 15 and minute 20. The NULL start time at sample 2 is a row from
               before V139: unknown, never a restart. */
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-35);
            var oldStart = first.AddDays(-3);
            var newStart = first.AddMinutes(13);
            for (var i = 0; i < 8; i++)
            {
                object start = i == 2 ? DBNull.Value : (i < 4 ? oldStart : newStart);
                await ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time)
VALUES ($1,$2,$3,$4,$5,0,$5,$6)",
                    CollectionIdGenerator.Next(), first.AddMinutes(5 * i), ServerId, ServerName, 100 + i, start);
            }

            /* The log lines the restart left, inside its gap, and one far outside every gap, which must not be its cause. */
            await PlantLogAsync(connection, first.AddMinutes(16), "received fast shutdown request", "lc-1");
            await PlantLogAsync(connection, first.AddMinutes(18), "database system was not properly shut down; automatic recovery in progress", "lc-2");
            await PlantLogAsync(connection, first.AddMinutes(-60), "server process (PID 9) was terminated by signal 9: Killed", "lc-3");

            var restarts = await DarlingPgWriteStatsReader.GetPgRestartsAsync(postgres, ServerId, first.AddMinutes(-5), first.AddMinutes(60), 20, ct);

            var restart = Assert.Single(restarts);
            Assert.Equal(oldStart, restart.PreviousStartUtc);
            Assert.Equal(newStart, restart.NewStartUtc);
            Assert.Equal(first.AddMinutes(20), restart.TimeUtc);
            Assert.Equal(first.AddMinutes(15), restart.PreviousSampleUtc);

            var lines = await DarlingPgWriteStatsReader.GetPgRestartCauseLinesAsync(postgres, ServerId, restart.PreviousSampleUtc, restart.TimeUtc, ct);
            Assert.Contains("crash recovery", DarlingPgWriteStatsReader.RestartCause(lines.Select(l => l.Message)));

            /* The alert's read: a restart this fresh reaches the engine as the instance restart, with the two start times. */
            var info = await new DarlingAlertReadAdapter(postgres).GetInstanceEventsAsync(ServerId.ToString(CultureInfo.InvariantCulture), ct);
            Assert.NotNull(info.Restart);
            Assert.Equal(oldStart, info.Restart.PreviousStartTime);
            Assert.Equal(newStart, info.Restart.NewStartTime);
        }
        finally
        {
            await DeleteAsync(connection, CancellationToken.None);
        }
    }

    [Fact]
    public async Task APromotion_IsListedFromTheLog_WithItsKindAndTimeline_AlongsideARestart()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the restart history test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);

            /* Samples every 5 minutes with one restart between minute 15 and 20. The start time never moves again, so the promotion at minute 30
               is invisible to the samples: only the log says it happened. */
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-60);
            var oldStart = first.AddDays(-3);
            var newStart = first.AddMinutes(13);
            for (var i = 0; i < 8; i++)
            {
                await ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time)
VALUES ($1,$2,$3,$4,$5,0,$5,$6)",
                    CollectionIdGenerator.Next(), first.AddMinutes(5 * i), ServerId, ServerName, 100 + i, i < 4 ? oldStart : newStart);
            }

            await PlantLogAsync(connection, first.AddMinutes(18), "database system was not properly shut down; automatic recovery in progress", "lc-1");
            await PlantLogAsync(connection, first.AddMinutes(30), "received promote request", "lc-2");
            await PlantLogAsync(connection, first.AddMinutes(30).AddSeconds(2), "selected new timeline ID: 7", "lc-3");
            await PlantLogAsync(connection, first.AddMinutes(30).AddSeconds(3), "archive recovery complete", "lc-4");

            var asOf = now.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            using var doc = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, ServerName, 2, as_of: asOf));
            var restarts = doc.RootElement.GetProperty("restarts").EnumerateArray().ToList();

            Assert.Equal(2, restarts.Count);
            Assert.False(doc.RootElement.GetProperty("restarts_truncated").GetBoolean());
            /* Newest first: the promotion, then the restart. */
            Assert.Equal("promotion", restarts[0].GetProperty("kind").GetString());
            Assert.Equal(7, restarts[0].GetProperty("new_timeline_id").GetInt64());
            Assert.Equal(JsonValueKind.String, restarts[0].GetProperty("detected_at").ValueKind);
            Assert.Equal(JsonValueKind.String, restarts[0].GetProperty("completed_at").ValueKind);
            Assert.Equal("restart", restarts[1].GetProperty("kind").GetString());
            Assert.Contains("crash recovery", restarts[1].GetProperty("cause").GetString(), StringComparison.Ordinal);
        }
        finally
        {
            await DeleteAsync(connection, CancellationToken.None);
        }
    }

    [Fact]
    public async Task ARestartNextToAnUnstampedRow_IsListedByTheFlagsRule_WithNoPreviousStart()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the restart history test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);

            /* Samples every 5 minutes. Samples 0 and 1 carry the old start, sample 2 is from before V139 (no start time), and sample 3 carries a
               start 3 minutes AFTER sample 2 was taken. The restart is therefore between samples 2 and 3, and sample 2 has no start to report as
               the previous one. PostmasterRestart.SpansSql, the rule the postmaster_restarted flag uses, calls it a restart through its ELSE arm. A list
               that drops the unstamped row before LAG compared sample 3 with sample 1 and reported a previous start the row before never had. */
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-30);
            var oldStart = first.AddDays(-3);
            var newStart = first.AddMinutes(13);
            for (var i = 0; i < 6; i++)
            {
                object start = i == 2 ? DBNull.Value : (i < 2 ? oldStart : newStart);
                await ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time)
VALUES ($1,$2,$3,$4,$5,0,$5,$6)",
                    CollectionIdGenerator.Next(), first.AddMinutes(5 * i), ServerId, ServerName, 100 + i, start);
            }

            var restarts = await DarlingPgWriteStatsReader.GetPgRestartsAsync(postgres, ServerId, first.AddMinutes(-5), first.AddMinutes(60), 20, ct);

            var restart = Assert.Single(restarts);
            Assert.Null(restart.PreviousStartUtc);
            Assert.Equal(newStart, restart.NewStartUtc);
            Assert.Equal(first.AddMinutes(15), restart.TimeUtc);
            Assert.Equal(first.AddMinutes(10), restart.PreviousSampleUtc);

            /* The flag and the list agree: the reply that says a restart happened lists it. */
            var asOf = now.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            using var doc = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, ServerName, 2, as_of: asOf));
            Assert.True(doc.RootElement.GetProperty("postmaster_restarted").GetBoolean());
            var listed = Assert.Single(doc.RootElement.GetProperty("restarts").EnumerateArray().ToList());
            Assert.Equal(JsonValueKind.Null, listed.GetProperty("previous_postmaster_start_time").ValueKind);

            /* The alert reads the same restart, and its text names no previous start. */
            var info = await new DarlingAlertReadAdapter(postgres).GetInstanceEventsAsync(ServerId.ToString(CultureInfo.InvariantCulture), ct);
            Assert.NotNull(info.Restart);
            Assert.Null(info.Restart.PreviousStartTime);
            Assert.Equal(newStart, info.Restart.NewStartTime);
        }
        finally
        {
            await DeleteAsync(connection, CancellationToken.None);
        }
    }

    [Fact]
    public async Task AWindowWithMoreRestartsThanTheCap_SaysTheListWasCut()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the restart history test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);

            /* A crash loop: 23 samples 5 minutes apart, each from a postmaster that started 2 minutes before it, so every consecutive pair
               is a restart (22 of them) and the reply lists 20. */
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-115);
            for (var i = 0; i < 23; i++)
            {
                var at = first.AddMinutes(5 * i);
                await ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time)
VALUES ($1,$2,$3,$4,$5,0,$5,$6)",
                    CollectionIdGenerator.Next(), at, ServerId, ServerName, 100 + i, at.AddMinutes(-2));
            }

            var asOf = now.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            using var doc = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, ServerName, 2, as_of: asOf));

            Assert.Equal(20, doc.RootElement.GetProperty("restarts").GetArrayLength());
            Assert.Equal(20, doc.RootElement.GetProperty("restarts_returned").GetInt32());
            Assert.True(doc.RootElement.GetProperty("restarts_truncated").GetBoolean());
        }
        finally
        {
            await DeleteAsync(connection, CancellationToken.None);
        }
    }

    private async Task PlantLogAsync(NpgsqlConnection connection, DateTime at, string message, string hash) =>
        await ExecAsync(connection, TestContext.Current.CancellationToken,
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, message, raw_line_hash)
VALUES ($1,$2,$3,$4,$2,'lifecycle','LOG',$5,$6)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, message, hash);

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        using var command = new NpgsqlCommand(sql, connection);
        foreach (var arg in args)
        {
            command.Parameters.AddWithValue(arg);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_write_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_log_events WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}

/// <summary>
/// #12146: the empty answer of <c>get_pg_log_events</c> for the lifecycle family. It said the causes of the other families (their settings),
/// which no lifecycle line depends on, and nothing about restarts.
/// </summary>
public sealed class PgLogEventsLifecycleEmptyMessageTests
{
    private static string Message(string? family) =>
        DarlingMcpPgLogEventTools.EmptyMessage(family, 1, "LOG", "pg1", "in the last 24 hours");

    [Fact]
    public void LifecycleEmpty_SaysNoRestartWasSeen_AndNamesNoOtherFamiliesCause()
    {
        var message = Message(PgLogFamilies.Lifecycle);

        Assert.Contains("No postmaster restart was seen", message, StringComparison.Ordinal);

        foreach (var otherFamilysCause in new[]
        {
            "log_connections", "log_disconnections", "log_lock_waits", "log_temp_files", "log_autovacuum_min_duration",
            "log_autoanalyze_min_duration", "log_min_duration_statement", "log_checkpoints", "get_pg_database_stats",
        })
        {
            Assert.DoesNotContain(otherFamilysCause, message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void LifecycleEmpty_AboveLog_SaysTheFilterExcludesEveryLine_AndClaimsNoHealth()
    {
        var message = DarlingMcpPgLogEventTools.EmptyMessage(PgLogFamilies.Lifecycle, 3, "WARNING", "pg1", "in the last 24 hours");

        Assert.Contains("all stored at severity LOG", message, StringComparison.Ordinal);
        Assert.Contains("excludes every one of them", message, StringComparison.Ordinal);
        Assert.Contains("without min_severity (or with LOG)", message, StringComparison.Ordinal);
        Assert.DoesNotContain("healthy", message, StringComparison.Ordinal);
        Assert.DoesNotContain("No postmaster restart was seen", message, StringComparison.Ordinal);
    }

    [Fact]
    public void CorruptionEmpty_AboveWarning_SaysTheFilterCanExcludeTheRows_AndClaimsNoHealth()
    {
        var message = DarlingMcpPgLogEventTools.EmptyMessage(PgLogFamilies.Corruption, PgLogEntry.RankOf("FATAL"), "FATAL", "pg1", "in the last 24 hours");

        Assert.Contains("min_severity FATAL", message, StringComparison.Ordinal);
        Assert.Contains("severity filter can exclude them", message, StringComparison.Ordinal);
        Assert.Contains("without min_severity", message, StringComparison.Ordinal);
        Assert.DoesNotContain("healthy", message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("error")]
    [InlineData("checkpoint")]
    [InlineData("slow_statement")]
    public void OtherFamilies_KeepTheSharedCauseList(string? family)
    {
        var message = Message(family);

        Assert.Contains("Four things produce that", message, StringComparison.Ordinal);
        Assert.Contains("log_checkpoints for checkpoint", message, StringComparison.Ordinal);
        Assert.DoesNotContain("postmaster restart", message, StringComparison.Ordinal);
    }
}
