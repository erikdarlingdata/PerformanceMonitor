/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12106: promotions listed from the timeline id and the recovery state each pg_write_stats sample stores, with no readable server log. The
/// statement text is pure, the reads run on the live store, and the grant tests run the collector's real statement as a login without EXECUTE on
/// <c>pg_control_checkpoint()</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTimelinePromotionTests
{
    private const int ServerId = 912106;
    private const string ServerName = "pg-timeline-promotion-12106";
    private const string Password = "pm_test_ctlckpt";

    private static string? Root => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Theory]
    [InlineData(10, false, true, true)]
    [InlineData(16, false, true, true)]
    [InlineData(18, false, true, true)]
    [InlineData(18, false, false, false)]
    [InlineData(18, true, true, false)]
    public void TheTimelineIsNamedOnlyForAGrantedLoginOnAStockServer(int major, bool aurora, bool granted, bool namesFunction)
    {
        var sql = PgWriteStatsCollector.BuildQueryText(major, aurora, granted);

        Assert.Equal(namesFunction, sql.Contains("pg_control_checkpoint", StringComparison.Ordinal));
        Assert.Contains("pg_catalog.pg_is_in_recovery()", sql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task APromotionIsListedFromTheStoredSamples_AndNeverAsARestart()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Root), "Set DARLING_TEST_PG to a Postgres connection string to run the promotion tests.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(Root);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(Root!);

        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);

            /* Samples every 5 minutes. Rows 0-4 are one postmaster (S1): 0-1 standby on timeline 1, 2 the promotion (in_recovery true to false, the
               checkpoint has not moved the id yet), 3 still timeline 1, 4 timeline 2: the id changes two samples later and the promotion is listed once.
               Rows 5-6 are a standby on a restarted postmaster (S2) that follows the promoted primary onto timeline 3: in_recovery true on both, so not
               a promotion. Row 7 is another instance (S3) behind the same server, in_recovery false and timeline 4: a re-point, not a promotion. Row 8
               moves the timeline back to 2 (a rewind), not a promotion. Row 9 is a sample from before the rung (NULL timeline and NULL recovery state),
               and row 10 a timeline against that NULL: no change. Rows 11-12 are a standby (S4) and its promotion with no later sample yet: listed
               with no new timeline id. */
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-65);
            var s1 = first.AddDays(-3);
            var s2 = first.AddDays(-2);
            var s3 = first.AddDays(-1);
            var s4 = first.AddHours(-1);
            (DateTime Postmaster, object Timeline, object InRecovery)[] samples =
            {
                (s1, 1, true), (s1, 1, true), (s1, 1, false), (s1, 1, false), (s1, 2, false),
                (s2, 2, true), (s2, 3, true),
                (s3, 4, false), (s3, 2, false),
                (s3, DBNull.Value, DBNull.Value), (s3, 2, false),
                (s4, 5, true), (s4, 5, false),
            };
            for (var i = 0; i < samples.Length; i++)
            {
                await ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time, timeline_id, in_recovery)
VALUES ($1,$2,$3,$4,$5,0,$5,$6,$7,$8)",
                    CollectionIdGenerator.Next(), first.AddMinutes(5 * i), ServerId, ServerName, 100 + i, samples[i].Postmaster, samples[i].Timeline, samples[i].InRecovery);
            }

            var promotions = await DarlingPgWriteStatsReader.GetPgStoredPromotionsAsync(postgres, ServerId, first.AddMinutes(-5), first.AddMinutes(61), 20, ct);

            Assert.Equal(new[] { first.AddMinutes(60), first.AddMinutes(10) }, promotions.Select(p => p.TimeUtc).ToArray());
            var notSeenYet = promotions[0];
            Assert.Equal(5, notSeenYet.PreviousTimelineId);
            Assert.Null(notSeenYet.TimelineId);
            Assert.True(notSeenYet.InRecoveryBefore);
            Assert.False(notSeenYet.InRecoveryAfter);
            var promoted = promotions[1];
            Assert.Equal(first.AddMinutes(5), promoted.PreviousSampleUtc);
            Assert.Equal(1, promoted.PreviousTimelineId);
            Assert.Equal(2, promoted.TimelineId);
        }
        finally
        {
            await DeleteAsync(connection, CancellationToken.None);
        }
    }

    [Fact]
    public async Task TheRestartReply_ListsAStoredPromotionOnce_WithTheLogsTimesAndNoLogNeededForTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Root), "Set DARLING_TEST_PG to a Postgres connection string to run the promotion tests.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(Root);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(Root!);

        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);

            /* Samples every 5 minutes from one postmaster, so nothing here is a restart. Standby on timeline 1 up to minute 15, primary from minute 20,
               and the timeline id moves to 2 only at minute 30 (the checkpoint after a promotion): one promotion, with the new id. The log has the
               request and completion lines inside its gap (minute 17), which add their times, and a promote request at minute 42 that no stored
               promotion explains, which still lists from the log. */
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-60);
            var start = first.AddDays(-3);
            var timelines = new[] { 1, 1, 1, 1, 1, 1, 2, 2, 2, 2 };
            for (var i = 0; i < timelines.Length; i++)
            {
                await ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time, timeline_id, in_recovery)
VALUES ($1,$2,$3,$4,$5,0,$5,$6,$7,$8)",
                    CollectionIdGenerator.Next(), first.AddMinutes(5 * i), ServerId, ServerName, 100 + i, start, timelines[i], i < 4);
            }

            await PlantLogAsync(connection, first.AddMinutes(17), "received promote request", "tl-1");
            await PlantLogAsync(connection, first.AddMinutes(17).AddSeconds(3), "archive recovery complete", "tl-2");
            await PlantLogAsync(connection, first.AddMinutes(42), "received promote request", "tl-3");

            var asOf = now.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            using var doc = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, ServerName, 2, as_of: asOf));
            var listed = doc.RootElement.GetProperty("restarts").EnumerateArray().ToList();

            Assert.Equal(2, listed.Count);
            Assert.All(listed, e => Assert.Equal("promotion", e.GetProperty("kind").GetString()));
            Assert.Equal("server_log", listed[0].GetProperty("source").GetString());
            Assert.Equal("stored_samples", listed[1].GetProperty("source").GetString());
            Assert.Equal(2, listed[1].GetProperty("new_timeline_id").GetInt64());
            Assert.Equal(1, listed[1].GetProperty("previous_timeline_id").GetInt64());
            Assert.Equal(JsonValueKind.String, listed[1].GetProperty("promote_requested_at").ValueKind);
            Assert.Equal(JsonValueKind.String, listed[1].GetProperty("completed_at").ValueKind);

            /* The alert that reads the restart list sees nothing: a promotion moves no postmaster start time. */
            var info = await new DarlingAlertReadAdapter(postgres).GetInstanceEventsAsync(ServerId.ToString(CultureInfo.InvariantCulture), ct);
            Assert.Null(info.Restart);
        }
        finally
        {
            await DeleteAsync(connection, CancellationToken.None);
        }
    }

    [Fact]
    public void TwoStoredPromotionsInOneGap_EachMergeTheirOwnLogLine()
    {
        var t = new DateTime(2026, 12, 19, 10, 0, 0, DateTimeKind.Utc);
        /* Two stored promotions whose gaps both hold the two log lines. The first takes the first line, and the second must take the other. */
        var stored = new[]
        {
            new DarlingPgWriteStatsReader.PgStoredPromotionRow(t.AddMinutes(10), t, 1, 2, true, false),
            new DarlingPgWriteStatsReader.PgStoredPromotionRow(t.AddMinutes(10), t, 1, 3, true, false),
        };
        var log = new[]
        {
            new DarlingPgWriteStatsReader.PgPromotionRow(t.AddMinutes(3), t.AddMinutes(3).AddSeconds(2), 2),
            new DarlingPgWriteStatsReader.PgPromotionRow(t.AddMinutes(6), t.AddMinutes(6).AddSeconds(2), 3),
        };

        var entries = DarlingMcpPgServerStateTools.MergePromotionEntries(stored, log)
            .Select(e => JsonSerializer.SerializeToElement(e.Entry)).ToList();

        Assert.Equal(2, entries.Count);
        Assert.All(entries, e => Assert.Equal("stored_samples", e.GetProperty("source").GetString()));
        Assert.Equal(
            new[] { t.AddMinutes(3), t.AddMinutes(6) },
            entries.Select(e => e.GetProperty("promote_requested_at").GetDateTime().ToUniversalTime()).ToArray());
    }

    [Fact]
    public async Task ALoginWithoutExecuteOnPgControlCheckpoint_StoresANullTimeline_AndKeepsCollecting()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Root), "Set DARLING_TEST_PG to a Postgres connection string to run the promotion tests.");

        var ct = TestContext.Current.CancellationToken;
        var role = "pm_test_ctlckpt_" + Guid.NewGuid().ToString("N")[..8];

        /* pg_control_checkpoint() is executable by PUBLIC on a stock server, so it is only refused where an administrator revoked it. Function
           privileges live in the database's own pg_proc, so the revoke is made in a scratch database and no other test sees it. */
        await using var scratch = await ScratchPostgres.CreateAsync(Root!, ct, plainPostgres: true);
        await using var admin = new NpgsqlConnection(scratch.ConnectionString);
        await admin.OpenAsync(ct);
        await ExecuteAsync(admin, $"CREATE ROLE {role} LOGIN PASSWORD '{Password}' NOSUPERUSER", ct);
        await ExecuteAsync(admin, "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_checkpoint() FROM PUBLIC", ct);

        try
        {
            var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = role, Password = Password, Pooling = false };
            var major = admin.PostgreSqlVersion.Major;

            await using (var connection = new NpgsqlConnection(builder.ConnectionString))
            {
                await connection.OpenAsync(ct);
                PgControlCheckpointCapability.Reset();
                var granted = await PgControlCheckpointCapability.IsGrantedAsync(connection, role, ct);
                Assert.False(granted);

                /* The statement the probe's answer picks runs for this login: one row, a NULL timeline, a known recovery state. */
                var (timeline, inRecovery) = await RunWriteStatsAsync(connection, major, granted, ct);
                Assert.Null(timeline);
                Assert.NotNull(inRecovery);

                /* The same statement with the call named is refused, so a collector that skips the probe fails here. */
                var refused = await Assert.ThrowsAsync<PostgresException>(() => RunWriteStatsAsync(connection, major, true, ct));
                Assert.Equal("42501", refused.SqlState);
                Assert.Contains("pg_control_checkpoint", refused.MessageText, StringComparison.Ordinal);
            }

            await ExecuteAsync(admin, $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_checkpoint() TO {role}", ct);
            PgControlCheckpointCapability.Reset();

            await using (var connection = new NpgsqlConnection(builder.ConnectionString))
            {
                await connection.OpenAsync(ct);
                var granted = await PgControlCheckpointCapability.IsGrantedAsync(connection, role, ct);
                Assert.True(granted);

                var (timeline, _) = await RunWriteStatsAsync(connection, major, granted, ct);
                Assert.True(timeline >= 1);
            }
        }
        finally
        {
            await ExecuteAsync(admin, $"DROP OWNED BY {role}", CancellationToken.None);
            await ExecuteAsync(admin, $"DROP ROLE {role}", CancellationToken.None);
        }
    }

    private static async Task<(int? Timeline, bool? InRecovery)> RunWriteStatsAsync(NpgsqlConnection connection, int major, bool granted, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PgWriteStatsCollector.BuildQueryText(major, isAurora: false, controlCheckpointGranted: granted), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.IsDBNull(27) ? null : reader.GetInt32(27), reader.IsDBNull(28) ? null : reader.GetBoolean(28));
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        using var command = new NpgsqlCommand(sql, connection);
        foreach (var arg in args)
        {
            command.Parameters.AddWithValue(arg);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantLogAsync(NpgsqlConnection connection, DateTime at, string message, string hash) =>
        await ExecAsync(connection, TestContext.Current.CancellationToken,
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, message, raw_line_hash)
VALUES ($1,$2,$3,$4,$2,'lifecycle','LOG',$5,$6)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, message, hash);

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await ExecuteAsync(connection,
            $"DELETE FROM pg_write_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_log_events WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", ct);
}
