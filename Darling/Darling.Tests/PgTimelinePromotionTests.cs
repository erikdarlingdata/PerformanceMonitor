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

            /* Samples every 5 minutes from one postmaster, so the start time never moves and nothing here is a restart.
               0-1: timeline 1, standby. 2-3: timeline 2, primary: a promotion between 1 and 2 (both values change).
               4: no timeline (login without the grant), primary. 5: standby again (a demotion, never listed). 6: primary again with no
               timelines on either side: a recovery-only promotion. 7: timeline 3, but the sample before has none, so no evidence of a change.
               8: timeline 4: a timeline-only promotion. */
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-55);
            var start = first.AddDays(-3);
            (object Timeline, bool InRecovery)[] samples =
            {
                (1, true), (1, true), (2, false), (2, false), (DBNull.Value, false), (DBNull.Value, true), (DBNull.Value, false), (3, false), (4, false),
            };
            for (var i = 0; i < samples.Length; i++)
            {
                await ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time, timeline_id, in_recovery)
VALUES ($1,$2,$3,$4,$5,0,$5,$6,$7,$8)",
                    CollectionIdGenerator.Next(), first.AddMinutes(5 * i), ServerId, ServerName, 100 + i, start, samples[i].Timeline, samples[i].InRecovery);
            }

            var promotions = await DarlingPgWriteStatsReader.GetPgStoredPromotionsAsync(postgres, ServerId, first.AddMinutes(-5), first.AddMinutes(60), 20, ct);

            Assert.Equal(
                new[] { first.AddMinutes(40), first.AddMinutes(30), first.AddMinutes(10) },
                promotions.Select(p => p.TimeUtc).ToArray());
            var timelineOnly = promotions[0];
            Assert.Equal(3, timelineOnly.PreviousTimelineId);
            Assert.Equal(4, timelineOnly.TimelineId);
            var recoveryOnly = promotions[1];
            Assert.Null(recoveryOnly.TimelineId);
            Assert.True(recoveryOnly.InRecoveryBefore);
            Assert.False(recoveryOnly.InRecoveryAfter);
            var both = promotions[2];
            Assert.Equal(first.AddMinutes(5), both.PreviousSampleUtc);
            Assert.Equal(1, both.PreviousTimelineId);
            Assert.Equal(2, both.TimelineId);

            /* The restart list, and the alert that reads it, see nothing: a promotion moves no postmaster start time. */
            Assert.Empty(await DarlingPgWriteStatsReader.GetPgRestartsAsync(postgres, ServerId, first.AddMinutes(-5), first.AddMinutes(60), 20, ct));
            var info = await new DarlingAlertReadAdapter(postgres).GetInstanceEventsAsync(ServerId.ToString(CultureInfo.InvariantCulture), ct);
            Assert.Null(info.Restart);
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

            /* Samples every 5 minutes: timeline 1 up to minute 15, timeline 2 from minute 20, a promotion between them with no log line for
               it. A second promotion between minutes 35 and 40 has its log lines, and those two lines add the request and completion times. */
            var now = DateTime.UtcNow;
            var first = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified).AddMinutes(-60);
            var start = first.AddDays(-3);
            var timelines = new[] { 1, 1, 1, 1, 2, 2, 2, 2, 3, 3 };
            for (var i = 0; i < timelines.Length; i++)
            {
                await ExecAsync(connection, ct,
                    @"INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested, num_done, postmaster_start_time, timeline_id, in_recovery)
VALUES ($1,$2,$3,$4,$5,0,$5,$6,$7,false)",
                    CollectionIdGenerator.Next(), first.AddMinutes(5 * i), ServerId, ServerName, 100 + i, start, timelines[i]);
            }

            await PlantLogAsync(connection, first.AddMinutes(37), "received promote request", "tl-1");
            await PlantLogAsync(connection, first.AddMinutes(37).AddSeconds(3), "archive recovery complete", "tl-2");

            var asOf = now.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            using var doc = JsonDocument.Parse(await DarlingMcpPgServerStateTools.GetPgWriteStats(postgres, ServerName, 2, as_of: asOf));
            var listed = doc.RootElement.GetProperty("restarts").EnumerateArray().ToList();

            Assert.Equal(2, listed.Count);
            Assert.All(listed, e => Assert.Equal("promotion", e.GetProperty("kind").GetString()));
            Assert.Equal(3, listed[0].GetProperty("new_timeline_id").GetInt64());
            Assert.Equal(2, listed[0].GetProperty("previous_timeline_id").GetInt64());
            Assert.Equal("stored_samples", listed[0].GetProperty("source").GetString());
            Assert.Equal(JsonValueKind.String, listed[0].GetProperty("promote_requested_at").ValueKind);
            Assert.Equal(JsonValueKind.String, listed[0].GetProperty("completed_at").ValueKind);
            Assert.Equal(2, listed[1].GetProperty("new_timeline_id").GetInt64());
            Assert.Equal(JsonValueKind.Null, listed[1].GetProperty("promote_requested_at").ValueKind);
        }
        finally
        {
            await DeleteAsync(connection, CancellationToken.None);
        }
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
