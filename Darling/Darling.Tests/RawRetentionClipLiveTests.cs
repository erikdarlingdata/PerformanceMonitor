/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11406 on the real store (gated, DARLING_TEST_PG): raw query stats are kept for fewer days than wait stats. Seven days of wait stats and
/// three days of query stats over a 168 hour window must say the query families cover about 72 hours, and QUERY_SPILLS must divide its
/// pages by those hours instead of by the wait coverage. Lite's <c>RawRetentionClipTests</c> is the twin.
/// </summary>
[Collection("live-postgres")]
public sealed class RawRetentionClipLiveTests
{
    private const int TestServerId = -1140601;
    private const string TestServerName = "RawRetentionClipSrv";

    [Fact]
    public async Task ThreeDaysOfQueryStats_OverAWeekWindow_NamesTheFamiliesAndDividesSpillsBySeventyTwoHours()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the raw retention live test.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        /* One connection from the migration through the seed: the migration sets the database's search path, which a pooled connection opened before it does not have. */
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        try
        {
            /* Whole-minute bounds so the PG microsecond comparisons are exact. */
            var windowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-168);
            const long perSnapshot = 100;
            var snapshots = 0;

            {
                await RegisterServerAsync(connection, ct);

                /* Seven days of wait stats, a delta every fifteen minutes from the window start to its end. */
                await using (var waits = new NpgsqlCommand(@"
INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
SELECT row_number() OVER () + $4, t, $1, $2, 'PAGEIOLATCH_SH', 10, 1000, 0
FROM generate_series($3::timestamp, $5::timestamp, interval '15 minutes') AS t", connection))
                {
                    waits.Parameters.AddWithValue(TestServerId);
                    waits.Parameters.AddWithValue(TestServerName);
                    waits.Parameters.AddWithValue(windowStart);
                    waits.Parameters.AddWithValue(CollectionIdGenerator.Next());
                    waits.Parameters.AddWithValue(windowEnd);
                    await waits.ExecuteNonQueryAsync(ct);
                }

                /* Three days of query stats: one spilling snapshot an hour for the last 72 hours, the oldest exactly 72 hours back. */
                for (var hours = 72; hours >= 1; hours--)
                {
                    await SeedQueryStatsAsync(connection, windowEnd.AddHours(-hours), perSnapshot, $"0xCLIP{hours:D2}", ct);
                    snapshots++;
                }
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);

            var context = new AnalysisContext
            {
                ServerId = TestServerId,
                ServerName = TestServerName,
                TimeRangeStart = windowStart,
                TimeRangeEnd = windowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };
            var facts = await new PgFactCollector(postgres).CollectFactsAsync(context);

            var clips = RawDataClips.For(context);
            var clip = Assert.Single(clips, c => c.Table == "query_stats");
            Assert.Equal(["query_stats", "bad_actor", "parameter_sensitivity", "plan_advisory"], clip.Families);
            Assert.InRange(clip.HoursCovered, 71.9, 72.1);

            var spills = Assert.Single(facts, f => f.Key == "QUERY_SPILLS");
            Assert.Equal((double)(snapshots * perSnapshot), spills.Metadata["total_spills"]);
            var observedHours = spills.Metadata["period_duration_ms"] * spills.Metadata["coverage_fraction"] / 3_600_000.0;
            Assert.InRange(observedHours, 71.9, 72.1);
            Assert.InRange(spills.Value / observedHours, snapshots * perSnapshot / 72.1, snapshots * perSnapshot / 71.9);

            /* The reply: the caveat and the structured block both name the families and the hours. The tool's window ends at now, a minute
               past windowEnd, so the hours are a hair over 72. */
            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            var payload = await DarlingMcpTools.GetAnalysisFacts(service, postgres, TestServerName, 168, cancellationToken: ct);
            using var doc = JsonDocument.Parse(payload);
            var root = doc.RootElement;
            var caveat = root.GetProperty("caveat").GetString();
            Assert.Contains("bad_actor", caveat);
            Assert.Contains("parameter_sensitivity", caveat);
            var block = Assert.Single(root.GetProperty("raw_data_coverage").EnumerateArray());
            Assert.Equal("query_stats", block.GetProperty("table").GetString());
            Assert.InRange(block.GetProperty("hours_covered").GetDouble(), 71.9, 73.1);
            Assert.Equal(168.0, block.GetProperty("window_hours").GetDouble(), precision: 1);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task RegisterServerAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 16, $3, $3)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = 16;", connection);
        command.Parameters.AddWithValue(TestServerId);
        command.Parameters.AddWithValue(TestServerName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedQueryStatsAsync(NpgsqlConnection c, DateTime at, long spills, string queryHash, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     sql_handle, plan_handle, query_text, delta_execution_count, delta_worker_time, delta_elapsed_time,
     delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows, delta_spills,
     min_dop, max_dop, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time)
VALUES
    ($1,$2,$3,$4,'RetentionDb',$5,$6,$7,$8,'SELECT 1',10,10000,20000,500,0,5,100,$9,1,1,800,1500,1600,3000)", c);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(TestServerId);
        command.Parameters.AddWithValue(TestServerName);
        command.Parameters.AddWithValue(queryHash);
        command.Parameters.AddWithValue(queryHash + "PLAN");
        command.Parameters.AddWithValue(queryHash + "SQLH");
        command.Parameters.AddWithValue(queryHash + "PLANH");
        command.Parameters.AddWithValue(spills);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"DELETE FROM collect.query_stats WHERE server_id = {TestServerId}; " +
            $"DELETE FROM wait_stats WHERE server_id = {TestServerId}; " +
            $"DELETE FROM servers WHERE server_id = {TestServerId};", connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
