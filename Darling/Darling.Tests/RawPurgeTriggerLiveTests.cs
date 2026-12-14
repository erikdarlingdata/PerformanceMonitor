/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4299: end-to-end live pins for <see cref="DarlingWorker.TriggerRawPurgeCoreAsync"/> — the seam that
/// composes the coverage verdict, the repair epoch and <see cref="TimescaleSupport.HoleFreeThroughAsync"/>
/// into the decision to actually drop chunks off a raw hypertable. Every pin seeds
/// <c>collect.query_stats</c> across the drop range, refreshes (or deliberately withholds refreshing) its
/// successors, and reads <c>timescaledb_information.chunks</c> before and after the trigger to prove the
/// chunk count moves (or does not) exactly as the gate requires.
///
/// <para><b>#1776 own-store</b>: deliberately NOT <c>[Collection("live-postgres")]</c>. Goes through
/// <see cref="ScratchPostgres.CreateAsync"/> and never touches the shared database's tables.</para>
/// </summary>
public sealed class RawPurgeTriggerLiveTests
{
    private const string Raw = "query_stats";
    private const int SetupTimeoutSeconds = 60;

    private static async Task<(NpgsqlConnection Connection, ScratchPostgres Scratch)> OpenAsync()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #4299 trigger pins.");

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, default, emptyStore: true);
        NpgsqlConnection? connection = null;
        /* A skip (no TimescaleDB) or a failed setup throws before the caller owns the store, so the opener drops it
           here. Left alone it would survive to the process-exit drain, which the test runner waits only 10 s for. */
        try
        {
            /* Max Auto Prepare=0: RunRetentionPurgeJobSql is a multi-statement string (BEGIN; ...; COMMIT;) run
               through NpgsqlCommand, and this rig's connection reruns other multi-statement SQL enough times over
               its life that Npgsql's default auto-prepare threshold can trigger on it, which Npgsql rejects with
               42601 ("cannot insert multiple commands into a prepared statement") — a client-side caching
               artifact of this test's connection reuse, not a product behavior. */
            var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { MaxAutoPrepare = 0 }.ConnectionString;
            connection = new NpgsqlConnection(connectionString);
            await connection.OpenAsync();
            await PgMigrations.MigrateAsync(connection, default);

            var enabled = await TimescaleSupport.TryEnableAsync(connection, null, default);
            Assert.SkipWhen(!enabled, "The live #4299 trigger pins need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, default);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);

            await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                await stop.ExecuteNonQueryAsync();
            }

            return (connection, scratch);
        }
        catch
        {
            if (connection is not null)
            {
                await connection.DisposeAsync();
            }

            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task<long> ReadPostmasterEpochAsync(NpgsqlConnection connection)
    {
        await using var read = new NpgsqlCommand(TimescaleSupport.PostmasterStartEpochMicrosecondsSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        return (long)(await read.ExecuteScalarAsync())!;
    }

    private static async Task ArmRawJobAsync(NpgsqlConnection connection, string relation)
    {
        await using var arm = new NpgsqlCommand(
            $"SELECT add_retention_policy('collect.{relation}', drop_after => interval '4 days') AS job_id", connection) { CommandTimeout = SetupTimeoutSeconds };
        await arm.ExecuteScalarAsync();
    }

    /// <summary>Ten days back through one day back, one row per hour, so raw holds chunks both inside and
    /// outside the 4-day drop range and the interval-honest filter (<c>sample_interval_seconds IS DISTINCT
    /// FROM 0</c>) admits every one of them.</summary>
    private static async Task SeedRawAsync(NpgsqlConnection connection)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT
    -1,
    now() - (n || ' hours')::interval,
    1,
    'probe-trigger-pins',
    'ProbeDb',
    decode(md5('trigger-pins-' || n), 'hex'),
    decode(md5('trigger-pins-h-' || n), 'hex'),
    1, 1, 1, 30
FROM generate_series(24, 240) AS n", connection) { CommandTimeout = SetupTimeoutSeconds };
        await seed.ExecuteNonQueryAsync();
    }

    /// <summary>Refreshes both successor hourlies over <c>[from, to)</c>, widened one day EARLIER than
    /// <paramref name="from"/> — the trigger's own <c>dropFrom</c> is the OLDEST RAW CHUNK's
    /// <c>range_start</c>, which is day-aligned (<see cref="TimescaleSupport.ChunkIntervalDays"/>) and can
    /// fall hours before an hour-aligned <paramref name="from"/>, so a refresh window that starts exactly at
    /// <paramref name="from"/> leaves that gap unmaterialized — a real hole by the gate's own definition, but
    /// one this pin does not intend to create.</summary>
    private static async Task RefreshSuccessorsAsync(NpgsqlConnection connection, DateTime from, DateTime to, bool includeIoHourly = true)
    {
        async Task RefreshAsync(string view)
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection) { CommandTimeout = SetupTimeoutSeconds };
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(from.AddDays(-1), DateTimeKind.Unspecified));
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
            await refresh.ExecuteNonQueryAsync();
        }

        await RefreshAsync(TimescaleSupport.QueryStatsIntervalHourlyView);
        await RefreshAsync(TimescaleSupport.QueryStatsDbIntervalHourlyView);

        /* The io hourly reads query_stats directly and holds its purge like the interval hourlies. */
        if (includeIoHourly)
        {
            await RefreshAsync(TimescaleSupport.QueryStatsIoHourlyView);
        }

        /* query_stats_baseline is also a MaterializationHoleTarget over collect.query_stats (SourceTableFor),
           so the hole gate checks it too. */
        await RefreshAsync(TimescaleSupport.QueryStatsBaselineView);
    }

    private static async Task<long> ChunkCountAsync(NpgsqlConnection connection)
    {
        await using var read = new NpgsqlCommand(
            "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats'",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        return (long)(await read.ExecuteScalarAsync())!;
    }

    private static async Task<DateTime> ReadTimestampAsync(NpgsqlConnection connection, string sql)
    {
        await using var read = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        return (DateTime)(await read.ExecuteScalarAsync())!;
    }

    /// <summary>The distinct hours raw query_stats holds a row in.</summary>
    private static async Task<System.Collections.Generic.List<DateTime>> RawHoursAsync(NpgsqlConnection connection)
    {
        await using var read = new NpgsqlCommand(
            "SELECT DISTINCT date_trunc('hour', collection_time) FROM collect.query_stats ORDER BY 1", connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await read.ExecuteReaderAsync();
        var hours = new System.Collections.Generic.List<DateTime>();
        while (await reader.ReadAsync())
        {
            hours.Add(reader.GetDateTime(0));
        }

        return hours;
    }

    /// <summary>Whether the query io hourly or the frozen query interval hourly holds a bucket at <paramref name="hour"/>.</summary>
    private static async Task<bool> HeldByIoOrFrozenIntervalHourlyAsync(NpgsqlConnection connection, DateTime hour)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT EXISTS (SELECT 1 FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket = $1) " +
            $"OR EXISTS (SELECT 1 FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView} WHERE bucket = $1)", connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(DateTime.SpecifyKind(hour, DateTimeKind.Unspecified));
        return (bool)(await read.ExecuteScalarAsync())!;
    }

    private static async Task StampCurrentEpochAsync(NpgsqlConnection connection, string relation)
    {
        var epoch = await ReadPostmasterEpochAsync(connection);
        await using var stamp = new NpgsqlCommand(TimescaleSupport.RawRepairEpochStampSql(relation), connection) { CommandTimeout = SetupTimeoutSeconds };
        stamp.Parameters.AddWithValue(epoch);
        await stamp.ExecuteNonQueryAsync();
    }

    /// <summary>Covered, current epoch, no hole: the trigger drops query_stats's chunks older than the
    /// 4-day drop_after. RED on <c>d70358a5b</c> — <c>TriggerRawPurgeCoreAsync</c> did not exist to call.</summary>
    [Fact]
    public async Task Covered_CurrentEpoch_NoHole_ChunkCountDrops()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            /* Bucket-aligned (hour boundary), matching how the product's own dropFrom (the oldest chunk's
               range_start) and refresh_continuous_aggregate's own materialized buckets align — an unaligned
               window here would make the hole scan's generated series miss real materialized buckets and
               read a false hole that has nothing to do with the gate under test. */
            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo);

            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            Assert.True(periodic.Armed >= 1, "the seeded and fully-refreshed raw relation must read Covered this pass");

            await StampCurrentEpochAsync(connection, Raw);

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            var logger = new CapturingTestLogger();
            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, logger, default);

            var after = await ChunkCountAsync(connection);
            Assert.True(after < before, $"a Covered, current-epoch, hole-free purge must drop chunks (before={before}, after={after}); log: {logger.Joined}");

            /* #4299: the trigger records its outcome under the SAME relation name, and a successful
               run must be recorded "ran" with a positive elapsed time. */
            var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(rec);
            Assert.Equal("ran", rec!.Outcome);
            Assert.True(rec.ElapsedMs > 0, $"a successful purge must record a positive elapsed time, got {rec.ElapsedMs}");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>A store that took the io rollups holds raw hours the io views never saw (they are created WITH NO DATA
    /// and their refresh policy reaches back one day). The io hourlies hold the raw purge like the interval hourlies,
    /// so a purge over a range the io views only cover for the last day drops nothing and does not run, and once the
    /// io views are filled back over the range the same purge drops chunks and records "ran".</summary>
    [Fact]
    public async Task IoRollupsFilledOnlyForTheLastDay_HoldThePurge_UntilTheyAreFilledBack()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo, includeIoHourly: false);

            /* What the io views hold on an upgraded store: the policy's one-day window and nothing earlier. */
            foreach (var io in new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{io}'::regclass, $1::timestamp, $2::timestamp)", connection) { CommandTimeout = SetupTimeoutSeconds };
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(dropTo.AddDays(-1), DateTimeKind.Unspecified));
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(dropTo, DateTimeKind.Unspecified));
                await refresh.ExecuteNonQueryAsync();
            }

            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            await StampCurrentEpochAsync(connection, Raw);

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");
            var heldLogger = new CapturingTestLogger();
            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, heldLogger, default);

            Assert.Equal(before, await ChunkCountAsync(connection));
            var held = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(held);
            Assert.NotEqual("ran", held!.Outcome);

            /* The io views filled back over the whole range hold nothing, and the same purge drops chunks. */
            foreach (var io in new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{io}'::regclass, $1::timestamp, $2::timestamp)", connection) { CommandTimeout = SetupTimeoutSeconds };
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(dropFrom.AddDays(-1), DateTimeKind.Unspecified));
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(dropTo, DateTimeKind.Unspecified));
                await refresh.ExecuteNonQueryAsync();
            }

            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            await StampCurrentEpochAsync(connection, Raw);

            var logger = new CapturingTestLogger();
            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, logger, default);

            var after = await ChunkCountAsync(connection);
            Assert.True(after < before, $"io rollups filled back over the range must release the raw purge (before={before}, after={after}); log: {logger.Joined}");
            var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(rec);
            Assert.Equal("ran", rec!.Outcome);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>
    /// #10226, the purge floor on an upgraded store: the query io hourly starts after raw's oldest row and the frozen query interval hourly covers back
    /// to it. One hourly purge pass, in the worker's order (the seam repair, the periodic retention sweep, then the trigger), fills the io hourly down
    /// from its floor to raw's, because the io hourly's legacy is the frozen interval hourly it stands for, arms raw through the stitched slot, and drops
    /// raw's chunks past the drop horizon, raw's oldest hour among them. Every raw hour the purge dropped is held by the io hourly or the frozen interval
    /// hourly, and the hours inside the drop horizon stay. RED with the io pairs taken out of <c>LegacyOf</c>: the seam repair skips the io hourly, its
    /// plain slot reads Short, and the trigger records <c>not_covered</c>.
    /// </summary>
    [Fact]
    public async Task UpgradedStore_IoHourlyYoungerThanRaw_OnePurgePass_PurgesPastTheStitch_AndNothingTheUnionDoesNotHold()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);

            /* One admitted row every 12 hours, ten days back through one day back. The io hourly's leading gap below then holds 16 non-empty hours,
               inside one pass's repair cap for an hourly rollup (MaterializationHoleRepairCapBuckets, 24), so one pass fills it. */
            await using (var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT
    -1,
    now() - (n || ' hours')::interval,
    1,
    'probe-trigger-pins',
    'ProbeDb',
    decode(md5('stitch-pins-' || n), 'hex'),
    decode(md5('stitch-pins-h-' || n), 'hex'),
    1, 1, 1, 30
FROM generate_series(24, 240, 12) AS n", connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                await seed.ExecuteNonQueryAsync();
            }

            /* The frozen interval hourly, the db-grain successor and the baseline hold every raw hour; the io hourly holds only its policy's recent window. */
            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo, includeIoHourly: false);
            await using (var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}'::regclass, $1::timestamp, $2::timestamp)", connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(dropTo.AddDays(-2), DateTimeKind.Unspecified));
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(dropTo, DateTimeKind.Unspecified));
                await refresh.ExecuteNonQueryAsync();
            }

            var rawFloor = await ReadTimestampAsync(connection, "SELECT min(collection_time) FROM collect.query_stats");
            var rawFloorHour = TimescaleSupport.AlignDown(rawFloor, TimeSpan.FromHours(1));
            Assert.True(await ReadTimestampAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStatsIoHourlyView}") > rawFloor,
                "the io hourly must start after raw's oldest row, the upgraded store's shape, or this pin proves nothing");
            Assert.True(await ReadTimestampAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView}") <= rawFloorHour,
                "the frozen interval hourly must cover back to raw's oldest row");

            var hoursBefore = await RawHoursAsync(connection);
            var chunksBefore = await ChunkCountAsync(connection);
            Assert.True(chunksBefore > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            /* One hourly purge pass. The repair epoch is the start path's stamp, made the way the other pins make it. */
            var logger = new CapturingTestLogger();
            await TimescaleSupport.RepairMaterializationSeamsAsync(connection, logger, utcNow, default);
            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            await StampCurrentEpochAsync(connection, Raw);
            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, logger, default);

            var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(rec);
            Assert.True(rec!.Outcome == "ran", $"one purge pass must purge raw past the stitch, outcome {rec.Outcome}; log: {logger.Joined}");
            Assert.True(await ChunkCountAsync(connection) < chunksBefore, $"the purge must drop raw chunks; log: {logger.Joined}");

            var hoursAfter = await RawHoursAsync(connection);
            var dropped = hoursBefore.Except(hoursAfter).ToList();
            Assert.Contains(rawFloorHour, dropped);
            Assert.NotEmpty(hoursAfter);
            foreach (var hour in dropped)
            {
                Assert.True(await HeldByIoOrFrozenIntervalHourlyAsync(connection, hour), $"raw hour {hour:O} was purged, and neither the io hourly nor the frozen interval hourly holds it");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>Short (successors never refreshed, so the sweep holds rather than arms): the trigger's
    /// armed-read gate fails before it ever reaches the epoch or hole checks, and the chunk count is
    /// unchanged. RED on <c>d70358a5b</c> — no trigger to call.</summary>
    [Fact]
    public async Task Short_ChunkCountUnchanged()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            /* Deliberately skip the successor refresh, so the coverage sweep measures Short. */
            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            _ = periodic;

            await using (var armedRead = new NpgsqlCommand(TimescaleSupport.RawArmedStateSql(Raw), connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                var value = await armedRead.ExecuteScalarAsync();
                Assert.False(value is bool b && b, "an unrefreshed raw relation must read Short/Unknown, not Covered, or this pin proves nothing");
            }

            await StampCurrentEpochAsync(connection, Raw);

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, NullLogger.Instance, default);

            var after = await ChunkCountAsync(connection);
            Assert.Equal(before, after);

            /* #4299: Short — never covered, so the record is "not_covered". */
            var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(rec);
            Assert.Equal("not_covered", rec!.Outcome);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>Covered and hole-free, but the repair epoch is stale (stamped one microsecond behind the
    /// current postmaster start): the trigger's epoch gate fails, and the chunk count is unchanged. RED on
    /// <c>d70358a5b</c> — no trigger to call.</summary>
    [Fact]
    public async Task StaleEpoch_ChunkCountUnchanged()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo);

            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            Assert.True(periodic.Armed >= 1, "the seeded and fully-refreshed raw relation must read Covered this pass");

            var currentEpoch = await ReadPostmasterEpochAsync(connection);
            await using (var stamp = new NpgsqlCommand(TimescaleSupport.RawRepairEpochStampSql(Raw), connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                stamp.Parameters.AddWithValue(currentEpoch - 1);
                await stamp.ExecuteNonQueryAsync();
            }

            await using (var match = new NpgsqlCommand(TimescaleSupport.RawRepairEpochMatchesSql(Raw), connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                var result = await match.ExecuteScalarAsync();
                Assert.False(result is bool b && b, "a one-microsecond-stale epoch must read as no-match, or this pin proves nothing");
            }

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, NullLogger.Instance, default);

            var after = await ChunkCountAsync(connection);
            Assert.Equal(before, after);

            /* #4299: the epoch gate blocked the run, so the record is "epoch_stale". */
            var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(rec);
            Assert.Equal("epoch_stale", rec!.Outcome);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>Covered and current epoch, but a hole in the drop range: one bucket's rows are deleted from
    /// the hourly successor's materialization hypertable, inside the window the purge is about to drop. The
    /// hole gate fails, and the chunk count is unchanged. RED on <c>d70358a5b</c> — no trigger to call.</summary>
    [Fact]
    public async Task HoleInDropRange_ChunkCountUnchanged()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo);

            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            Assert.True(periodic.Armed >= 1, "the seeded and fully-refreshed raw relation must read Covered this pass");

            await StampCurrentEpochAsync(connection, Raw);

            /* Punch a hole: delete one hour's bucket, well inside the 4-day drop range, from the hourly
               successor's materialization hypertable directly — the same relation the product resolves via
               ResolveMaterializationAsync, so the deletion is invisible to the view but visible to the gate. */
            /* #10226: the hourly successor the hole gate scans is the io hourly. The interval hourly is frozen and is
               not a hole target. */
            var target = TimescaleSupport.MaterializationHoleTargets.Single(
                t => string.Equals(t.View, TimescaleSupport.QueryStatsIoHourlyView, StringComparison.Ordinal));
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, target.View, default);
            Assert.NotNull(materialization);

            var holeBucket = DateTime.SpecifyKind(utcNow.Date.AddDays(-6), DateTimeKind.Unspecified);
            await using (var punch = new NpgsqlCommand(
                $"DELETE FROM {materialization!.Value.Schema}.{materialization.Value.Name} WHERE bucket = $1", connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                punch.Parameters.AddWithValue(holeBucket);
                var deleted = await punch.ExecuteNonQueryAsync();
                Assert.True(deleted > 0, "the punched bucket must have held a row, or this pin proves nothing");
            }

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, NullLogger.Instance, default);

            var after = await ChunkCountAsync(connection);
            Assert.Equal(before, after);

            /* #4299: the hole gate blocked the run, so the record is "hole". */
            var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(rec);
            Assert.Equal("hole", rec!.Outcome);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>A hole only the io hourly has: every rollup is refreshed over the whole range, then one bucket is
    /// deleted from the io hourly's materialization, inside the window the purge is about to drop. The interval
    /// hourly still holds that hour, so a reader that names the io hourly on its floor and ceiling alone would
    /// drop the hour. The hole gate holds the purge (chunk count unchanged, outcome "hole"), the repair walk
    /// fills the io hourly's bucket, and the next purge runs. RED with the io hourlies back on
    /// <c>RawPurgeUngatedRollups</c>: the gate skips them and the first purge drops the chunks.</summary>
    [Fact]
    public async Task AnIoOnlyHoleMidWindow_HoldsThePurge_AndTheRepairWalkFillsIt()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo);

            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            Assert.True(periodic.Armed >= 1, "the seeded and fully-refreshed raw relation must read Covered this pass");
            await StampCurrentEpochAsync(connection, Raw);

            var ioTarget = TimescaleSupport.MaterializationHoleTargets.Single(
                t => string.Equals(t.View, TimescaleSupport.QueryStatsIoHourlyView, StringComparison.Ordinal));
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, ioTarget.View, default);
            Assert.NotNull(materialization);
            var holeBucket = DateTime.SpecifyKind(utcNow.Date.AddDays(-6), DateTimeKind.Unspecified);

            async Task<long> IoRowsAtHoleAsync()
            {
                await using var count = new NpgsqlCommand(
                    $"SELECT count(*) FROM {materialization!.Value.Schema}.{materialization.Value.Name} WHERE bucket = $1", connection) { CommandTimeout = SetupTimeoutSeconds };
                count.Parameters.AddWithValue(holeBucket);
                return (long)(await count.ExecuteScalarAsync())!;
            }

            Assert.True(await IoRowsAtHoleAsync() > 0, "the io hourly must hold the bucket before it is punched, or this pin proves nothing");
            await using (var punch = new NpgsqlCommand(
                $"DELETE FROM {materialization!.Value.Schema}.{materialization.Value.Name} WHERE bucket = $1", connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                punch.Parameters.AddWithValue(holeBucket);
                Assert.True(await punch.ExecuteNonQueryAsync() > 0);
            }

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, NullLogger.Instance, default);

            Assert.Equal(before, await ChunkCountAsync(connection));
            var held = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(held);
            Assert.Equal("hole", held!.Outcome);

            var repair = await TimescaleSupport.RepairMaterializationHolesAsync(connection, NullLogger.Instance, utcNow, default);
            Assert.True(repair.BucketsRepaired >= 1, $"the repair walk must close the io-only hole (found {repair.BucketsFound}, repaired {repair.BucketsRepaired})");
            Assert.True(await IoRowsAtHoleAsync() > 0, "the repair walk must have rebuilt the io hourly's bucket");

            await StampCurrentEpochAsync(connection, Raw);
            var logger = new CapturingTestLogger();
            await DarlingWorker.TriggerRawPurgeCoreAsync(connection, logger, default);

            var after = await ChunkCountAsync(connection);
            Assert.True(after < before, $"a repaired io hourly must release the raw purge (before={before}, after={after}); log: {logger.Joined}");
            var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.NotNull(rec);
            Assert.Equal("ran", rec!.Outcome);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>The Startup sweep pass itself never purges, regardless of coverage or epoch — the trigger is
    /// Periodic-only by construction, so only <see cref="DarlingWorker.TriggerRawPurgeCoreAsync"/> can drop
    /// chunks, and this pin proves calling the Startup sweep alone (without the trigger) leaves the chunk
    /// count unchanged even when every other gate would pass. RED on <c>d70358a5b</c> in the trivial sense
    /// that the sweep-alone behavior it pins was already true; the pin exists so this file's suite states the
    /// construction explicitly, not implicitly by omission.</summary>
    [Fact]
    public async Task StartupPassAlone_NeverPurges_ChunkCountUnchanged()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo);

            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            Assert.True(periodic.Armed >= 1, "the seeded and fully-refreshed raw relation must read Covered this pass");

            await StampCurrentEpochAsync(connection, Raw);

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            /* Run the Startup pass — NOT the trigger — even though every gate the trigger checks (Covered,
               current epoch, no hole) would pass right now. */
            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Startup, default);

            var after = await ChunkCountAsync(connection);
            Assert.Equal(before, after);

            /* #4299: the trigger itself is never called on this path, so no record exists at all. */
            var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
            Assert.Null(rec);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>#4299: stale <c>darling_armed = true</c> from an EARLIER pass, coverage measured
    /// UNKNOWN this pass (a coverage relation renamed underneath the probe, so it throws and
    /// <c>MeasureRetentionCoverageAsync</c> catches it as Unknown). The trigger must not purge on the stale
    /// standing value — it re-measures fresh via <see cref="TimescaleSupport.IsRawTierDropSafeAsync"/> and
    /// that call answers false for both Short and Unknown. RED on <c>1cd544d13</c>: the old trigger read
    /// <c>darling_armed</c> straight off the config the sweep just wrote and dropped chunks even though this
    /// pass's OWN measurement could not confirm coverage.</summary>
    [Fact]
    public async Task StaleArmedTrue_CoverageUnknownThisPass_NoDropAndNotCovered()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo);

            /* State (a): Covered this pass, current epoch, no hole — the sweep arms and writes
               darling_armed = true. */
            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            Assert.True(periodic.Armed >= 1, "the seeded and fully-refreshed raw relation must read Covered this pass");
            await StampCurrentEpochAsync(connection, Raw);

            await using (var armedRead = new NpgsqlCommand(TimescaleSupport.RawArmedStateSql(Raw), connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                var value = await armedRead.ExecuteScalarAsync();
                Assert.True(value is bool b && b, "the sweep must have left darling_armed = true, or this pin proves nothing");
            }

            /* Now make coverage UNKNOWN for THIS pass without touching darling_armed: rename the
               query_stats_io_hourly successor CAGG's view (the slot the gate names, #10226) out from under the
               coverage probe, the same shape FrozenRollupLiveTests uses to force MeasureRetentionCoverageAsync's
               catch branch. */
            await using (var rename = new NpgsqlCommand(
                $"ALTER MATERIALIZED VIEW collect.{TimescaleSupport.QueryStatsIoHourlyView} RENAME TO pin_h1_renamed_away", connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                await rename.ExecuteNonQueryAsync();
            }

            Assert.False(
                await TimescaleSupport.IsRawTierDropSafeAsync(connection, Raw, default),
                "a fresh measurement with the successor renamed away must read Unknown, not Covered, or this pin proves nothing");

            await using (var armedStillTrue = new NpgsqlCommand(TimescaleSupport.RawArmedStateSql(Raw), connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                var value = await armedStillTrue.ExecuteScalarAsync();
                Assert.True(value is bool b && b, "darling_armed is the sweep's own standing verdict and must stay stale/unchanged on Unknown, or this pin is not testing a stale-armed state");
            }

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            var logger = new CapturingTestLogger();
            try
            {
                await DarlingWorker.TriggerRawPurgeCoreAsync(connection, logger, default);

                var after = await ChunkCountAsync(connection);
                Assert.Equal(before, after);

                var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
                Assert.NotNull(rec);
                Assert.Equal("not_covered", rec!.Outcome);
            }
            finally
            {
                await using var restore = new NpgsqlCommand(
                    $"ALTER MATERIALIZED VIEW collect.pin_h1_renamed_away RENAME TO {TimescaleSupport.QueryStatsIoHourlyView}", connection) { CommandTimeout = SetupTimeoutSeconds };
                await restore.ExecuteNonQueryAsync();
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>#4299: state (a) (Covered, current epoch, no hole), but the hole check's own successor
    /// cannot be resolved this pass — <see cref="TimescaleSupport.ResolveMaterializationAsync"/> returns null
    /// because the successor CAGG's view was renamed away, standing in for a successor mid-rebuild. An
    /// unresolvable successor must NOT read as hole-free: the trigger blocks the purge and records
    /// <c>gate_unknown</c>. RED on <c>1cd544d13</c>: the old trigger's <c>if (materialization is null)
    /// continue;</c> skipped the target entirely, so with only one MaterializationHoleTarget left resolvable
    /// for query_stats (query_stats_baseline) the loop found nothing to call NOT hole-free, and dropped
    /// chunks.</summary>
    [Fact]
    public async Task Covered_CurrentEpoch_UnresolvableSuccessor_NoDropAndGateUnknown()
    {
        var (connection, scratch) = await OpenAsync();
        var bodySucceeded = false;
        try
        {
            await ArmRawJobAsync(connection, Raw);
            await SeedRawAsync(connection);

            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connection, dropFrom, dropTo);

            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            Assert.True(periodic.Armed >= 1, "the seeded and fully-refreshed raw relation must read Covered this pass");

            await StampCurrentEpochAsync(connection, Raw);

            /* Make the hole check's own successor unresolvable: rename query_stats_baseline's CAGG view out
               from under ResolveMaterializationAsync, standing in for a successor mid-rebuild.
               query_stats_baseline is a MaterializationHoleTarget for query_stats but is NOT one of
               RawTierCoverage's named coverage relations, so this rename leaves IsRawTierDropSafeAsync's
               Covered verdict untouched — this pin isolates the hole-check's own resolve failure from the
               coverage gate above it, which the previous test already covers separately. */
            await using (var rename = new NpgsqlCommand(
                $"ALTER MATERIALIZED VIEW collect.{TimescaleSupport.QueryStatsBaselineView} RENAME TO pin_h1b_renamed_away", connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                await rename.ExecuteNonQueryAsync();
            }

            Assert.Null(
                await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.QueryStatsBaselineView, default));

            Assert.True(
                await TimescaleSupport.IsRawTierDropSafeAsync(connection, Raw, default),
                "query_stats_baseline is not one of RawTierCoverage's coverage relations, so coverage itself must still read Covered here, or this pin is not isolating the hole-check's own resolve failure");

            var before = await ChunkCountAsync(connection);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            var logger = new CapturingTestLogger();
            try
            {
                await DarlingWorker.TriggerRawPurgeCoreAsync(connection, logger, default);

                var after = await ChunkCountAsync(connection);
                Assert.Equal(before, after);

                var rec = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, Raw, null, default);
                Assert.NotNull(rec);
                Assert.Equal("gate_unknown", rec!.Outcome);
            }
            finally
            {
                await using var restore = new NpgsqlCommand(
                    $"ALTER MATERIALIZED VIEW collect.pin_h1b_renamed_away RENAME TO {TimescaleSupport.QueryStatsBaselineView}", connection) { CommandTimeout = SetupTimeoutSeconds };
                await restore.ExecuteNonQueryAsync();
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>#4299/#4391 (two-service pin): two INDEPENDENT <see cref="NpgsqlDataSource"/>s against the
    /// SAME scratch store, standing in for two service processes. Service A stamps the current postmaster
    /// epoch; Service B's own relaunch-decision read (<see cref="DarlingWorker.ShouldLaunchMaterializationHoleRepair"/>,
    /// fed by a fresh <see cref="TimescaleSupport.RawRepairEpochMatchesSql"/> read on B's OWN connection) must
    /// see the stamp A wrote and answer "don't launch" — the store-side guard
    /// (<see cref="TimescaleSupport.RawRepairEpochStampSql"/>'s <c>IS DISTINCT FROM</c>) is what stops a SECOND
    /// SERVICE from repeating A's repair, independent of either process's own in-memory flag. B then re-stamping
    /// the identical value touches 0 rows (the same guard, proven from the write side).
    ///
    /// <para>Nothing in <see cref="DarlingWorker.TriggerRawPurgeCoreAsync"/> stops a second service from
    /// calling it after the first: the repair-epoch guard checked inside it governs the same relaunch
    /// decision as above, not a second purge call, and it still reads as current for B. So A and B both call
    /// it in turn on state (a): A's call drops the chunks past the drop range, and B's later call — same
    /// relation, nothing left in that range — is a harmless no-op that drops nothing further. This pin states
    /// that specifically, rather than claiming the purge itself is gated to run once: it asserts B's OWN
    /// recorded outcome (<see cref="TimescaleSupport.ReadRawLastPurgeStateAsync"/>) is a fresh <c>ran</c> pass
    /// — the underlying <c>CALL run_job</c> succeeds even with nothing left in range to drop — timestamped
    /// after A's, not merely that the chunk count held steady (which it would even if B had never run at
    /// all).</para>
    ///
    /// RED on <c>d70358a5b</c>: neither <c>TriggerRawPurgeCoreAsync</c> nor
    /// <c>ShouldLaunchMaterializationHoleRepair</c> existed to call.</summary>
    [Fact]
    public async Task TwoServices_RelaunchGuardHolds_SecondServicePurgeDropsNothing()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #4299 two-service pin.");

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, default, emptyStore: true);
        var bodySucceeded = false;

        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { MaxAutoPrepare = 0 }.ConnectionString;

        await using var serviceA = NpgsqlDataSource.Create(connectionString);
        await using var serviceB = NpgsqlDataSource.Create(connectionString);

        try
        {
            await using var connectionA = await serviceA.OpenConnectionAsync();
            await PgMigrations.MigrateAsync(connectionA, default);

            var enabled = await TimescaleSupport.TryEnableAsync(connectionA, null, default);
            Assert.SkipWhen(!enabled, "The live #4299 two-service pin needs TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connectionA, null, default);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connectionA, null, default);

            await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connectionA) { CommandTimeout = SetupTimeoutSeconds })
            {
                await stop.ExecuteNonQueryAsync();
            }

            await using var connectionB = await serviceB.OpenConnectionAsync();

            await ArmRawJobAsync(connectionA, Raw);
            await SeedRawAsync(connectionA);

            var utcNow = DateTime.UtcNow;
            var dropFrom = TimescaleSupport.AlignDown(utcNow.AddDays(-11), TimeSpan.FromHours(1));
            var dropTo = TimescaleSupport.AlignDown(utcNow, TimeSpan.FromHours(1));
            await RefreshSuccessorsAsync(connectionA, dropFrom, dropTo);

            var periodic = await TimescaleSupport.EnsureRetentionPoliciesAsync(connectionA, null, TimescaleSupport.RetentionSweepPass.Periodic, default);
            Assert.True(periodic.Armed >= 1, "the seeded and fully-refreshed raw relation must read Covered this pass");

            /* Service A stamps the epoch. */
            await StampCurrentEpochAsync(connectionA, Raw);

            /* Service B's relaunch decision, on B's OWN connection: the epoch B reads must match (A's stamp
               is visible across the two independent connections/data sources against the same store), so the
               pure decision method must answer "don't launch" regardless of B's own in-memory flag state. */
            bool epochCurrentForB;
            await using (var epochCheck = new NpgsqlCommand(TimescaleSupport.RawRepairEpochMatchesSql(Raw), connectionB) { CommandTimeout = SetupTimeoutSeconds })
            {
                var value = await epochCheck.ExecuteScalarAsync();
                epochCurrentForB = value is bool b && b;
            }
            Assert.True(epochCurrentForB, "Service B must see Service A's epoch stamp as current, or this pin proves nothing");

            Assert.False(
                DarlingWorker.ShouldLaunchMaterializationHoleRepair(repairRunningInThisProcess: false, epochCurrentInStore: epochCurrentForB),
                "Service B must NOT decide to launch a repair when the store's epoch stamp already matches the current postmaster start");

            /* Service B re-stamping the SAME value touches 0 rows (the store-side IS DISTINCT FROM guard). */
            /* RawRepairEpochStampSql is a SELECT (its IS DISTINCT FROM guard lives in the WHERE clause), so
               ExecuteNonQueryAsync's RecordsAffected is always -1 for it — the row count that matters here is
               how many rows the SELECT itself returned, read the same way StampCurrentEpochAsync's own SELECT
               is consumed. Zero rows returned means the guard's IS DISTINCT FROM excluded every job row, which
               is exactly the "already stamped this value" no-op the guard exists for. */
            var epoch = await ReadPostmasterEpochAsync(connectionB);
            var restampRowsReturned = 0;
            await using (var restamp = new NpgsqlCommand(TimescaleSupport.RawRepairEpochStampSql(Raw), connectionB) { CommandTimeout = SetupTimeoutSeconds })
            {
                restamp.Parameters.AddWithValue(epoch);
                await using var reader = await restamp.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    restampRowsReturned++;
                }
            }
            Assert.Equal(0, restampRowsReturned);

            /* Then the purge: A and B both call TriggerRawPurgeCoreAsync in turn on state (a). */
            var before = await ChunkCountAsync(connectionA);
            Assert.True(before > 0, "the seed must have produced at least one raw chunk, or this pin proves nothing");

            var loggerA = new CapturingTestLogger();
            await DarlingWorker.TriggerRawPurgeCoreAsync(connectionA, loggerA, default);

            var afterA = await ChunkCountAsync(connectionA);
            Assert.True(afterA < before, $"Service A's purge call must drop chunks (before={before}, after={afterA}); log: {loggerA.Joined}");

            var (stateAfterA, recordAfterA) = await TimescaleSupport.ReadRawLastPurgeStateAsync(connectionA, Raw, NullLogger.Instance, default);
            Assert.Equal(TimescaleSupport.RawLastPurgeReadState.Present, stateAfterA);
            Assert.Equal("ran", recordAfterA!.Outcome);

            var loggerB = new CapturingTestLogger();
            await DarlingWorker.TriggerRawPurgeCoreAsync(connectionB, loggerB, default);

            /* Nothing stops B's own trigger call from running: it is B's OUTCOME, not the chunk count, that
               proves it ran and found nothing left to drop — the chunk count alone would hold steady even if
               B had never called TriggerRawPurgeCoreAsync at all, which is exactly what made the old assertion
               here prove nothing (#4391). */
            var afterB = await ChunkCountAsync(connectionA);
            Assert.Equal(afterA, afterB);

            var (stateAfterB, recordAfterB) = await TimescaleSupport.ReadRawLastPurgeStateAsync(connectionA, Raw, NullLogger.Instance, default);
            Assert.Equal(TimescaleSupport.RawLastPurgeReadState.Present, stateAfterB);
            Assert.Equal("ran", recordAfterB!.Outcome);
            Assert.True(recordAfterB.At > recordAfterA.At,
                $"Service B's own recorded pass must postdate Service A's (A={recordAfterA.At:O}, B={recordAfterB.At:O}), or this pin does not prove B actually ran");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);
                await batch.RemoveRetentionPolicyAsync(Raw, cleanupCt);
            });
            await scratch.DisposeAsync();
        }
    }
}
