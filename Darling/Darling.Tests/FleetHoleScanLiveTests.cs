/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another
   database; the scratch store goes with the test. */

/// <summary>
/// #11213: the store-wide hole check a fleet read makes (<see cref="TimescaleSupport.RollupHoleFreeAsync"/>) finds the buckets the
/// repair's own scan finds, and does not read the raw source for a bucket the rollup holds. The repair keeps
/// <see cref="TimescaleSupport.MaterializationHoleScanSql"/>, which is the oracle here: its text is unchanged by #11213.
/// </summary>
[Collection("live-postgres")]
public sealed class FleetHoleScanLiveTests
{
    private const int FirstServer = -112130;
    private const string IoView = TimescaleSupport.QueryStatsIoHourlyView;

    [Fact]
    public async Task TheFleetScan_FindsExactlyTheRepairScansBuckets_AgainstDevPostgres()
    {
        await WithStoreAsync(async (scratch, connection, ct) =>
        {
            var target = TimescaleSupport.MaterializationHoleTargets.Single(t => t.View == IoView);
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, IoView, ct);
            Assert.NotNull(materialization);
            var h0 = LiveClock.Now().Date.AddDays(-3);
            DateTime H(int n) => h0.AddHours(n);

            /* Three servers collect hours 0-47 except hour 20 (nothing collected by anyone: no source row, so no hole). Server 0 alone
               collects hour 30 and 31 and the others nothing there. */
            await RegisterServersAsync(connection, 3, ct);
            for (var s = 0; s < 3; s++)
            {
                await PlantAsync(connection, h0, Enumerable.Range(0, 48).Where(h => h != 20 && (s == 0 || h is not (30 or 31))).ToArray(), FirstServer - s, 6, ct);
            }

            await RefreshAsync(connection, h0, H(48), ct);

            /* H5: every server's rollup row gone while the source holds rows, a hole. H10: one server's rollup row gone, the other two
               still there, so the bucket has a rollup row and is no hole. H30: only server 0 has source rows and its rollup row is
               gone, a bucket only the source holds. H31 keeps its rollup row, so the source is never asked. */
            await DeleteRollupAsync(connection, materialization.Value, new[] { H(5) }, null, ct);
            await DeleteRollupAsync(connection, materialization.Value, new[] { H(10) }, FirstServer, ct);
            await DeleteRollupAsync(connection, materialization.Value, new[] { H(30) }, null, ct);

            var repair = await ScanAsync(connection, TimescaleSupport.MaterializationHoleScanSql(target, materialization.Value), h0, H(47), target.BucketWidth, ct);
            var fleet = await ScanAsync(connection, TimescaleSupport.FleetMaterializationHoleScanSql(target, materialization.Value), h0, H(47), target.BucketWidth, ct);

            Assert.Equal(new[] { H(5), H(30) }, repair);
            Assert.Equal(repair, fleet);
        });
    }

    [Fact]
    public async Task TheFleetRoute_ReadsAHoleAsNotHoleFree_AndAClosedStoreAsHoleFree_AgainstDevPostgres()
    {
        await WithStoreAsync(async (scratch, connection, ct) =>
        {
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, IoView, ct);
            Assert.NotNull(materialization);
            var h0 = LiveClock.Now().Date.AddDays(-3);
            DateTime H(int n) => h0.AddHours(n);

            await RegisterServersAsync(connection, 3, ct);
            for (var s = 0; s < 3; s++)
            {
                await PlantAsync(connection, h0, Enumerable.Range(0, 24).Where(h => h != 7).ToArray(), FirstServer - s, 6, ct);
            }

            await RefreshAsync(connection, h0, H(24), ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

            Assert.True(await TimescaleSupport.RollupHoleFreeAsync(dataSource, IoView, h0, H(24), fromRawFloor: false, ct));

            await DeleteRollupAsync(connection, materialization.Value, new[] { H(12) }, null, ct);
            Assert.False(await TimescaleSupport.RollupHoleFreeAsync(dataSource, IoView, h0, H(24), fromRawFloor: false, ct));
            /* The hole is outside this range, which the check does not read. */
            Assert.True(await TimescaleSupport.RollupHoleFreeAsync(dataSource, IoView, h0, H(12), fromRawFloor: false, ct));
        });
    }

    /// <summary>
    /// The plan, not the text: with a rollup that holds every bucket the source is not read at all, and the source probes a bucket the rollup
    /// lacks runs bound to a server, one range of the source's <c>(server_id, collection_time)</c> index. The repair's text probes the source
    /// first and with no server, which on an uncompressed chunk reads the index entries of every server in the hour for each bucket.
    /// </summary>
    [Fact]
    public async Task TheFleetScan_DoesNotReadTheSourceForABucketTheRollupHolds_AndBindsItsSourceProbeToAServer_AgainstDevPostgres()
    {
        await WithStoreAsync(async (scratch, connection, ct) =>
        {
            var target = TimescaleSupport.MaterializationHoleTargets.Single(t => t.View == IoView);
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, IoView, ct);
            Assert.NotNull(materialization);
            var h0 = LiveClock.Now().Date.AddDays(-3);
            DateTime H(int n) => h0.AddHours(n);

            await RegisterServersAsync(connection, 22, ct);
            for (var s = 0; s < 22; s++)
            {
                await PlantAsync(connection, h0, Enumerable.Range(0, 24).ToArray(), FirstServer - s, 12, ct);
            }

            await RefreshAsync(connection, h0, H(24), ct);
            var sql = TimescaleSupport.FleetMaterializationHoleScanSql(target, materialization.Value);

            var healthy = await ExecutedSourceScansAsync(connection, sql, h0, H(23), target.BucketWidth, ct);
            Assert.Empty(healthy);

            await DeleteRollupAsync(connection, materialization.Value, new[] { H(9) }, null, ct);
            var withHole = await ExecutedSourceScansAsync(connection, sql, h0, H(23), target.BucketWidth, ct);
            Assert.NotEmpty(withHole);
            Assert.All(withHole, scan => Assert.Contains("server_id", scan, StringComparison.Ordinal));
        });
    }

    [Fact]
    public async Task TEMP_Measure()
    {
        await WithStoreAsync(async (scratch, connection, ct) =>
        {
            var target = TimescaleSupport.MaterializationHoleTargets.Single(t => t.View == IoView);
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, IoView, ct);
            var h0 = LiveClock.Now().Date.AddDays(-3);
            DateTime H(int n) => h0.AddHours(n);
            await RegisterServersAsync(connection, 24, ct);
            for (var s = 0; s < 24; s++)
            {
                await PlantAsync(connection, h0, Enumerable.Range(0, 96).ToArray(), FirstServer - s, 100, ct);
            }

            await RefreshAsync(connection, h0, H(96), ct);
            Assert.NotNull(materialization);
            await DeleteRollupAsync(connection, materialization.Value, new[] { H(9), H(70) }, null, ct);
            await using (var c = new NpgsqlCommand($"SELECT count(compress_chunk(c, true)) FROM show_chunks('\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"'::regclass) AS c", connection))
            {
                await c.ExecuteScalarAsync(ct);
            }

            await using (var a = new NpgsqlCommand($"ANALYZE \"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"; ANALYZE collect.query_stats;", connection))
            {
                await a.ExecuteNonQueryAsync(ct);
            }

            var report = new List<string>();
            foreach (var (name, sql, server) in new[]
            {
                ("old-store-wide", TimescaleSupport.MaterializationHoleScanSql(target, materialization.Value), false),
                ("new-store-wide", TimescaleSupport.FleetMaterializationHoleScanSql(target, materialization.Value), false),
                ("server-bound", TimescaleSupport.ServerMaterializationHoleScanSql(target, materialization.Value), true),
            })
            {
                for (var run = 0; run < 2; run++)
                {
                    await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, connection);
                    explain.Parameters.AddWithValue(h0);
                    explain.Parameters.AddWithValue(H(95));
                    explain.Parameters.AddWithValue(target.BucketWidth);
                    if (server) explain.Parameters.Add(new NpgsqlParameter<int> { TypedValue = FirstServer });
                    var json = (string)(await explain.ExecuteScalarAsync(ct))!;
                    using var plan = JsonDocument.Parse(json);
                    var root = plan.RootElement[0].GetProperty("Plan");
                    var nodes = Walk(root).Where(n => n.TryGetProperty("Relation Name", out var r) && r.GetString()!.StartsWith("_hyper_", StringComparison.Ordinal)
                        && n.TryGetProperty("Actual Loops", out var l) && l.GetInt32() > 0)
                        .Select(n => (n.GetProperty("Alias").GetString()![0] + " " + n.GetProperty("Node Type").GetString() + " " + (n.TryGetProperty("Index Name", out var ix) ? ix.GetString()!.Substring(ix.GetString()!.IndexOf("chunk_", StringComparison.Ordinal) + 6) : "")))
                        .GroupBy(x => x).Select(g => g.Key + " x" + g.Count());
                    report.Add($"{name} run{run}: hit={root.GetProperty("Shared Hit Blocks").GetInt64()} read={root.GetProperty("Shared Read Blocks").GetInt64()} exec={plan.RootElement[0].GetProperty("Execution Time").GetDouble()}ms nodes=[{string.Join("; ", nodes)}]");
                }
            }

            var oldSrc = await ExecutedSourceScansAsync(connection, TimescaleSupport.MaterializationHoleScanSql(target, materialization.Value), h0, H(95), target.BucketWidth, ct);
            report.Add("old-sql source scans ran: " + oldSrc.Count + " sample " + (oldSrc.Count > 0 ? oldSrc[0] : ""));
            Assert.Fail("MEASURE " + string.Join(" || ", report));
        });
    }

    /* ───────────────────────────── helpers ───────────────────────────── */

    private static async Task RegisterServersAsync(NpgsqlConnection connection, int count, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
SELECT $1 - g, 'fleet-hole-11213-' || g, 'fleet-hole-11213-' || g, TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC'
FROM generate_series(0, $2 - 1) AS g", connection);
        insert.Parameters.AddWithValue(FirstServer);
        insert.Parameters.AddWithValue(count);
        await insert.ExecuteNonQueryAsync(ct);
    }

    /// <summary><paramref name="perHour"/> collections an hour, two hashes alternating, for one server in each listed hour.</summary>
    private static async Task PlantAsync(NpgsqlConnection connection, DateTime h0, int[] hours, int serverId, int perHour, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT h * 1000 + g, $1 + make_interval(hours => h) + make_interval(secs => g * (3000 / $4)), $2, 'fleet-hole-11213', 'FleetDb', '0xHASH' || (g % 2), '0xHANDLE' || (g % 2), 1000, 1000, 10, 1200
FROM unnest($3::int[]) AS h, generate_series(1, $4) AS g", connection);
        insert.Parameters.AddWithValue(h0);
        insert.Parameters.AddWithValue(serverId);
        insert.Parameters.AddWithValue(hours);
        insert.Parameters.AddWithValue(perHour);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{IoView}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Deletes the rollup's rows for the buckets, for every server or for one.</summary>
    private static async Task DeleteRollupAsync(
        NpgsqlConnection connection, (string Schema, string Name) materialization, DateTime[] buckets, int? serverId, CancellationToken ct)
    {
        await using var delete = new NpgsqlCommand(
            $"DELETE FROM \"{materialization.Schema}\".\"{materialization.Name}\" WHERE bucket = ANY($1) AND ($2::int IS NULL OR server_id = $2)", connection);
        delete.Parameters.AddWithValue(buckets);
        delete.Parameters.Add(new NpgsqlParameter<int?> { TypedValue = serverId });
        Assert.True(await delete.ExecuteNonQueryAsync(ct) > 0, "the delete must remove a rollup row for the test to mean anything");
    }

    private static async Task<DateTime[]> ScanAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, TimeSpan width, CancellationToken ct)
    {
        var buckets = new List<DateTime>();
        await using var scan = new NpgsqlCommand(sql, connection);
        scan.Parameters.AddWithValue(from);
        scan.Parameters.AddWithValue(to);
        scan.Parameters.AddWithValue(width);
        await using var reader = await scan.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            buckets.Add(reader.GetDateTime(0));
        }

        return buckets.ToArray();
    }

    /// <summary>The scans of the raw source that RAN (Actual Loops above 0), each as its node type and index condition. The source probe's
    /// alias is <c>s</c>, which keeps out the servers list and the rollup probe (alias <c>m</c>).</summary>
    private static async Task<List<string>> ExecutedSourceScansAsync(
        NpgsqlConnection connection, string sql, DateTime from, DateTime to, TimeSpan width, CancellationToken ct)
    {
        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, connection);
        explain.Parameters.AddWithValue(from);
        explain.Parameters.AddWithValue(to);
        explain.Parameters.AddWithValue(width);
        var json = (string)(await explain.ExecuteScalarAsync(ct))!;
        using var plan = JsonDocument.Parse(json);

        return Walk(plan.RootElement[0].GetProperty("Plan"))
            .Where(n => n.TryGetProperty("Relation Name", out var rel) && rel.GetString()!.StartsWith("_hyper_", StringComparison.Ordinal)
                && n.TryGetProperty("Alias", out var alias) && alias.GetString()!.StartsWith('s')
                && n.TryGetProperty("Actual Loops", out var loops) && loops.GetInt32() > 0)
            .Select(n => n.GetProperty("Node Type").GetString() + " " + (n.TryGetProperty("Index Cond", out var cond) ? cond.GetString() : string.Empty)
                + (n.TryGetProperty("Recheck Cond", out var recheck) ? recheck.GetString() : string.Empty))
            .ToList();
    }

    private static IEnumerable<JsonElement> Walk(JsonElement node)
    {
        yield return node;
        if (node.TryGetProperty("Plans", out var plans))
        {
            foreach (var child in plans.EnumerateArray())
            {
                foreach (var descendant in Walk(child))
                {
                    yield return descendant;
                }
            }
        }
    }

    /// <summary>Mints a scratch TimescaleDB store with the continuous aggregates, and runs the body on it.</summary>
    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11213 fleet hole scan tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11213 fleet hole scan tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }
}
