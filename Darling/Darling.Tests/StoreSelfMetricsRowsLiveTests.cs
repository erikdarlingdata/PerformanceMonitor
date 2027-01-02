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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database. */
/// <summary>The rows the self-metrics sweep writes: whose size, which estimate, and the one stamp a run carries.</summary>
public sealed class StoreSelfMetricsRowsLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheDimensionRows_CountToastInTheSize_AndKeepTheAnalyzedEstimate()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            const string Text = PayloadDimensions.QueryTextDimTable;
            const string Plan = PayloadDimensions.QueryPlanDimTable;
            foreach (var dim in new[] { Text, Plan })
            {
                await ExecAsync(store, $"ALTER TABLE collect.{dim} SET (autovacuum_enabled = false)", ct);
            }

            /* Payloads that do not compress, so the bytes sit in TOAST: 3 texts and 5 plans. */
            await SeedDimensionAsync(store, Text, 1, 3, ct);
            await SeedDimensionAsync(store, Plan, 1, 5, ct);
            await ExecAsync(store, $"ANALYZE collect.{Text}", ct);
            await ExecAsync(store, $"ANALYZE collect.{Plan}", ct);
            /* Rows after the ANALYZE: the estimate does not know them, a count would. */
            await SeedDimensionAsync(store, Text, 11, 14, ct);
            await SeedDimensionAsync(store, Plan, 11, 12, ct);

            var at = LiveClock.NowNotAfterReal();
            await using (var sweep = new NpgsqlCommand(StoreSelfMetrics.DimensionInsertSql, store))
            {
                sweep.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
                Assert.Equal(2, await sweep.ExecuteNonQueryAsync(ct));
            }

            foreach (var (dim, estimate) in new[] { (Text, 3L), (Plan, 5L) })
            {
                var heap = await LongAsync(store, $"SELECT pg_relation_size('collect.{dim}')", ct);
                var total = await LongAsync(store, $"SELECT pg_total_relation_size('collect.{dim}')", ct);
                Assert.True(total > heap + 50_000, $"the seed put no bytes outside the heap of {dim}: {total} against {heap}");
                var row = $"FROM collect.store_metrics WHERE object_kind = '{StoreSelfMetrics.DimensionObjectKind}' AND object_name = '{dim}'";
                Assert.Equal(total, await LongAsync(store, "SELECT total_bytes " + row, ct));
                Assert.Equal(estimate, await LongAsync(store, "SELECT row_count " + row, ct));
            }
        });
    }

    [Fact]
    public async Task TheStoreRow_IsThisDatabasesSize_OverTheEnabledServersOnly()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            await ExecAsync(store, """
                DELETE FROM collect.servers;
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, created_date, modified_date)
                SELECT n, 'srv-' || n, 'srv-' || n, n <= 2, 3, 16, '2026-03-01', '2026-03-01' FROM generate_series(1, 5) AS n;
                """, ct);
            var at = DateTime.SpecifyKind(LiveClock.NowNotAfterReal(), DateTimeKind.Unspecified);

            /* The size moves with the write itself, so it is bounded by a reading on each side. */
            var before = await LongAsync(store, "SELECT pg_database_size(current_database())", ct);
            await StampAsync(store, StoreSelfMetrics.StoreInsertSql, at, ct);
            var after = await LongAsync(store, "SELECT pg_database_size(current_database())", ct);
            await StampAsync(store, StoreSelfMetrics.StoreEstimateInsertSql, at.AddHours(1), ct);

            const string Rows = "FROM collect.store_metrics WHERE object_kind = 'store' AND object_name = current_database() AND NOT size_estimated";
            Assert.InRange(await LongAsync(store, "SELECT total_bytes " + Rows, ct), before, after);
            Assert.Equal(2, await LongAsync(store, "SELECT count(*) FROM collect.store_metrics WHERE object_kind = 'store' AND enabled_server_count = 2", ct));
        });
    }

    /// <summary>Temporary views stand in for the server's statistics views, so the form for servers below 17 runs on every version.</summary>
    [Theory]
    [InlineData(StoreSelfMetrics.CheckpointerInsertSql, "pg_stat_checkpointer", "write_time, sync_time, num_requested, num_timed")]
    [InlineData(StoreSelfMetrics.CheckpointerBgwriterInsertSql, "pg_stat_bgwriter", "checkpoint_write_time, checkpoint_sync_time, checkpoints_req, checkpoints_timed")]
    public async Task TheCheckpointerRow_CarriesTheCountersAndTheHoursLongestSync(string sql, string view, string columns)
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            await ExecAsync(store, $"CREATE TEMP VIEW {view} ({columns}) AS SELECT 10.4::double precision, 20.6::double precision, 3::bigint, 4::bigint", ct);
            var at = new DateTime(2026, 3, 1, 10, 0, 0, DateTimeKind.Unspecified);
            await using (var insert = new NpgsqlCommand(sql, store))
            {
                insert.Parameters.AddWithValue(at);
                insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = 23_542L });
                insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = at.AddMinutes(-20) });
                Assert.Equal(1, await insert.ExecuteNonQueryAsync(ct));
            }

            await using var read = new NpgsqlCommand(
                "SELECT metric_time, checkpoint_write_ms, checkpoint_sync_ms, checkpoints_requested, checkpoints_timed, checkpoint_longest_sync_ms, checkpoint_longest_sync_at "
                + $"FROM collect.store_metrics WHERE object_kind = '{StoreSelfMetrics.CheckpointerObjectKind}'", store);
            await using var reader = await read.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(at, reader.GetDateTime(0));
            Assert.Equal(new[] { 10L, 21L, 3L, 4L, 23_542L }, Enumerable.Range(1, 5).Select(reader.GetInt64).ToArray());
            Assert.Equal(at.AddMinutes(-20), reader.GetDateTime(6));
        });
    }

    [Fact]
    public async Task EveryRowOfASweep_CarriesTheSweepsOwnTime_AndRetentionCountsFromIt()
    {
        await OnAStoreAsync(async (store, connectionString, ct) =>
        {
            var timescale = await LiveTimescaleProbe.TryEnableAsync(connectionString, ct);
            Assert.SkipWhen(!timescale, "TimescaleDB is not available on this PostgreSQL.");
            await TimescaleSupport.ConvertToHypertablesAsync(store, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(store, null, ct);
            await TimescaleSupport.ApplyCompressionPolicyAsync(store, null, ct);

            /* Ten days back: a statement that stamps or cuts by the server's clock lands elsewhere. */
            var plain = DateTime.SpecifyKind(LiveClock.NowNotAfterReal().Date.AddDays(-10), DateTimeKind.Unspecified);
            var exact = plain.AddDays(2);
            var estimate = exact.AddHours(1);
            await ExecAsync(store, $"""
                INSERT INTO collect.store_metrics (metric_time, object_name, object_kind) VALUES
                ('{Iso(estimate.AddDays(-StoreSelfMetrics.RetentionDays).AddHours(1))}', 'kept', 'seed'),
                ('{Iso(estimate.AddDays(-StoreSelfMetrics.RetentionDays))}', 'kept at the edge', 'seed'),
                ('{Iso(estimate.AddDays(-StoreSelfMetrics.RetentionDays).AddHours(-1))}', 'too old', 'seed');
                """, ct);

            await StoreSelfMetrics.SweepAsync(store, timescaleAvailable: false, plain, null, null, null, ct);
            await StoreSelfMetrics.SweepAsync(store, timescaleAvailable: true, exact, null, null, null, ct);
            await ExecAsync(store, $"CREATE EXTENSION IF NOT EXISTS {StoreSelfMetrics.FreespacemapExtensionName}", ct);
            await StoreSelfMetrics.SweepAsync(store, timescaleAvailable: true, estimate, null, null, null, ct);

            Assert.Equal(["kept", "kept at the edge"], await TextsAsync(store, "SELECT object_name FROM collect.store_metrics WHERE object_kind = 'seed' ORDER BY 1", ct));
            Assert.Empty(await TextsAsync(store,
                $"SELECT object_kind || ' ' || object_name || ' ' || metric_time FROM collect.store_metrics WHERE object_kind <> 'seed' AND metric_time NOT IN ('{Iso(plain)}', '{Iso(exact)}', '{Iso(estimate)}')", ct));

            string[] always = [StoreSelfMetrics.CheckpointerObjectKind, StoreSelfMetrics.DimensionObjectKind, StoreSelfMetrics.OtherObjectKind, StoreSelfMetrics.StoreObjectKind, StoreSelfMetrics.SystemObjectKind, StoreSelfMetrics.TableObjectKind];
            string[] timescaleOnly = [StoreSelfMetrics.BackgroundJobObjectKind, StoreSelfMetrics.ContinuousAggregateObjectKind, StoreSelfMetrics.HypertableObjectKind, StoreSelfMetrics.JobHistoryObjectKind];
            foreach (var (at, kinds) in new[] { (plain, always), (exact, always.Concat(timescaleOnly).ToArray()), (estimate, always.Concat(timescaleOnly).ToArray()) })
            {
                var written = await TextsAsync(store, $"SELECT DISTINCT object_kind FROM collect.store_metrics WHERE metric_time = '{Iso(at)}'", ct);
                Assert.Empty(kinds.Except(written));
                Assert.Equal(!ReferenceEquals(kinds, always), written.Contains(StoreSelfMetrics.HypertableObjectKind));
            }

            Assert.Empty(await TextsAsync(store,
                $"SELECT hypertable_name FROM timescaledb_information.hypertables EXCEPT SELECT object_name FROM collect.store_metrics WHERE object_kind = '{StoreSelfMetrics.HypertableObjectKind}' AND metric_time = '{Iso(exact)}'", ct));

            /* The free space figure goes to the sweep that took it, not to the rows of an older one. */
            Assert.Equal([Iso(estimate), Iso(estimate)], await TextsAsync(store,
                "SELECT to_char(metric_time, 'YYYY-MM-DD HH24:MI:SS') FROM collect.store_metrics WHERE toast_live_bytes IS NOT NULL", ct));
        });
    }

    private static string Iso(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private static Task SeedDimensionAsync(NpgsqlConnection store, string dim, int from, int to, CancellationToken ct) =>
        ExecAsync(store,
            $"INSERT INTO collect.{dim} ({PayloadDimensions.DigestColumn}, {PayloadDimensions.PayloadColumnOf(dim)}, {PayloadDimensions.LastSeenColumn}) "
            + "SELECT decode(md5(n::text), 'hex'), (SELECT string_agg(md5((n * 100000 + k)::text), '') FROM generate_series(1, 1000) AS k), now() AT TIME ZONE 'UTC' "
            + $"FROM generate_series({from.ToString(CultureInfo.InvariantCulture)}, {to.ToString(CultureInfo.InvariantCulture)}) AS n", ct);

    private static async Task StampAsync(NpgsqlConnection store, string sql, DateTime at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, store);
        command.Parameters.AddWithValue(at);
        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
    }

    private static async Task OnAStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);

        var bodySucceeded = false;
        try
        {
            await body(store, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> LongAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<List<string>> TextsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        var texts = new List<string>();
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            texts.Add(reader.GetString(0));
        }

        return texts;
    }
}
