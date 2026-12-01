using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#10112 lab only (removed before the PR is ready): times one size pass on a store of about 25,000 relations, samples pg_locks from a second connection, and times the first paint's reads.</summary>
public sealed class Lab10112StoreHealthLab
{
    [Fact]
    public async Task Lab()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "no store");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "no timescale");
        var report = new List<string>();
        try
        {
            await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
            await Exec(store, "CREATE SCHEMA zzlab; CREATE TABLE zzlab.ht (ts timestamptz NOT NULL, dev integer NOT NULL, v double precision); SELECT create_hypertable('zzlab.ht', 'ts', chunk_time_interval => interval '1 hour'); CREATE INDEX ht_dev ON zzlab.ht (dev, ts DESC);", ct);
            const int Chunks = 8200;
            for (var from = 0; from < Chunks; from += 400)
            {
                await Exec(store, $"INSERT INTO zzlab.ht SELECT '2026-01-01'::timestamptz + (h || ' hours')::interval, h, 1 FROM generate_series({from}, {Math.Min(from + 399, Chunks - 1)}) AS h;", ct);
            }

            await Exec(store, "ANALYZE;", ct);
            report.Add("relations in pg_class (non-system): " + await Scalar(store, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname NOT IN ('pg_catalog','information_schema','pg_toast') AND c.relkind IN ('r','i','p','m')", ct));
            report.Add("max_locks_per_transaction: " + await Text(store, "SHOW max_locks_per_transaction", ct) + ", max_connections: " + await Text(store, "SHOW max_connections", ct));

            // pg_locks sampler on its own connection
            await using var sampler = await store.OpenConnectionAsync(ct);
            var peak = 0;
            var samples = 0;
            using var stop = new CancellationTokenSource();
            var sampling = Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    await using var cmd = new NpgsqlCommand(
                        "SELECT coalesce(max(n),0) FROM (SELECT count(*) AS n FROM pg_locks WHERE locktype = 'relation' AND pid <> pg_backend_pid() AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) GROUP BY pid) s", sampler);
                    var n = Convert.ToInt32(await cmd.ExecuteScalarAsync(CancellationToken.None));
                    samples++;
                    if (n > peak) peak = n;
                    await Task.Delay(5);
                }
            });

            var cache = new DarlingStoreTableHealthCache();
            cache.OnSizesMeasured = async (s, measured, token) => await StoreRelationSizesStore.WriteAsync(s, measured, token);
            var clock = Stopwatch.StartNew();
            await cache.RunDueSizePassAsync(store, TimeSpan.FromMinutes(60), ct);
            var passMs = clock.ElapsedMilliseconds;
            await cache.WhenIdleAsync();
            stop.Cancel();
            await sampling;
            report.Add($"size pass (tables + indexes through the cache, with the write): {passMs} ms, writes done at {clock.ElapsedMilliseconds} ms; pg_locks peak relation locks of one backend: {peak} over {samples} samples");

            for (var i = 0; i < 2; i++)
            {
                clock.Restart();
                var last = await StoreRelationSizesStore.ReadLastSizesAsync(store, ct);
                var readMs = clock.ElapsedMilliseconds;
                clock.Restart();
                var health = await PerformanceMonitor.Darling.Viewer.ViewerDataService.ReadLastSizesHealthAsync(store, StoreRelationSizesStore.ReadLastSizesAsync, DateTime.UtcNow, ct);
                report.Add($"run {i}: stored pass read {readMs} ms, whole last-sizes health read {clock.ElapsedMilliseconds} ms ({health?.Tables.Rows.Count} table rows, {health?.Indexes?.Indexes.Count} index rows)");
                clock.Restart();
                var readiness = await DarlingStoreMaintenanceReadinessReader.GetAsync(store, cancellationToken: ct);
                report.Add($"run {i}: maintenance readiness read {clock.ElapsedMilliseconds} ms");
                clock.Restart();
                await DarlingStoreJobCrashReader.ReadAsync(store, ct);
                report.Add($"run {i}: job crash (collection log) read {clock.ElapsedMilliseconds} ms");
            }
        }
        finally
        {
            await File.WriteAllLinesAsync(Path.Combine(AppContext.BaseDirectory, "lab10112.txt"), report, CancellationToken.None);
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, true, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task Exec(NpgsqlDataSource store, string sql, CancellationToken ct)
    {
        await using var c = store.CreateCommand(sql);
        c.CommandTimeout = 900;
        await c.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> Scalar(NpgsqlDataSource store, string sql, CancellationToken ct)
    {
        await using var c = store.CreateCommand(sql);
        return Convert.ToString(await c.ExecuteScalarAsync(ct)) ?? "";
    }

    private static Task<string> Text(NpgsqlDataSource store, string sql, CancellationToken ct) => Scalar(store, sql, ct);
}
