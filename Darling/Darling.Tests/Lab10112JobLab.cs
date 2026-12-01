using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#10112 lab only (removed before the PR is ready): the hourly job minutes, the job names, and the policy-job check's time on a store of about 25,000 relations.</summary>
public sealed class Lab10112JobLab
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
            report.Add("heaviest view: " + TimescaleSupport.HeaviestHourlyRefreshView + ", heaviest start minute " + TimescaleSupport.HeaviestRefreshStartMinute
                + ", window minutes " + TimescaleSupport.HeaviestRefreshWindowMinutes + ", light band span " + TimescaleSupport.LightBandSpanMinutes
                + ", compression band minutes " + TimescaleSupport.CompressionPhaseBandMinutes);
            report.Add("hourly refresh minutes: " + string.Join(", ", TimescaleSupport.HourlyRefreshPhaseOrder.Select(v => v + "=" + TimescaleSupport.RefreshPhaseMinutesFor(v))));
            report.Add("compression minutes: " + string.Join(",", TimescaleSupport.CompressionPhaseMinutes));
            report.Add("compression slots: " + string.Join(", ", TimescaleSupport.CompressionPhaseOrder.Select(t => TimescaleSupport.TryCompressionPhaseMinutesFor(t, out var m) ? t + "=" + m : t + "=none")));

            await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
            report.Add("jobs in the migrated store:");
            await using (var jobs = store.CreateCommand(
                "SELECT proc_name, application_name, schedule_interval::text, (initial_start IS NOT NULL) AS fixed, count(*) OVER (PARTITION BY proc_name) FROM timescaledb_information.jobs ORDER BY proc_name, job_id LIMIT 12"))
            await using (var r = await jobs.ExecuteReaderAsync(ct))
            {
                while (await r.ReadAsync(ct))
                {
                    report.Add($"  {r.GetString(0)} | {r.GetString(1)} | every {r.GetString(2)} | fixed={r.GetBoolean(3)} | of this proc {r.GetInt64(4)}");
                }
            }

            await Exec(store, "CREATE SCHEMA zzlab; CREATE TABLE zzlab.ht (ts timestamptz NOT NULL, dev integer NOT NULL, v double precision); SELECT create_hypertable('zzlab.ht', 'ts', chunk_time_interval => interval '1 hour'); CREATE INDEX ht_dev ON zzlab.ht (dev, ts DESC); ALTER TABLE zzlab.ht SET (timescaledb.compress);", ct);
            const int Chunks = 8200;
            for (var from = 0; from < Chunks; from += 400)
            {
                await Exec(store, $"INSERT INTO zzlab.ht SELECT '2026-01-01'::timestamptz + (h || ' hours')::interval, h, 1 FROM generate_series({from}, {Math.Min(from + 399, Chunks - 1)}) AS h;", ct);
            }

            await Exec(store, "ANALYZE;", ct);
            await Exec(store, "SELECT add_retention_policy('zzlab.ht', drop_after => INTERVAL '1 day', if_not_exists => true);", ct);
            await Exec(store, "SELECT add_compression_policy('zzlab.ht', compress_after => INTERVAL '2 days', schedule_interval => INTERVAL '1 hour', if_not_exists => true);", ct);
            report.Add("relations in pg_class (non-system): " + await Scalar(store, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')", ct));
            report.Add("jobs registered now: " + await Scalar(store, "SELECT count(*) FROM timescaledb_information.jobs", ct) + ", policy jobs: " + await Scalar(store, "SELECT count(*) FROM timescaledb_information.jobs WHERE proc_name LIKE 'policy_%'", ct));
            report.Add("jobs the check's name pattern would not match: " + await Scalar(store, "SELECT count(*) FROM timescaledb_information.jobs WHERE proc_name LIKE 'policy_%' AND application_name !~ '^(Retention|Compression|Columnstore|Refresh Continuous Aggregate) Policy \\['", ct));
            report.Add("distinct policy application_name shapes: " + await Scalar(store, "SELECT string_agg(DISTINCT regexp_replace(application_name, '[0-9]+', 'N', 'g'), ' / ') FROM timescaledb_information.jobs WHERE proc_name LIKE 'policy_%'", ct));

            var times = new List<double>();
            for (var i = 0; i < 6; i++)
            {
                var clock = Stopwatch.StartNew();
                var busy = await StoreMaintenanceBusy.PolicyJobRunningAsync(store, ct);
                times.Add(clock.Elapsed.TotalMilliseconds);
                if (i == 0)
                {
                    report.Add("first check answered " + busy);
                }
            }

            report.Add("busy check ms (first, then warm): " + string.Join(", ", times.Select(t => t.ToString("F1", System.Globalization.CultureInfo.InvariantCulture))));

            // a real job: start the retention job now and watch for its backend while it drops the chunks
            var jobId = Convert.ToInt32(await Scalar(store, "SELECT job_id FROM timescaledb_information.jobs WHERE proc_name = 'policy_retention' AND hypertable_name = 'ht'", ct), System.Globalization.CultureInfo.InvariantCulture);
            await Exec(store, $"SELECT alter_job({jobId}, scheduled => true, next_start => now())", ct);
            var seenName = "";
            var seenBusy = false;
            var polls = 0;
            var watch = Stopwatch.StartNew();
            while (watch.Elapsed < TimeSpan.FromSeconds(90) && !seenBusy)
            {
                seenName = await Scalar(store, "SELECT coalesce(string_agg(application_name, ','), '') FROM pg_stat_activity WHERE application_name LIKE '%Policy [%'", ct);
                if (seenName.Length > 0)
                {
                    seenBusy = await StoreMaintenanceBusy.PolicyJobRunningAsync(store, ct);
                }

                polls++;
                await Task.Delay(25, ct);
            }

            report.Add($"real job backend seen after {watch.ElapsedMilliseconds} ms ({polls} polls): name '{seenName}', check answered {seenBusy}");
        }
        finally
        {
            await File.WriteAllLinesAsync(Path.Combine(AppContext.BaseDirectory, "lab10112job.txt"), report, CancellationToken.None);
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
        c.CommandTimeout = 900;
        return Convert.ToString(await c.ExecuteScalarAsync(ct)) ?? "";
    }
}
