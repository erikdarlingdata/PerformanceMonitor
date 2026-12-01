/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#10111 lab (scratch): times the Query Store grid and slicer reads of a 30 day pick over a field-shaped store.</summary>
[Collection(ViewerLoggerStaticsCollection.Name)]
public sealed class QueryStoreColdOpenLabLiveTests
{
    private const int ServerId = QueryStoreClosedDayRollupLiveTests.ServerId;
    private static readonly DateTime DataEnd = QueryStoreClosedDayRollupLiveTests.DataEnd;
    private static readonly DateTime DataStart = DataEnd.AddDays(-38);

    private const string BulkSql = @"
INSERT INTO collect.query_store_interval_wide
(
    collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
    module_name, query_hash, execution_count,
    avg_duration_us, min_duration_us, max_duration_us, avg_cpu_time_us, min_cpu_time_us, max_cpu_time_us,
    avg_logical_io_reads, min_logical_io_reads, max_logical_io_reads, avg_logical_io_writes, min_logical_io_writes, max_logical_io_writes,
    avg_physical_io_reads, min_physical_io_reads, max_physical_io_reads, avg_clr_time_us, min_clr_time_us, max_clr_time_us,
    min_dop, max_dop, avg_query_max_used_memory, min_query_max_used_memory, max_query_max_used_memory,
    avg_rowcount, min_rowcount, max_rowcount, avg_num_physical_io_reads, min_num_physical_io_reads, max_num_physical_io_reads,
    avg_log_bytes_used, min_log_bytes_used, max_log_bytes_used, avg_tempdb_space_used, min_tempdb_space_used, max_tempdb_space_used,
    plan_type, plan_forcing_type, is_forced_plan, force_failure_count, last_force_failure_reason, compatibility_level,
    query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc
)
SELECT
    i.starts + interval '70 minutes', @server_id, CASE WHEN q % 2 = 0 THEN 'rollA' ELSE 'rollB' END, 1000 + q, 2000 + q,
    CASE WHEN q % 6 = 0 THEN 'Aborted' ELSE 'Regular' END, i.starts + interval '10 minutes', i.starts + interval '65 minutes',
    CASE WHEN q % 4 = 0 THEN 'dbo.proc_' || q END, '0xH' || q, 1 + (q * 7 + d * 3 + h) % 50,
    v.n, v.n / 2, v.n * 3, v.n + 11, (v.n + 11) / 2, (v.n + 11) * 3,
    v.n % 977, (v.n % 977) / 2, (v.n % 977) * 3, v.n % 53, 0, (v.n % 53) * 2,
    CASE WHEN q % 7 = 0 THEN NULL ELSE v.n % 31 END, CASE WHEN q % 7 = 0 THEN NULL ELSE 0 END, CASE WHEN q % 7 = 0 THEN NULL ELSE (v.n % 31) * 4 END,
    CASE WHEN q % 5 = 0 THEN NULL ELSE v.n % 13 END, CASE WHEN q % 5 = 0 THEN NULL ELSE 0 END, CASE WHEN q % 5 = 0 THEN NULL ELSE v.n % 17 END,
    1 + d % 2, 1 + (q + d) % 8, v.n % 4096, (v.n % 4096) / 2, (v.n % 4096) * 2,
    v.n % 211, 0, (v.n % 211) * 5, v.n % 19, 0, (v.n % 19) * 3,
    v.n % 7001, 0, (v.n % 7001) * 2, CASE WHEN h = 7 THEN NULL ELSE v.n % 89 END, 0, (v.n % 89) * 2,
    CASE WHEN q % 3 = 0 THEN 'Compiled Plan' END, CASE WHEN q = 3 AND d = 10 THEN 'MANUAL' END, q = 3 AND d = 10, (q + d) % 3,
    CASE WHEN (q + d) % 11 = 0 THEN 'NO_PLAN' END, 150 + (d % 2) * 10,
    '0xP' || q || '_' || (d % 3), CASE WHEN q % 9 = 0 THEN 'Secondary' END, 100000 + d * 24 + h, i.starts, i.starts + interval '1 hour'
FROM generate_series(28, 37) AS d
CROSS JOIN generate_series(0, 23) AS h
CROSS JOIN generate_series(1, @per_hour) AS g
CROSS JOIN LATERAL (SELECT 1 + (g + (d * 24 + h) * 1237) % 8000 AS q) AS qq
CROSS JOIN LATERAL (SELECT @data_start + make_interval(days => d, hours => h) AS starts) AS i
CROSS JOIN LATERAL (SELECT CAST(1000 + (q * 131 + d * 17 + h * 7) % 90000 AS bigint) AS n) AS v;";

    private static async Task<(long Ms, int Rows, string Source)> GridAsync(ViewerDataService v, DateTime s, DateTime e, CancellationToken ct)
    {
        var w = Stopwatch.StartNew();
        var r = await v.GetQueryStoreTopQueriesWithReachAsync(ServerId, s, e, 50, null, literalEndUtc: null, tags: null, ct);
        return (w.ElapsedMilliseconds, r.Rows.Count, r.Plan?.Source?.Describe() ?? "none");
    }

    private static async Task<(long Ms, int Rows, string Source)> SlicerAsync(ViewerDataService v, DateTime s, DateTime e, CancellationToken ct)
    {
        var w = Stopwatch.StartNew();
        var r = await v.GetQueryStoreSlicerWithReachAsync(ServerId, s, e, null, ct);
        return (w.ElapsedMilliseconds, r.Buckets.Count, r.Plan?.Source?.Describe() ?? "none");
    }

    [Fact]
    public async Task Lab()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString) || Environment.GetEnvironmentVariable("DARLING_LAB_10111") is null, "Set DARLING_TEST_PG and DARLING_LAB_10111 to run the #10111 lab.");
        var ct = TestContext.Current.CancellationToken;
        var perHour = int.Parse(Environment.GetEnvironmentVariable("LAB_PER_HOUR") ?? "3800");
        var log = new List<string>();
        void Say(string s) { log.Add(s); File.WriteAllLines("lab-out.txt", log); }
        await using var store = await QueryStoreClosedDayRollupLiveTests.SeedAsync(ct);
        var w = Stopwatch.StartNew();
        await using (var cmd = new NpgsqlCommand(BulkSql, store.Connection) { CommandTimeout = 0 })
        {
            cmd.Parameters.AddWithValue("server_id", ServerId);
            cmd.Parameters.AddWithValue("data_start", DataStart);
            cmd.Parameters.AddWithValue("per_hour", perHour);
            Say($"seeded {await cmd.ExecuteNonQueryAsync(ct)} rows in {w.ElapsedMilliseconds} ms");
        }

        var tickNow = DataEnd.AddHours(-19);
        var start = DataEnd.AddDays(-10).AddHours(13).AddMinutes(30);
        var end = tickNow;
        long Median(List<long> xs) { xs.Sort(); return xs[xs.Count / 2]; }

        async Task MeasureAsync(string label)
        {
            await QueryStoreBackgroundIndexesLiveTests.EnsureAllAsync(store.Connection, ct);
            await using (var an = new NpgsqlCommand("ANALYZE collect.query_store_interval_wide; ANALYZE collect.query_store_grid_daily; ANALYZE collect.query_store_slicer_hourly", store.Connection) { CommandTimeout = 0 })
            {
                await an.ExecuteNonQueryAsync(ct);
            }

            var gAlone = new List<long>(); var sAlone = new List<long>(); var gTog = new List<long>(); var sTog = new List<long>(); var wall = new List<long>();
            string gSrc = "", sSrc = "";
            for (var rep = 0; rep < 6; rep++)
            {
                var g = await GridAsync(store.Viewer, start, end, ct);
                var s = await SlicerAsync(store.Viewer, start, end, ct);
                var t = Stopwatch.StartNew();
                var gt = GridAsync(store.Viewer, start, end, ct);
                var st = SlicerAsync(store.Viewer, start, end, ct);
                var gr = await gt; var sr = await st;
                var w = t.ElapsedMilliseconds;
                if (rep == 0) { gSrc = g.Source; sSrc = s.Source; continue; }
                gAlone.Add(g.Ms); sAlone.Add(s.Ms); gTog.Add(gr.Ms); sTog.Add(sr.Ms); wall.Add(w);
            }

            Say($"{label}: median of 5 ms: grid alone {Median(gAlone)} slicer alone {Median(sAlone)} | together grid {Median(gTog)} slicer {Median(sTog)} wall {Median(wall)} | runs grid {string.Join("/", gAlone)} slicer {string.Join("/", sAlone)}");
            Say($"{label}: grid source: {gSrc}");
            Say($"{label}: slicer source: {sSrc}");
        }

        w.Restart();
        var tick = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, QueryStoreClosedDayRollupLiveTests.KeepEverything, ct, now: tickNow);
        Say($"tick without a trusted interval length built {tick.Built} in {w.ElapsedMilliseconds} ms");
        await MeasureAsync("A day-long close");

        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT row_number() OVER (), c.t, @server_id, 'rollup-9111', d.database_name, 60
FROM (SELECT DISTINCT database_name FROM collect.query_store_interval_wide WHERE server_id = @server_id) AS d
CROSS JOIN generate_series(@from::timestamp, @to::timestamp, interval '6 hours') AS c(t)", ct,
            ("server_id", ServerId), ("from", DataStart), ("to", DataEnd.AddDays(2)));
        w.Restart();
        tick = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, QueryStoreClosedDayRollupLiveTests.KeepEverything, ct, now: tickNow);
        Say($"tick with one hour intervals built {tick.Built} in {w.ElapsedMilliseconds} ms");
        await MeasureAsync("An early close");

        /* The slicer statement alone on a dedicated connection, parallel plans off so the backend's processor time is the whole cost. */
        var read = await store.Viewer.GetQueryStoreSlicerWithReachAsync(ServerId, start, end, null, ct);
        var readStart = read.Plan!.Value.ReadStart;
        var served = (await PerformanceMonitor.Darling.Storage.QueryStoreClosedDayRollup.ResolveServedDaysAsync(store.Connection, null, ServerId, readStart, end, 30, ct))!.Value;
        var firstHour = readStart.Date.AddHours(Math.Ceiling(readStart.TimeOfDay.TotalHours));
        await using var direct = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(store.Scratch.ConnectionString) { SearchPath = "collect,public" }.ConnectionString);
        await direct.OpenAsync(ct);
        await using (var pidCmd = new NpgsqlCommand("SELECT pg_backend_pid()", direct))
        {
            var pid = (int)(await pidCmd.ExecuteScalarAsync(ct))!;
            var sql = ViewerDataService.QueryStoreSlicerRollupSplitSql(TimeSpan.FromHours(1));
            async Task<(long Ms, double CpuMs, int Buckets, double Sum)> DirectAsync(DateTime runStart)
            {
                var proc = Process.GetProcessById(pid);
                var cpu0 = proc.TotalProcessorTime;
                var sw = Stopwatch.StartNew();
                await using var c = new NpgsqlCommand(sql, direct) { CommandTimeout = 0 };
                c.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
                c.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(readStart, DateTimeKind.Unspecified) });
                c.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
                c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
                c.Parameters.Add(new NpgsqlParameter<int> { TypedValue = SlicerBuckets.MinutesFor(start, end) });
                c.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(runStart, DateTimeKind.Unspecified) });
                c.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(served.End, DateTimeKind.Unspecified) });
                await using var reader = await c.ExecuteReaderAsync(ct);
                var buckets = await ViewerDataService.ReadSlicerBucketsAsync(reader, ct);
                var ms = sw.ElapsedMilliseconds;
                proc.Refresh();
                return (ms, (proc.TotalProcessorTime - cpu0).TotalMilliseconds, buckets.Count, buckets.Sum(b => b.TotalCpu + b.TotalElapsed + b.TotalReads));
            }

            await using (var off = new NpgsqlCommand("SET max_parallel_workers_per_gather = 0", direct)) { await off.ExecuteNonQueryAsync(ct); }
            var oldStart = served.Start.Date == readStart.Date ? served.Start.AddDays(1) : served.Start;
            var before = new List<(long, double, int, double)>(); var after = new List<(long, double, int, double)>();
            await DirectAsync(oldStart);
            for (var rep = 0; rep < 5; rep++)
            {
                before.Add(await DirectAsync(oldStart));
                after.Add(await DirectAsync(firstHour));
            }

            Say($"slicer statement, parallel off, partial first day on the interval table: ms {Median(before.Select(x => x.Item1).ToList())} cpu {before.Select(x => x.Item2).OrderBy(x => x).ElementAt(2):F0} buckets {before[0].Item3} sum {before[0].Item4:F3}");
            Say($"slicer statement, parallel off, first day's whole hours from the rollup:  ms {Median(after.Select(x => x.Item1).ToList())} cpu {after.Select(x => x.Item2).OrderBy(x => x).ElementAt(2):F0} buckets {after[0].Item3} sum {after[0].Item4:F3}");
        }
    }
}
