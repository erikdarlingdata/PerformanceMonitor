using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: scratch lab for #10177, removed before the PR is final. */
public sealed class Lab10177Scratch
{
    private const int ServerId = -10177;
    private const string OutPath = "C:/runner/lab10177b-out.txt";

    [Fact]
    public async Task Lab()
    {
        var sb = new StringBuilder();
        void Say(string s) { sb.AppendLine(s); File.WriteAllText(OutPath, sb.ToString()); }
        try { await LabCore(Say); }
        catch (Exception ex) when (ex is not Xunit.Sdk.XunitException) { Say("EXCEPTION " + ex.GetType().Name + " " + ex.Message.Replace('\n', ' ') + " " + (ex.StackTrace ?? "").Replace('\n', ' ')); }
    }

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> ScalarAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        return Convert.ToString(await cmd.ExecuteScalarAsync(ct)) ?? "";
    }

    private static double Median(List<double> v) { v.Sort(); return v[v.Count / 2]; }

    private async Task LabCore(Action<string> Say)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "needs DARLING_TEST_PG");
        var ct = TestContext.Current.CancellationToken;
        var procs = int.Parse(Environment.GetEnvironmentVariable("LAB_PROCS") ?? "1500");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "lab10177", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await ExecAsync(connection, ProcedureStatsNameIndex.CreateSql, ct);
        await ExecAsync(connection, "CREATE INDEX IF NOT EXISTS lab_restart ON collect.procedure_stats (collection_time) WHERE sample_interval_seconds = 0", ct);
        Say("server " + await ScalarAsync(connection, "SHOW server_version", ct) + " procs " + procs + " work_mem " + await ScalarAsync(connection, "SHOW work_mem", ct));

        var now = DateTime.UtcNow;
        var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        var first = hour.AddHours(-27);
        var last = hour.AddMinutes(-1);
        var sw = Stopwatch.StartNew();
        await ExecAsync(connection, $@"
INSERT INTO collect.procedure_stats
 (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle, plan_handle,
  delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, delta_logical_writes, delta_physical_reads,
  min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, cached_time, last_execution_time, sample_interval_seconds, query_plan_digest)
SELECT 7000000000::bigint + row_number() OVER (), t, {ServerId}, 'lab10177', 'db' || (p % 5), 'dbo', 'usp_' || p, 'P ', '0x' || lpad(to_hex(p), 40, '0'), '0xP' || lpad(to_hex(p), 40, '0'),
       1000 + (hashtext(t::text || p) & 65535), 2000 + (hashtext(p || t::text) & 131071), 1 + (p % 9), 100 + (p % 50), p % 5, p % 7,
       10, 5000, 20, 9000, t - interval '1 day', t - interval '10 seconds', 60,
       CASE WHEN p % 3 = 0 THEN decode(md5(p::text), 'hex') ELSE NULL END
FROM generate_series('{first:yyyy-MM-dd HH:mm:ss}'::timestamp, '{last:yyyy-MM-dd HH:mm:ss}'::timestamp, interval '1 minute') t,
     generate_series(1, {procs}) p
WHERE (hashtext(t::text || ':' || p) & 1023) < (1024 * 1.0 / (1 + p / 200.0))", ct);
        Say($"seed: {sw.ElapsedMilliseconds} ms rows " + await ScalarAsync(connection, "SELECT count(*) FROM collect.procedure_stats", ct));
        sw.Restart();
        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{first.AddHours(-2):yyyy-MM-dd HH:mm:ss}'::timestamp, '{hour:yyyy-MM-dd HH:mm:ss}'::timestamp)", ct);
        }

        await ExecAsync(connection, "ANALYZE", ct);
        Say($"refresh+analyze: {sw.ElapsedMilliseconds} ms; chunks " + await ScalarAsync(connection, "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'procedure_stats'", ct));

        var end = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-3), DateTimeKind.Unspecified);
        var start = end.AddDays(-1).AddMinutes(-7);
        var whole = ViewerDataService.ProcSlicerWholeHours(start, end, hour)!.Value;
        Say($"window {start:HH:mm} .. {end:HH:mm}; whole hours {(whole.End - whole.Start).TotalHours}; raw edge hours before {(end - start).TotalHours:F2}; after (ranking) {((whole.Start - start) + (end - whole.End)).TotalHours:F2}");

        var cpuConnection = new NpgsqlConnection(scratch.ConnectionString);
        await cpuConnection.OpenAsync(ct);
        await ExecAsync(cpuConnection, "SET max_parallel_workers_per_gather = 0", ct);
        var pid = int.Parse(await ScalarAsync(cpuConnection, "SELECT pg_backend_pid()", ct));
        var backend = Process.GetProcessById(pid);

        /* duration, parallel on, warm, median of 5 */
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var dur = new Dictionary<string, List<double>>();
        void Rec(string k, double ms) { if (!dur.TryGetValue(k, out var l)) { dur[k] = l = new(); } l.Add(ms); }

        async Task<int> RawGridAsync(NpgsqlConnection c, string workMem)
        {
            await using var tx = await c.BeginTransactionAsync(ct);
            await ExecAsync(c, $"SET LOCAL work_mem = '{workMem}'", ct);
            await using var command = new NpgsqlCommand(ViewerDataService.TopProceduresSql, c, tx);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            command.Parameters.AddWithValue(NpgsqlDbType.Integer, 50);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            await using var reader = await command.ExecuteReaderAsync(ct);
            var n = 0; while (await reader.ReadAsync(ct)) { n++; }
            return n;
        }

        for (var i = 0; i < 6; i++)
        {
            sw.Restart();
            var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end, cancellationToken: ct);
            var t1 = sw.Elapsed.TotalMilliseconds;
            sw.Restart(); var n64 = await RawGridAsync(connection, "64MB"); var t2 = sw.Elapsed.TotalMilliseconds;
            sw.Restart(); var n4 = await RawGridAsync(connection, "4MB"); var t3 = sw.Elapsed.TotalMilliseconds;
            sw.Restart(); var s1 = await viewer.GetProcStatsSlicerDataAsync(ServerId, start, end, cancellationToken: ct); var t4 = sw.Elapsed.TotalMilliseconds;
            sw.Restart(); var s2 = await viewer.ReadQueryStatsSlicerAsync(ViewerDataService.ProcStatsSlicerSql, ServerId, start, end, null, ct); var t5 = sw.Elapsed.TotalMilliseconds;
            if (i == 0) { Say($"warm-up: grid new rows {read.Rows.Count} raw64 {n64} raw4 {n4}; slicer new {s1.Count} raw {s2.Count}"); continue; }
            Rec("grid new (rollup ranked)", t1); Rec("grid raw 64MB (#10184 state)", t2); Rec("grid raw 4MB", t3); Rec("slicer new (rollup whole hours)", t4); Rec("slicer raw", t5);
        }

        foreach (var (k, v) in dur) { Say($"DURATION {k}: median {Median(v):F0} ms of [{string.Join(", ", v.Select(x => x.ToString("F0")))}]"); }

        /* CPU: backend process time, parallel off, same statements */
        var cpu = new Dictionary<string, List<double>>();
        async Task<double> CpuAsync(Func<Task> work)
        {
            backend.Refresh(); var before = backend.TotalProcessorTime;
            await work();
            backend.Refresh(); return (backend.TotalProcessorTime - before).TotalMilliseconds;
        }

        var fromClause = "collect." + TimescaleSupport.ProcedureStatsIoHourlyView + " AS f";
        var winnersSql = ViewerDataService.BuildRankedWinnersSql(fromClause);
        async Task NewGridAsync()
        {
            await using var tx = await cpuConnection.BeginTransactionAsync(ct);
            await ExecAsync(cpuConnection, "SET LOCAL work_mem = '64MB'", ct);
            var dbs = new List<string>(); var schemas = new List<string?>(); var objs = new List<string>();
            await using (var c = new NpgsqlCommand(winnersSql, cpuConnection, tx))
            {
                c.Parameters.AddWithValue(ServerId);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
                c.Parameters.AddWithValue(NpgsqlDbType.Integer, 50);
                c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
                c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, whole.Start);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, whole.End);
                await using var r = await c.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct)) { dbs.Add(r.GetString(0)); schemas.Add(r.IsDBNull(1) ? null : r.GetString(1)); objs.Add(r.GetString(2)); }
            }

            await using var d = new NpgsqlCommand(ViewerDataService.RankedWinnersDetailSql, cpuConnection, tx);
            d.Parameters.AddWithValue(ServerId);
            d.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            d.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            d.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = dbs.ToArray() });
            d.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = schemas.ToArray() });
            d.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = objs.ToArray() });
            await using var dr = await d.ExecuteReaderAsync(ct);
            while (await dr.ReadAsync(ct)) { }
        }

        async Task SlicerAsync(string sql, bool hourly)
        {
            await using var c = new NpgsqlCommand(sql, cpuConnection);
            c.Parameters.AddWithValue(ServerId);
            c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            c.Parameters.AddWithValue(NpgsqlDbType.Integer, 60);
            if (hourly)
            {
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, whole.Start);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, whole.End);
            }

            await using var r = await c.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct)) { }
        }

        void RecC(string k, double ms) { if (!cpu.TryGetValue(k, out var l)) { cpu[k] = l = new(); } l.Add(ms); }
        for (var i = 0; i < 6; i++)
        {
            var a = await CpuAsync(NewGridAsync);
            var b = await CpuAsync(async () => await RawGridAsync(cpuConnection, "64MB"));
            var s1 = await CpuAsync(() => SlicerAsync(ViewerDataService.BuildProcStatsSlicerHourlySql(fromClause), true));
            var s2 = await CpuAsync(() => SlicerAsync(ViewerDataService.ProcStatsSlicerSql, false));
            if (i == 0) { continue; }
            RecC("grid new", a); RecC("grid raw 64MB", b); RecC("slicer new", s1); RecC("slicer raw", s2);
        }

        foreach (var (k, v) in cpu) { Say($"CPU(one backend, no parallel) {k}: median {Median(v):F0} ms of [{string.Join(", ", v.Select(x => x.ToString("F0")))}]"); }
        Say("done");
    }
}
