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

/// <summary>Temporary lab for #11062 (not part of the PR): times the Top Procedures day read cold and warm.</summary>
public sealed class ProcedureStatsDayReadLab
{
    private const int ServerId = -110621;
    private const int Procedures = 6000;
    private static string PurgeResult = "";
    private static string ExtraSet = "";
    private static readonly string RestartPct = Environment.GetEnvironmentVariable("DARLING_LAB_RESTART_PCT") ?? "0.03";

    [Fact]
    public async Task Lab()
    {
        Assert.SkipWhen(Environment.GetEnvironmentVariable("DARLING_LAB") != "1", "lab only");
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG")!;
        var ct = TestContext.Current.CancellationToken;
        var outPath = Path.Combine(Path.GetTempPath(), "lab11062.txt");
        var log = new StringBuilder();
        void Say(string s) { log.AppendLine(s); File.WriteAllText(outPath, log.ToString()); }

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "lab-11062", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await Exec(connection, ProcedureStatsNameIndex.CreateSql, ct);
        var restartIndex = PgTableTuning.Statements.Single(
            s => s.Contains(PgTableTuning.ProcedureStatsServerRestartRowIndexName + " ON", StringComparison.Ordinal));
        await Exec(connection, restartIndex, ct);

        var now = DateTime.UtcNow;
        var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        var seedStart = hour.AddHours(-27);
        var seedEnd = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Unspecified);
        var sw = Stopwatch.StartNew();
        await using (var seed = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle, plan_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads,
     min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, cached_time, last_execution_time, sample_interval_seconds,
     query_plan_digest)
SELECT {ServerId}::bigint * 10000000 + row_number() OVER (), t, {ServerId}, 'lab-11062', 'Db' || (p % 20),
       CASE WHEN p % 50 = 0 THEN NULL ELSE 'dbo' END, 'usp_' || p || '_lab_procedure_name_padding', 'P ',
       '0x' || lpad(to_hex(p), 40, '0'), '0x' || lpad(to_hex(p), 80, '0'),
       1 + (random() * 20)::int, (100 + random() * 4000 * power(p::float8 / {Procedures}, -0.6))::bigint,
       (200 + random() * 9000 * power(p::float8 / {Procedures}, -0.6))::bigint, (random() * 100000)::bigint, (random() * 10)::bigint, (random() * 50)::bigint,
       1, 90 + p, 2, 900 + p, t - interval '1 day', t - interval '10 seconds',
       CASE WHEN random() < {RestartPct} THEN 0 ELSE 300 END,
       CASE WHEN p % 3 = 0 THEN decode(md5(p::text), 'hex') ELSE NULL END
FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(1, {Procedures}) AS p
WHERE random() < 0.93", connection))
        {
            seed.CommandTimeout = 1800;
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seedStart);
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seedEnd);
            await seed.ExecuteNonQueryAsync(ct);
        }

        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.CommandTimeout = 1800;
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seedStart.AddHours(-1));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }

        await Exec(connection, "ANALYZE collect.procedure_stats", ct);
        await Exec(connection, "VACUUM collect.procedure_stats", ct);
        await Exec(connection, "CHECKPOINT", ct);
        var count = await Scalar(connection, "SELECT count(*) FROM collect.procedure_stats", ct);
        var chunks = await Scalar(connection, "SELECT count(*) FROM show_chunks('collect.procedure_stats')", ct);
        var ver = await Scalar(connection, "SELECT version() || ' / timescaledb ' || (SELECT extversion FROM pg_extension WHERE extname='timescaledb')", ct);
        Say($"restartPct={RestartPct} seed {sw.Elapsed.TotalSeconds:F0}s rows={count} chunks={chunks} {ver}");
        var dataDir = (string)(await Scalar(connection, "SHOW data_directory", ct))!;

        var start = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc).AddHours(-24).AddSeconds(-7);
        var end = DateTime.UtcNow;
        Say($"window {start:o} .. {end:o}");
        await RestartAsync(dataDir, connection.ConnectionString, ct);
        Say("purge " + PurgeResult);

        var mode = Environment.GetEnvironmentVariable("DARLING_LAB_MODE") ?? "time";
        var runs = 5;
        foreach (var variant in (Environment.GetEnvironmentVariable("DARLING_LAB_VARIANTS") ?? "").Split('|'))
        {
        ExtraSet = variant;
        Say("variant: [" + variant + "]");
        for (var arm = 0; arm < 1; arm++)
        {
            var armName = arm switch { 0 => "grid full", 1 => "pass1+pass2", _ => "slicer" };
            for (var i = 0; i < runs; i++)
            {
                await RestartAsync(dataDir, connection.ConnectionString, ct);
                await using var viewer = new ViewerDataService(scratch.ConnectionString);
                var t = Stopwatch.StartNew();
                if (arm == 0)
                {
                    var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end, cancellationToken: ct);
                    Say($"cold {armName} #{i}: {t.Elapsed.TotalMilliseconds:F1} ms rows={read.Rows.Count} tier={read.Tier}");
                }
                else if (arm == 1)
                {
                    var (p1, p2) = await TwoPassAsync(viewer, scratch.ConnectionString, start, end, "", ct);
                    Say($"cold {armName} #{i}: pass1 {p1:F1} ms, pass2 {p2:F1} ms");
                }
                else
                {
                    var buckets = await viewer.GetProcStatsSlicerDataAsync(ServerId, start, end, cancellationToken: ct);
                    Say($"cold {armName} #{i}: {t.Elapsed.TotalMilliseconds:F1} ms buckets={buckets.Count}");
                }
            }

            {
                await using var viewer = new ViewerDataService(scratch.ConnectionString);
                for (var i = 0; i < runs + 2; i++)
                {
                    var t = Stopwatch.StartNew();
                    if (arm == 0)
                    {
                        await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end, cancellationToken: ct);
                        Say($"warm {armName} #{i}: {t.Elapsed.TotalMilliseconds:F1} ms");
                    }
                    else if (arm == 1)
                    {
                        var (p1, p2) = await TwoPassAsync(viewer, scratch.ConnectionString, start, end, "", ct);
                        Say($"warm {armName} #{i}: pass1 {p1:F1} ms, pass2 {p2:F1} ms");
                    }
                    else
                    {
                        await viewer.GetProcStatsSlicerDataAsync(ServerId, start, end, cancellationToken: ct);
                        Say($"warm {armName} #{i}: {t.Elapsed.TotalMilliseconds:F1} ms");
                    }
                }
            }
        }

        }

        if (mode == "time")
        {
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            await TwoPassAsync(viewer, scratch.ConnectionString, start, end, "EXPLAIN (ANALYZE, BUFFERS) ", ct, Path.Combine(Path.GetTempPath(), "lab11062-plans.txt"));
        }

        await LiveStoreCleanup.RunAsync(scratch.ConnectionString, true, (_, _) => Task.CompletedTask);
    }

    private static async Task<(double P1, double P2)> TwoPassAsync(ViewerDataService viewer, string cs, DateTime start, DateTime end, string prefix, CancellationToken ct, string? planFile = null)
    {
        var (rollups, coverage, _) = await viewer.ResolveProcedureStatsTierAsync(DateTime.UtcNow, start, ct);
        const string view = TimescaleSupport.ProcedureStatsIoHourlyView;
        var whole = ViewerDataService.ProcSlicerWholeHours(start, end, coverage.HourlyEndCeiling(view, start))!.Value;
        var fromClause = coverage.StitchedRelationSql(view, "f", start, RollupCoverage.StitchTier.Hourly);
        await using var conn = new NpgsqlConnection(cs);
        await conn.OpenAsync(ct);
        await Exec(conn, "SET work_mem = '64MB'", ct);
        if (ExtraSet.Length > 0) { await Exec(conn, ExtraSet, ct); }
        var databaseKeys = new List<string?>();
        var schemaKeys = new List<string?>();
        var objectKeys = new List<string?>();
        var plans = new StringBuilder();
        var sw = Stopwatch.StartNew();
        await using (var winners = new NpgsqlCommand(prefix + ViewerDataService.BuildRankedWinnersSql(fromClause), conn))
        {
            winners.Parameters.AddWithValue(ServerId);
            winners.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            winners.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            winners.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 50 });
            winners.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            winners.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            winners.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
            winners.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
            await using var reader = await winners.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                if (prefix.Length > 0) { plans.AppendLine(reader.GetString(0)); continue; }
                databaseKeys.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
                schemaKeys.Add(reader.IsDBNull(1) ? null : reader.GetString(1));
                objectKeys.Add(reader.IsDBNull(2) ? null : reader.GetString(2));
            }
        }

        var p1 = sw.Elapsed.TotalMilliseconds;
        if (prefix.Length > 0)
        {
            plans.AppendLine("=== PASS 2 follows ===");
            // keys for pass 2 from a plain run
            await using var plain = new NpgsqlCommand(ViewerDataService.BuildRankedWinnersSql(fromClause), conn);
            plain.Parameters.AddWithValue(ServerId);
            plain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            plain.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            plain.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 50 });
            plain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            plain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            plain.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
            plain.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
            await using var r2 = await plain.ExecuteReaderAsync(ct);
            while (await r2.ReadAsync(ct))
            {
                databaseKeys.Add(r2.GetString(0)); schemaKeys.Add(r2.IsDBNull(1) ? null : r2.GetString(1)); objectKeys.Add(r2.GetString(2));
            }
        }

        sw.Restart();
        var (detailSql, detailParameters) = ViewerDataService.BuildRankedWinnersDetail(databaseKeys, schemaKeys, objectKeys);
        await using var detail = new NpgsqlCommand(prefix + detailSql, conn);
        detail.Parameters.AddWithValue(ServerId);
        detail.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        detail.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        foreach (var p in detailParameters) { detail.Parameters.Add(p); }
        await using var dr = await detail.ExecuteReaderAsync(ct);
        while (await dr.ReadAsync(ct)) { if (prefix.Length > 0) { plans.AppendLine(dr.GetString(0)); } }
        var p2 = sw.Elapsed.TotalMilliseconds;
        if (planFile is not null) { File.WriteAllText(planFile, plans.ToString()); }
        return (p1, p2);
    }

    [System.Runtime.InteropServices.DllImport("ntdll.dll")] private static extern int NtSetSystemInformation(int cls, IntPtr info, int len);
    [System.Runtime.InteropServices.DllImport("advapi32.dll", SetLastError = true)] private static extern bool OpenProcessToken(IntPtr p, uint acc, out IntPtr tok);
    [System.Runtime.InteropServices.DllImport("advapi32.dll", SetLastError = true, CharSet = System.Runtime.InteropServices.CharSet.Unicode)] private static extern bool LookupPrivilegeValue(string? sys, string name, out long luid);
    [System.Runtime.InteropServices.DllImport("advapi32.dll", SetLastError = true)] private static extern bool AdjustTokenPrivileges(IntPtr tok, bool dis, ref Tp tp, int len, IntPtr prev, IntPtr ret);
    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Sequential, Pack = 1)] private struct Tp { public int Count; public long Luid; public int Attr; }

    private static string PurgeOsCache()
    {
        OpenProcessToken(Process.GetCurrentProcess().Handle, 0x28, out var tok);
        LookupPrivilegeValue(null, "SeProfileSingleProcessPrivilege", out var luid);
        var tp = new Tp { Count = 1, Luid = luid, Attr = 2 };
        AdjustTokenPrivileges(tok, false, ref tp, 0, IntPtr.Zero, IntPtr.Zero);
        var m = System.Runtime.InteropServices.Marshal.AllocHGlobal(4);
        System.Runtime.InteropServices.Marshal.WriteInt32(m, 3);
        var flush = NtSetSystemInformation(80, m, 4);
        System.Runtime.InteropServices.Marshal.WriteInt32(m, 4);
        var purge = NtSetSystemInformation(80, m, 4);
        return $"flush=0x{flush:X} purge=0x{purge:X}";
    }

    private static async Task RestartAsync(string dataDir, string cs, CancellationToken ct)
    {
        NpgsqlConnection.ClearAllPools();
        var root = Path.GetDirectoryName(dataDir.TrimEnd('/', (char)92))!;
        var bin = Path.Combine(root, "pgsql", "bin", "pg_ctl.exe");
        foreach (var verb in new[] { $"stop -D \"{dataDir}\" -w -s -t 120", $"start -D \"{dataDir}\" -w -s -t 120 -l \"{Path.Combine(root, "pg-restart.log")}\"" })
        {
            if (verb.StartsWith("start", StringComparison.Ordinal) && Environment.GetEnvironmentVariable("DARLING_LAB_NOPURGE") != "1") { PurgeResult = PurgeOsCache(); }
            var psi = new ProcessStartInfo(bin, verb) { UseShellExecute = true, WindowStyle = ProcessWindowStyle.Hidden };
            using var p = Process.Start(psi)!;
            Assert.True(p.WaitForExit(150000), "pg_ctl did not return");
        }

        for (var i = 0; i < 100; i++)
        {
            try
            {
                await using var c = new NpgsqlConnection(cs);
                await c.OpenAsync(ct);
                await Exec(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);
                return;
            }
            catch (NpgsqlException) { await Task.Delay(300, ct); }
        }

        Assert.Fail("store did not come back");
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        cmd.CommandTimeout = 1800;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> Scalar(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        return await cmd.ExecuteScalarAsync(ct);
    }
}
