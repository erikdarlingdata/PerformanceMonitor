using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: scratch lab for #10177, mints its own database. Removed before the PR is final. */
public sealed class Lab10177Scratch
{
    private const int ServerId = -10177;
    private const string OutPath = "C:/runner/lab10177-out.txt";

    private const string Candidate = """
        WITH keys AS (
            SELECT database_name, schema_name, object_name, SUM(e) AS el
            FROM (
                SELECT database_name, schema_name, object_name, delta_elapsed_time AS e, delta_execution_count AS x
                FROM procedure_stats WHERE server_id = $1 AND collection_time > $2 AND collection_time < $6
                UNION ALL
                SELECT database_name, schema_name, object_name, elapsed_time_sum, execution_count_sum
                FROM procedure_stats_io_hourly WHERE server_id = $1 AND bucket >= $6 AND bucket < $7
                UNION ALL
                SELECT database_name, schema_name, object_name, delta_elapsed_time, delta_execution_count
                FROM procedure_stats WHERE server_id = $1 AND collection_time >= $6 AND collection_time < $7 AND sample_interval_seconds = 0
                UNION ALL
                SELECT database_name, schema_name, object_name, delta_elapsed_time, delta_execution_count
                FROM procedure_stats WHERE server_id = $1 AND collection_time >= $7 AND collection_time <= $3
            ) u
            GROUP BY database_name, schema_name, object_name
            HAVING SUM(x) > 0 OR SUM(e) > 0
            ORDER BY SUM(e) DESC LIMIT $4)
        SELECT w.database_name, w.schema_name, w.object_name, r.object_type, r.ex, r.cpu, r.el
        FROM keys w
        CROSS JOIN LATERAL (
            SELECT object_type, CAST(SUM(delta_execution_count) AS bigint) AS ex, CAST(SUM(delta_worker_time) AS bigint) AS cpu,
                   CAST(SUM(delta_elapsed_time) AS bigint) AS el,
                   CAST(SUM(delta_logical_reads) AS bigint) AS lr, MIN(min_worker_time) a, MAX(max_worker_time) b, MIN(min_elapsed_time) c, MAX(max_elapsed_time) d,
                   MAX(cached_time) ct, MAX(last_execution_time) lt, MAX(sql_handle) sh, MAX(plan_handle) ph,
                   bool_or(query_plan_xml IS NOT NULL OR query_plan_digest IS NOT NULL OR query_plan_xml_bytes IS NOT NULL) hp
            FROM procedure_stats p
            WHERE p.server_id = $1 AND p.database_name = w.database_name
            AND   COALESCE(NULLIF(p.schema_name, '') || '.', '') || p.object_name = COALESCE(NULLIF(w.schema_name, '') || '.', '') || w.object_name
            AND   p.collection_time > $2 AND p.collection_time <= $3
            GROUP BY object_type) r
        ORDER BY r.el DESC LIMIT $4
        """;

    [Fact]
    public async Task Lab()
    {
        var sb = new StringBuilder();
        try { await LabCore(sb); }
        catch (Exception ex) when (ex is not Xunit.Sdk.XunitException)
        {
            sb.AppendLine("EXCEPTION " + ex.GetType().Name + " " + ex.Message.Replace((char)10, (char)32) + " " + (ex.StackTrace ?? "").Replace((char)10, (char)32));
        }

        await File.WriteAllTextAsync(OutPath, sb.ToString());
        Assert.Fail("Total: lab output lines " + sb.ToString().Split((char)10).Length);
    }

    private static async Task ExecAsync(NpgsqlConnection c, string sql, System.Threading.CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> ScalarAsync(NpgsqlConnection c, string sql, System.Threading.CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        return Convert.ToString(await cmd.ExecuteScalarAsync(ct)) ?? "";
    }

    private async Task LabCore(StringBuilder sb)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "needs DARLING_TEST_PG");
        var ct = TestContext.Current.CancellationToken;
        var div = int.Parse(Environment.GetEnvironmentVariable("LAB_DIV") ?? "40"); var procs = int.Parse(Environment.GetEnvironmentVariable("LAB_PROCS") ?? "600");
        void Say(string s) { sb.AppendLine(s); File.WriteAllText(OutPath, sb.ToString()); }

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "lab10177", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await ExecAsync(connection, ProcedureStatsNameIndex.CreateSql, ct);
        Say("server " + await ScalarAsync(connection, "SHOW server_version", ct) + " procs " + procs);

        var now = DateTime.UtcNow;
        var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        var first = hour.AddHours(-27);
        var last = hour.AddMinutes(-1);
        var sw = Stopwatch.StartNew();
        /* weight: proc p runs in a sweep with probability ~ 1/(1+p/40): a few hot procedures, a long tail. */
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
WHERE (hashtext(t::text || ':' || p) & 1023) < (1024 * 1.0 / (1 + p / {div}.0))", ct);
        Say($"seed: {sw.ElapsedMilliseconds} ms rows " + await ScalarAsync(connection, "SELECT count(*) FROM collect.procedure_stats", ct));
        sw.Restart();
        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{first.AddDays(-1):yyyy-MM-dd}'::timestamp, '{hour.AddHours(1):yyyy-MM-dd HH:mm:ss}'::timestamp)", ct);
        }

        await ExecAsync(connection, "ANALYZE", ct);
        Say($"refresh+analyze: {sw.ElapsedMilliseconds} ms; chunks " + await ScalarAsync(connection, "SELECT count(*) || ' compressed ' || count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks WHERE hypertable_name='procedure_stats'", ct)
            + " name index " + await ScalarAsync(connection, "SELECT count(*) FROM pg_indexes WHERE indexname = '" + ProcedureStatsNameIndex.IndexName + "'", ct));

        var end = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-3), DateTimeKind.Unspecified);
        var start = end.AddDays(-1).AddMinutes(-7);
        var ws = hour.AddDays(-1).AddHours(0);
        ws = new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0).AddHours(1);
        var we = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        for (var i = 0; i < 4; i++)
        {
            sw.Restart();
            var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end, cancellationToken: ct);
            Say($"dev viewer grid read #{i + 1}: {sw.ElapsedMilliseconds} ms rows {read.Rows.Count} tier {read.Tier}");
        }

        string Params() => "";
        NpgsqlCommand Cmd(string sql, bool candidate)
        {
            var c = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
            c.Parameters.AddWithValue(ServerId);
            c.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, start);
            c.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
            c.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, 50);
            if (!candidate)
            {
                c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
                c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
            }
            else
            {
                c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
                c.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, ws);
                c.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, we);
            }

            return c;
        }

        var devSql = ViewerDataService.TopProceduresSql.Replace("/*TAG:object:database_name,schema_name,object_name*/", "");
        var candSql = "SET LOCAL x.y = 1;";
        _ = Params();
        _ = candSql;
        for (var i = 0; i < 4; i++)
        {
            sw.Restart();
            await using (var c = Cmd(devSql, false)) { await using var r = await c.ExecuteReaderAsync(ct); var n = 0; while (await r.ReadAsync(ct)) { n++; } Say($"dev sql #{i + 1}: {sw.ElapsedMilliseconds} ms rows {n}"); }
            sw.Restart();
            await using (var c = Cmd(Candidate, true)) { await using var r = await c.ExecuteReaderAsync(ct); var n = 0; while (await r.ReadAsync(ct)) { n++; } Say($"candidate sql #{i + 1}: {sw.ElapsedMilliseconds} ms rows {n}"); }
        }

        foreach (var setting in new[] { "SET LOCAL work_mem = '64MB'", "SET LOCAL work_mem = '64MB'; SET LOCAL parallel_tuple_cost = 0.01", "SET LOCAL work_mem = '256MB'" })
        {
            for (var i = 0; i < 3; i++)
            {
                await using var tx = await connection.BeginTransactionAsync(ct);
                await ExecAsync(connection, setting, ct);
                sw.Restart();
                await using (var c = Cmd(devSql, false)) { c.Transaction = tx; await using var r = await c.ExecuteReaderAsync(ct); var n = 0; while (await r.ReadAsync(ct)) { n++; } Say($"dev sql under [{setting}] #{i + 1}: {sw.ElapsedMilliseconds} ms rows {n}"); }
                if (i == 2)
                {
                    await using var ec = Cmd("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " + devSql, false); ec.Transaction = tx;
                    await using var er = await ec.ExecuteReaderAsync(ct);
                    var lines = new System.Collections.Generic.List<string>();
                    while (await er.ReadAsync(ct)) { lines.Add(er.GetString(0)); }
                    Say("EXPLAIN [" + setting + "]: " + string.Join(" | ", lines.Where(l => l.Contains("Execution Time") || l.Contains("temp") || l.Contains("Workers Launched") || l.Contains("Batches") || l.Contains("Sort Method")).Take(12).Select(l => l.Trim())));
                }

                await tx.RollbackAsync(ct);
            }
        }

        /* the rows, ranked identically? */
        string Keys(NpgsqlCommand c, int ki)
        {
            using var r = c.ExecuteReader();
            var l = new System.Collections.Generic.List<string>();
            while (r.Read()) { l.Add(r.GetString(0) + "." + r.GetString(2) + ":" + r.GetInt64(ki)); }
            return string.Join(",", l);
        }

        var devKeys = Keys(Cmd(devSql, false), 6);
        var candKeys = Keys(Cmd(Candidate, true), 6);
        Say("rank identical: " + (devKeys == candKeys) + " (" + devKeys.Length + ")");

        foreach (var (name, sql, cand) in new[] { ("dev", devSql, false), ("candidate", Candidate, true) })
        {
            await using var c = Cmd("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " + sql, connection == null ? cand : cand);
            await using var r = await c.ExecuteReaderAsync(ct);
            var lines = new System.Collections.Generic.List<string>();
            while (await r.ReadAsync(ct)) { lines.Add(r.GetString(0)); }
            Say("EXPLAIN " + name + ": " + string.Join(" | ", lines.Where(l => l.Contains("Execution Time") || l.Contains("Scan") || l.Contains("Buffers") || l.Contains("Workers Launched")).Take(24).Select(l => l.Trim())));
        }
    }
}
