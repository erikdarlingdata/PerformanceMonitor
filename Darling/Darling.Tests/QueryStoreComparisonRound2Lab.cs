using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to CREATE and DROP its own database through
   ScratchPostgres and works entirely inside it. It runs only with PM_TIMING_HARNESS=1. #11493 round 2 lab: times the candidates against the
   head of #11531 on a store sized for the effects, cold (after a PostgreSQL restart) and warm. */
[Collection("timing")]
public sealed class QueryStoreComparisonRound2Lab
{
    private const int ServerId = -11493;
    private const int Hours = 50;
    private const int PerInterval = 8000;
    private const int Pairs = 36000;
    private const int Snaps = 5;
    private const int OtherServers = 9;

    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 (and DARLING_TEST_PG) to run the #11493 round 2 lab.");
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string.");
        var part = Environment.GetEnvironmentVariable("LAB_PART") ?? "table";
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var cs = scratch.ConnectionString;
        await using var seed = new NpgsqlConnection(cs);
        await seed.OpenAsync(ct);
        await PgMigrations.MigrateAsync(seed, ct);

        var now = DateTime.UtcNow;
        var top = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        var sw = Stopwatch.StartNew();
        await SeedAsync(seed, cs, top, ct);
        K($"seed done in {sw.Elapsed.TotalSeconds:F0}s raw={await Scalar(seed, "SELECT count(*) FROM collect.query_store_stats WHERE server_id = " + ServerId, ct)} wide={await Scalar(seed, "SELECT count(*) FROM collect.query_store_interval_wide", ct)}");
        await Exec(seed, "ANALYZE collect.query_store_stats; ANALYZE collect.query_store_interval_wide; ANALYZE collect.query_store_text", ct);
        Console.WriteLine("INDEXES wide: " + string.Join(" || ", await Texts(seed, "SELECT indexdef FROM pg_indexes WHERE schemaname = 'collect' AND tablename LIKE 'query_store_interval_wide%' AND tablename NOT LIKE '%coverage%' AND tablename NOT LIKE '%pending%'", ct)));
        Console.WriteLine("INDEXES raw: " + string.Join(" || ", await Texts(seed, "SELECT indexdef FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'query_store_stats'", ct)));
        Console.WriteLine("PARTITIONS wide: " + string.Join(", ", await Texts(seed, "SELECT c.relname || ':' || c.relkind::text FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = 'collect.query_store_interval_wide'::regclass", ct)));

        var margin = QueryStoreIntervalWide.EdgeMarginFor(TimeSpan.FromMinutes(60));
        var table0 = ViewerDataService.QueryStoreComparisonTableSql(true, margin, true, margin);
        var raw0 = ViewerDataService.QueryStoreComparisonSql;
        var curStart = top.AddHours(-24);
        var window = (S: curStart, E: top, BS: curStart.AddDays(-1), BE: curStart);

        if (part == "confirm")
        {
            /* One process, one variant at a time and nothing else running on the box: the baseline and the winners of the two parallel parts. */
            await Exec(seed, "CREATE INDEX ix_query_store_interval_wide_server_first_exec ON collect.query_store_interval_wide (server_id, first_execution_time); CREATE INDEX ix_query_store_interval_wide_collection_time_brin ON collect.query_store_interval_wide USING brin (collection_time) WITH (autosummarize = off); ANALYZE collect.query_store_interval_wide", ct);
            var tableRows = new List<string>();
            await Variant("T0 table baseline", table0, cs, baseCs!, window, tableRows, ct);
            await Variant("T2 table one pass", OnePass(table0), cs, baseCs!, window, tableRows, ct);
            await Variant("T3 table one pass, BRIN not usable for the window bound", NoBrin(OnePass(table0)), cs, baseCs!, window, tableRows, ct);
            var rawRows = new List<string>();
            await Variant("R0 raw baseline", raw0, cs, baseCs!, window, rawRows, ct);
            await Variant("R2 raw one pass", OnePass(raw0), cs, baseCs!, window, rawRows, ct);
            await Variant("R2b raw one pass + materialized", Materialize(OnePass(raw0)), cs, baseCs!, window, rawRows, ct);
        }
        else if (part == "table")
        {
            var baseRows = new List<string>();
            /* The indexes a store builds in the background after the service is up: the BRIN on collection_time (QueryStoreIntervalWideBrinIndex)
               and the (server_id, first_execution_time) btree (QueryStoreBackgroundIndexes.WideServerFirstExec). Built on the parent, not
               CONCURRENTLY, which a partitioned table refuses. */
            await Exec(seed, "CREATE INDEX ix_query_store_interval_wide_server_first_exec ON collect.query_store_interval_wide (server_id, first_execution_time); CREATE INDEX ix_query_store_interval_wide_collection_time_brin ON collect.query_store_interval_wide USING brin (collection_time) WITH (autosummarize = off); ANALYZE collect.query_store_interval_wide", ct);
            K("field indexes built at " + sw.Elapsed.TotalSeconds.ToString("F0", CultureInfo.InvariantCulture) + "s");
            await HotProbe(cs, "before the server_id, collection_time btree", ct);
            await Variant("T0 table baseline", table0, cs, baseCs!, window, baseRows, ct);
            await Variant("T2 table one pass", OnePass(table0), cs, baseCs!, window, baseRows, ct);
            await using (var indexConnection = await OpenAsync(cs, ct))
            {
                await Exec(indexConnection, "CREATE INDEX lab_wide_server_time ON collect.query_store_interval_wide (server_id, collection_time); ANALYZE collect.query_store_interval_wide", ct);
            }

            await HotProbe(cs, "with the server_id, collection_time btree", ct);
            K("index built in " + sw.Elapsed.TotalSeconds.ToString("F0", CultureInfo.InvariantCulture) + "s total");
            await Variant("T1 table baseline + server index", table0, cs, baseCs!, window, baseRows, ct);
            await Variant("T12 table one pass + server index", OnePass(table0), cs, baseCs!, window, baseRows, ct);
        }
        else
        {
            var baseRows = new List<string>();
            await Variant("R0 raw baseline", raw0, cs, baseCs!, window, baseRows, ct);
            await Variant("R2 raw one pass", OnePass(raw0), cs, baseCs!, window, baseRows, ct);
            await Variant("R3a raw partition keys reordered", Reorder(raw0), cs, baseCs!, window, baseRows, ct);
            await Variant("R3b raw window rows materialized", Materialize(raw0), cs, baseCs!, window, baseRows, ct);
            await Variant("R2a one pass + reordered", Reorder(OnePass(raw0)), cs, baseCs!, window, baseRows, ct);
            await Variant("R2b one pass + materialized", Materialize(OnePass(raw0)), cs, baseCs!, window, baseRows, ct);
        }
    }

    /// <summary>Prints the two statements the Viewer sends for a 24 hour current window with the key test applied, `$1` to `$6` left as placeholders: both windows on the table path (a 60 minute interval, so its edge margin) and both on the raw path.</summary>
    [Fact]
    public void PrintFinalStatements()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_PRINT_STATEMENTS") == "1", "Set PM_PRINT_STATEMENTS=1 to print the statements.");
        var margin = QueryStoreIntervalWide.EdgeMarginFor(TimeSpan.FromMinutes(60));
        var table = QueryStoreSelfStatement.WithComparisonKeyTest(ViewerDataService.QueryStoreComparisonTableSql(true, margin, true, margin));
        var raw = QueryStoreSelfStatement.WithComparisonKeyTest(ViewerDataService.QueryStoreComparisonSql);
        foreach (var (name, sql) in new[] { ("table", table), ("raw", raw) })
        {
            foreach (var line in sql.Split('\n'))
            {
                Console.WriteLine($"STMT [{name}] {line.TrimEnd()}");
            }
        }
    }

    /// <summary>The upsert rewrites collection_time and the counts of an open interval's row. Counts how many of 2000 such updates stay heap-only (HOT) in a rolled-back transaction.</summary>
    private static async Task HotProbe(string cs, string label, CancellationToken ct)
    {
        await using var c = await OpenAsync(cs, ct);
        await Exec(c, "BEGIN", ct);
        await Exec(c, "UPDATE collect.query_store_interval_wide SET collection_time = collection_time + interval '1 minute', execution_count = execution_count + 1 WHERE server_id = " + ServerId + " AND runtime_stats_interval_id = 1010", ct);
        var upd = await Scalar(c, "SELECT COALESCE(sum(n_tup_upd), 0) FROM pg_stat_xact_all_tables WHERE schemaname = 'collect' AND relname LIKE 'query_store_interval_wide%'", ct);
        var hot = await Scalar(c, "SELECT COALESCE(sum(n_tup_hot_upd), 0) FROM pg_stat_xact_all_tables WHERE schemaname = 'collect' AND relname LIKE 'query_store_interval_wide%'", ct);
        await Exec(c, "ROLLBACK", ct);
        K($"HOT probe {label}: updates={upd} hot={hot}");
    }

    private static void K(string line)
    {
        Console.WriteLine("KEEP: " + line);
    }

    /* #11493: the candidate that reads each period's deduped rows once. current_ids / baseline_ids (per database, hash and query id) come
       first, and the top-100 cut is taken from their per-id counts, so the ids sum to the per-hash counts the cut sorts. */
    private static string OnePass(string sql)
    {
        var topCurrent = sql.IndexOf("top_current AS (", StringComparison.Ordinal);
        var topHashes = sql.IndexOf("top_hashes AS (", StringComparison.Ordinal);
        var currentIds = sql.IndexOf("current_ids AS (", StringComparison.Ordinal);
        var currentKept = sql.IndexOf("current_kept AS MATERIALIZED (", StringComparison.Ordinal);
        var baselineIds = sql.IndexOf("baseline_ids AS (", StringComparison.Ordinal);
        var baselineKept = sql.IndexOf("baseline_kept AS MATERIALIZED (", StringComparison.Ordinal);
        Assert.True(topCurrent > 0 && topHashes > topCurrent && currentIds > topHashes && currentKept > currentIds && baselineIds > currentKept && baselineKept > baselineIds, "markers");
        const string tops = """
            top_current AS (
                SELECT database_name, query_hash
                FROM current_ids
                GROUP BY database_name, query_hash
                ORDER BY SUM(exec_count) DESC, query_hash, database_name
                LIMIT 100
            ),
            top_baseline AS (
                SELECT database_name, query_hash
                FROM baseline_ids
                GROUP BY database_name, query_hash
                ORDER BY SUM(exec_count) DESC, query_hash, database_name
                LIMIT 100
            ),

            """;
        return sql[..topCurrent] + sql[currentIds..currentKept] + sql[baselineIds..baselineKept] + tops + sql[topHashes..currentIds]
            + sql[currentKept..baselineIds] + sql[baselineKept..];
    }

    /* The table's own bound on the window in a form the BRIN index on collection_time cannot match, so only the (server_id, first_execution_time) btree
       serves the arm. The rows are the same: the predicate is the same, written as an expression. */
    private static string NoBrin(string sql)
    {
        var rx = new Regex(@"collection_time > (\$\d) AND collection_time <= (\$\d)(\s+AND   first_execution_time >=)");
        var count = 0;
        var result = rx.Replace(sql, m =>
        {
            count++;
            return $"collection_time + interval '0 seconds' > {m.Groups[1].Value} AND collection_time + interval '0 seconds' <= {m.Groups[2].Value}{m.Groups[3].Value}";
        });
        Assert.Equal(2, count);
        return result;
    }

    private static string Reorder(string sql)
    {
        const string was = "PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role";
        const string now = "PARTITION BY runtime_stats_interval_id, first_execution_time, database_name, query_id, plan_id, execution_type_desc, replica_role";
        Assert.Contains(was, sql);
        return sql.Replace(was, now, StringComparison.Ordinal);
    }

    private static string Materialize(string sql)
    {
        const string cols = "database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role, query_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, collection_time";
        var rx = new Regex(@"deduped_(current|baseline) AS \(\s*(SELECT .*?)FROM query_store_stats(.*?)\n\),", RegexOptions.Singleline);
        var count = 0;
        var result = rx.Replace(sql, m =>
        {
            count++;
            var n = m.Groups[1].Value;
            return $"win_{n} AS MATERIALIZED (\nSELECT {cols} FROM query_store_stats{m.Groups[3].Value}\n),\ndeduped_{n} AS (\n{m.Groups[2].Value}FROM win_{n}\n),";
        });
        Assert.Equal(2, count);
        return result;
    }

    private static async Task Variant(string name, string sql, string cs, string baseCs, (DateTime S, DateTime E, DateTime BS, DateTime BE) w, List<string> baseRows, CancellationToken ct)
    {
        try
        {
            var cold = new List<double>();
            string coldBuffers = "";
            for (var i = 0; i < 4; i++)
            {
                await RestartAsync(baseCs, ct);
                await using var c = await OpenAsync(cs, ct);
                if (i == 0)
                {
                    var (ms, plan) = await ExplainAsync(c, sql, w, ct);
                    cold.Add(ms);
                    coldBuffers = plan.Split('\n').FirstOrDefault(l => l.TrimStart().StartsWith("Buffers:", StringComparison.Ordinal))?.Trim() ?? "";
                    WritePlan(name + " COLD", plan);
                }
                else
                {
                    var (ms, _) = await RunAsync(c, sql, w, ct);
                    cold.Add(ms);
                }
            }

            var warm = new List<double>();
            List<string> rows;
            await using (var c = await OpenAsync(cs, ct))
            {
                (double Ms, List<string> Rows) first = (0, new List<string>());
                for (var i = 0; i < 9; i++)
                {
                    first = await RunAsync(c, sql, w, ct);
                    warm.Add(first.Ms);
                }

                rows = first.Rows;
                var (_, warmPlan) = await ExplainAsync(c, sql, w, ct);
                WritePlan(name + " WARM", warmPlan);
            }

            string eq;
            if (baseRows.Count == 0)
            {
                baseRows.AddRange(rows);
                eq = "base";
            }
            else
            {
                eq = baseRows.SequenceEqual(rows) ? "same" : "DIFFERENT";
            }

            var sortedWarm = warm.OrderBy(x => x).ToList();
            var sortedCold = cold.OrderBy(x => x).ToList();
            K($"{name}: rows={rows.Count} {eq} cold med={sortedCold[sortedCold.Count / 2]:F0} [{string.Join(",", cold.Select(x => x.ToString("F0", CultureInfo.InvariantCulture)))}] warm med={sortedWarm[4]:F0} min={sortedWarm[0]:F0} max={sortedWarm[^1]:F0} {coldBuffers}");
        }
        catch (Exception ex)
        {
            K($"{name}: FAILED {ex.GetType().Name}: {ex.Message.Replace('\n', ' ')}");
        }
    }

    private static void WritePlan(string name, string plan)
    {
        foreach (var line in plan.Split('\n'))
        {
            Console.WriteLine("PLAN [" + name + "] " + line.TrimEnd());
        }
    }

    private static async Task<NpgsqlConnection> OpenAsync(string cs, CancellationToken ct)
    {
        var c = new NpgsqlConnection(cs);
        await c.OpenAsync(ct);
        await Exec(c, "SET search_path = collect, public", ct);
        return c;
    }

    private static async Task<(double Ms, List<string> Rows)> RunAsync(NpgsqlConnection c, string sql, (DateTime S, DateTime E, DateTime BS, DateTime BE) w, CancellationToken ct)
    {
        var t = Stopwatch.StartNew();
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 600 };
        ViewerDataService.AddComparisonParameters(cmd, ServerId, w.S, w.E, w.BS, w.BE);
        cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
        var rows = new List<string>();
        await using var rd = await cmd.ExecuteReaderAsync(ct);
        while (await rd.ReadAsync(ct))
        {
            var cells = new string[rd.FieldCount];
            for (var i = 0; i < cells.Length; i++)
            {
                cells[i] = rd.IsDBNull(i) ? "<null>" : Convert.ToString(rd.GetValue(i), CultureInfo.InvariantCulture) ?? "";
            }

            rows.Add(string.Join("|", cells));
        }

        var ms = t.Elapsed.TotalMilliseconds;
        rows.Sort(StringComparer.Ordinal);
        return (ms, rows);
    }

    private static async Task<(double Ms, string Plan)> ExplainAsync(NpgsqlConnection c, string sql, (DateTime S, DateTime E, DateTime BS, DateTime BE) w, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " + sql, c) { CommandTimeout = 600 };
        ViewerDataService.AddComparisonParameters(cmd, ServerId, w.S, w.E, w.BS, w.BE);
        cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
        var sb = new StringBuilder();
        var t = Stopwatch.StartNew();
        await using var rd = await cmd.ExecuteReaderAsync(ct);
        while (await rd.ReadAsync(ct))
        {
            sb.AppendLine(rd.GetString(0));
        }

        return (t.Elapsed.TotalMilliseconds, sb.ToString());
    }

    /// <summary>Restarts the lab's PostgreSQL with a large shared_buffers, so a read after it starts with an empty PostgreSQL cache and a read after warming runs from memory.</summary>
    private static async Task RestartAsync(string baseCs, CancellationToken ct)
    {
        NpgsqlConnection.ClearAllPools();
        string data;
        await using (var c = new NpgsqlConnection(baseCs))
        {
            await c.OpenAsync(ct);
            data = Convert.ToString(await new NpgsqlCommand("SHOW data_directory", c).ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
        }

        NpgsqlConnection.ClearAllPools();
        var port = new NpgsqlConnectionStringBuilder(baseCs).Port;
        var rig = Path.GetDirectoryName(data.TrimEnd('/', '\\'))!;
        var ctl = Path.Combine(rig, "pgsql", "bin", "pg_ctl.exe");
        var log = Path.Combine(rig, "pg-lab.log");
        var psi = new ProcessStartInfo("cmd.exe")
        {
            Arguments = $"/c \"\"{ctl}\" restart -D \"{data}\" -w -t 120 -s -l \"{log}\" -o \"-p {port} -c shared_buffers=4GB\" >nul 2>&1 <nul\"",
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        using var p = Process.Start(psi)!;
        await p.WaitForExitAsync(ct);
        Assert.Equal(0, p.ExitCode);
    }

    private static async Task SeedAsync(NpgsqlConnection c, string cs, DateTime top, CancellationToken ct)
    {
        await Exec(c, "SET session_replication_role = replica", ct);
        /* One row through the collector, far outside every window, as the template that gives every other column a valid value. */
        await using var postgres = NpgsqlDataSource.Create(cs);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = "lab", CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "lab", Host = "lab" }, ConnectionString = "Server=lab",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 }, StorageName = "lab", ServerId = ServerId, EngineEdition = 3,
        };
        var old = top.AddDays(-20);
        var row = new QueryStoreCollector.Row
        {
            DatabaseName = "db0", QueryId = 1, PlanId = 10, ExecutionTypeDesc = "Regular", FirstExecutionTime = old, LastExecutionTime = old.AddMinutes(10),
            QueryHash = "0x00000001", QueryPlanHash = "0x0000000A", ExecutionCount = 1, AvgCpuTimeUs = 1, AvgDurationUs = 1, AvgLogicalIoReads = 1,
            ReplicaRole = null, RuntimeStatsIntervalId = 1, IntervalStartTimeUtc = old, IntervalEndTimeUtc = old.AddHours(1),
        };
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, new List<QueryStoreCollector.Row> { row }, server, old.AddMinutes(30), context, ct);
        await Exec(c, "CREATE TEMP TABLE tpl_raw AS SELECT * FROM collect.query_store_stats WHERE server_id = " + ServerId + " LIMIT 1; CREATE TEMP TABLE tpl_wide AS SELECT * FROM collect.query_store_interval_wide WHERE server_id = " + ServerId + " LIMIT 1", ct);
        Assert.Equal(1L, await Scalar(c, "SELECT count(*) FROM tpl_raw", ct));
        Assert.Equal(1L, await Scalar(c, "SELECT count(*) FROM tpl_wide", ct));
        var rawCols = await Texts(c, "SELECT column_name FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_store_stats' AND is_identity = 'NO' AND is_generated = 'NEVER' ORDER BY ordinal_position", ct);
        var wideCols = await Texts(c, "SELECT column_name FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_store_interval_wide' AND is_identity = 'NO' AND is_generated = 'NEVER' ORDER BY ordinal_position", ct);
        var topText = top.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        for (var h = Hours; h >= 1; h--)
        {
            var start = $"(TIMESTAMP '{topText}' - interval '{h} hours')";
            var qid = $"(1 + ((kk.k * 2749 + {h} * 977) % {Pairs}))::bigint";
            string Common(string snap, string final) =>
                $"database_name='db' || ((q.qid / 2) % 6)\nquery_id=q.qid\nplan_id=q.qid * 10\nfirst_execution_time={start}\nlast_execution_time={start} + interval '55 minutes'"
                + $"\nquery_hash='0x' || lpad(to_hex((q.qid / 2)::int), 8, '0')\nquery_plan_hash='0x' || lpad(to_hex((q.qid * 10)::int), 8, '0')"
                + $"\nexecution_count=greatest(1, (1 + ((q.qid * 7919) % 997)) * (1 + {h} % 3) * {snap} / {Snaps})::bigint"
                + $"\navg_cpu_time_us=100 + q.qid % 300\navg_duration_us=300 + q.qid % 700 + {snap}\navg_logical_io_reads=50 + q.qid % 200"
                + $"\nruntime_stats_interval_id={1000 + Hours - h}\ninterval_start_time_utc={start}\ninterval_end_time_utc={start} + interval '1 hour'" + final;
            var rawOver = Common("jj.j", $"\nserver_id={ServerId}\ncollection_time=CASE WHEN jj.j < {Snaps} THEN {start} + jj.j * interval '10 minutes' ELSE {start} + interval '65 minutes' END");
            var wideOver = Common(Snaps.ToString(CultureInfo.InvariantCulture), $"\nserver_id=CASE WHEN sv.s = 0 THEN {ServerId} ELSE -11500 - sv.s END\ncollection_time={start} + interval '65 minutes'");
            var rawSql = Insert("query_store_stats", rawCols, rawOver, "tpl_raw", $"generate_series(0, {PerInterval - 1}) kk(k) CROSS JOIN LATERAL (SELECT {qid} AS qid) q CROSS JOIN generate_series(1, {Snaps}) jj(j)");
            var wideSql = Insert("query_store_interval_wide", wideCols, wideOver, "tpl_wide", $"generate_series(0, {OtherServers}) sv(s) CROSS JOIN generate_series(0, {PerInterval - 1}) kk(k) CROSS JOIN LATERAL (SELECT {qid} AS qid) q");
            await Exec(c, rawSql, ct);
            await Exec(c, wideSql, ct);
        }

        await Exec(c, @"INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
SELECT DISTINCT server_id, database_name, query_id, repeat(md5(query_id::text || database_name), 40), now()
FROM collect.query_store_stats WHERE server_id = " + ServerId, ct);
    }

    private static string Insert(string table, IReadOnlyList<string> cols, string overrides, string template, string from)
    {
        var map = overrides.Split('\n').Select(x => x.Split('=', 2)).ToDictionary(x => x[0], x => x[1]);
        var select = string.Join(", ", cols.Select(col => map.TryGetValue(col, out var e) ? e : "t." + col));
        return $"INSERT INTO collect.{table} ({string.Join(", ", cols)}) SELECT {select} FROM {from} CROSS JOIN {template} t";
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> Scalar(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<List<string>> Texts(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        var list = new List<string>();
        await using var rd = await cmd.ExecuteReaderAsync(ct);
        while (await rd.ReadAsync(ct))
        {
            list.Add(rd.GetString(0));
        }

        return list;
    }
}
