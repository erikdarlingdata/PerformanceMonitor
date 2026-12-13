using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

[Collection("timing")]
public sealed class QueryStoreComparisonLabHarness
{
    private const int ServerId = -11493;

    [Fact]
    public async Task Lab()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "DARLING_TEST_PG");
        var ct = TestContext.Current.CancellationToken;
        var log = new StringBuilder();
        void L(string s) { log.AppendLine(s); }

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        var now = DateTime.UtcNow;
        var top = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        var days = 8.5;
        var hours = (int)(days * 24);
        var sw = Stopwatch.StartNew();
        var context = new CollectorContext { ServerId = ServerId, ServerName = "lab", CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "lab", Host = "lab" }, ConnectionString = "Server=lab",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 }, StorageName = "lab", ServerId = ServerId, EngineEdition = 3,
        };
        const int dbs = 4;
        const int perDb = 150;
        long rows = 0;
        for (var h = hours; h >= 1; h--)
        {
            var start = top.AddHours(-h);
            for (var snap = 0; snap < 5; snap++)
            {
                var ct2 = snap < 4 ? start.AddMinutes(10 + 15 * snap) : start.AddHours(1).AddMinutes(5);
                for (var d = 0; d < dbs; d++)
                {
                    var list = new List<QueryStoreCollector.Row>();
                    for (var q = 0; q < perDb; q++)
                    {
                        var qid = d * 1000 + q + 1;
                        if ((qid * 7 + h * 13) % 10 >= 6)
                        {
                            continue;
                        }

                        var execs = (snap + 1) * (1 + q % 5) * (1 + (h % 3));
                        list.Add(new QueryStoreCollector.Row
                        {
                            DatabaseName = "db" + d, QueryId = qid, PlanId = qid * 10, ExecutionTypeDesc = "Regular",
                            FirstExecutionTime = start, LastExecutionTime = start.AddMinutes(10 + 15 * Math.Min(snap, 3)),
                            QueryHash = "0x" + (qid % 400).ToString("X8", System.Globalization.CultureInfo.InvariantCulture),
                            QueryPlanHash = "0x" + (qid * 10).ToString("X8", System.Globalization.CultureInfo.InvariantCulture),
                            ExecutionCount = execs, AvgCpuTimeUs = 100 + q + h % 7, AvgDurationUs = 300 + q * 2, AvgLogicalIoReads = 50 + q,
                            ReplicaRole = null, RuntimeStatsIntervalId = 1000 + hours - h, IntervalStartTimeUtc = start, IntervalEndTimeUtc = start.AddHours(1),
                        });
                    }

                    if (list.Count > 0)
                    {
                        rows += list.Count;
                        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, list, server, ct2, context, ct);
                    }
                }
            }
        }

        L($"seed: {rows} raw rows in {sw.Elapsed.TotalSeconds:F0}s");
        await Exec(connection, "ANALYZE collect.query_store_stats; ANALYZE collect.query_store_interval_wide", ct);
        L("raw=" + await Scalar(connection, "SELECT count(*) FROM collect.query_store_stats", ct) + " wide=" + await Scalar(connection, "SELECT count(*) FROM collect.query_store_interval_wide", ct));
        await Exec(connection, "SET search_path = collect, public", ct);

        var dev = ViewerDataService.QueryStoreComparisonSql;
        var cut = dev.IndexOf("top_current AS (", StringComparison.Ordinal);
        var tail = dev.Substring(cut);
        const string sel = "database_name, query_id, query_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads";
        const string key = "query_id, plan_id, runtime_stats_interval_id, first_execution_time, database_name, execution_type_desc, replica_role";
        string RawDistinct(string lo, string hi) => $@"SELECT DISTINCT ON ({key}) {sel}, 1 AS rn FROM query_store_stats
            WHERE server_id = $1 AND collection_time > {lo} AND collection_time <= {hi} AND ($6::text[] IS NULL OR database_name = ANY($6))
            ORDER BY {key}, collection_time DESC, execution_count DESC";
        string Wide(string lo, string hi) => $@"SELECT {sel}, 1 AS rn FROM query_store_interval_wide
            WHERE server_id = $1 AND collection_time > {lo} AND collection_time <= {hi}
            AND first_execution_time >= {lo} - {QueryStoreIntervalWide.PurgeEdgeMarginSql} AND first_execution_time <= {hi}
            AND ($6::text[] IS NULL OR database_name = ANY($6))";
        string WideEdge(string lo, string hi) => Wide(lo, hi) + $@"
            UNION ALL
            (SELECT DISTINCT ON ({key}) {sel}, 1 AS rn FROM query_store_stats r
             WHERE r.server_id = $1 AND r.collection_time > {lo} AND r.collection_time <= {hi}
             AND r.collection_time > {hi} - interval '4 hours 10 minutes'
             AND ($6::text[] IS NULL OR r.database_name = ANY($6))
             AND EXISTS (SELECT 1 FROM query_store_interval_wide w WHERE w.server_id = $1 AND w.collection_time > {hi}
                         AND w.first_execution_time <= {hi} AND w.first_execution_time > {hi} - interval '4 hours 10 minutes'
                         AND w.query_id = r.query_id AND w.plan_id = r.plan_id AND w.first_execution_time = r.first_execution_time
                         AND w.database_name IS NOT DISTINCT FROM r.database_name AND w.execution_type_desc IS NOT DISTINCT FROM r.execution_type_desc
                         AND w.replica_role IS NOT DISTINCT FROM r.replica_role AND w.runtime_stats_interval_id IS NOT DISTINCT FROM r.runtime_stats_interval_id)
             ORDER BY {key}, r.collection_time DESC, r.execution_count DESC)";
        string Build(Func<string, string, string> f) =>
            "WITH deduped_current AS (" + f("$2", "$3") + "), deduped_baseline AS (" + f("$4", "$5") + "),\n" + tail;
        var cands = new (string Name, string Sql)[]
        {
            ("A dev", dev),
            ("B distinct-on raw", Build(RawDistinct)),
            ("C wide (no edge)", Build(Wide)),
            ("D wide+raw edge", Build(WideEdge)),
        };

        var curStart = top.AddHours(-24);
        var curEnd = top;
        var picks = new (string Name, DateTime S, DateTime E, DateTime BS, DateTime BE)[]
        {
            ("1d", curStart, curEnd, curStart.AddDays(-1), curStart),
            ("7d", curStart, curEnd, curStart.AddDays(-7), curEnd.AddDays(-7) > curStart ? curStart : curEnd.AddDays(-7)),
            ("empty-baseline", curStart, curEnd, curStart.AddDays(-60), curStart.AddDays(-59)),
            ("current-now-edge", curStart.AddHours(-3), curEnd.AddMinutes(-20), curStart.AddDays(-1).AddHours(-3), curStart.AddHours(-3)),
        };

        async Task<(double Ms, long N)> Run(string sql, (string Name, DateTime S, DateTime E, DateTime BS, DateTime BE) p, string[]? dbf)
        {
            var t = Stopwatch.StartNew();
            await using var cmd = new NpgsqlCommand(sql, connection);
            cmd.CommandTimeout = 300;
            ViewerDataService.AddComparisonParameters(cmd, ServerId, p.S, p.E, p.BS, p.BE);
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(dbf));
            long n = 0;
            await using var rd = await cmd.ExecuteReaderAsync(ct);
            while (await rd.ReadAsync(ct)) { n++; }
            return (t.Elapsed.TotalMilliseconds, n);
        }

        /* equality */
        foreach (var p in picks)
        {
            foreach (var dbf in new string[]?[] { null, new[] { "db1" } })
            {
                foreach (var c in cands.Skip(1))
                {
                    await Exec(connection, "DROP TABLE IF EXISTS pg_temp.ra; DROP TABLE IF EXISTS pg_temp.rb", ct);
                    foreach (var (tbl, sql) in new[] { ("ra", dev), ("rb", c.Sql) })
                    {
                        await using var cmd = new NpgsqlCommand($"CREATE TEMP TABLE {tbl} AS " + sql, connection);
                        ViewerDataService.AddComparisonParameters(cmd, ServerId, p.S, p.E, p.BS, p.BE);
                        cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(dbf));
                        await cmd.ExecuteNonQueryAsync(ct);
                    }

                    var n = await Scalar(connection, "SELECT count(*) FROM ra", ct);
                    var ab = await Scalar(connection, "SELECT count(*) FROM ((SELECT * FROM ra) EXCEPT ALL (SELECT * FROM rb)) d", ct);
                    var ba = await Scalar(connection, "SELECT count(*) FROM ((SELECT * FROM rb) EXCEPT ALL (SELECT * FROM ra)) d", ct);
                    L($"EQ pick={p.Name} db={(dbf == null ? "all" : "db1")} {c.Name}: rows={n} devOnly={ab} candOnly={ba}");
                }
            }
        }

        /* timing */
        foreach (var p in picks.Take(2))
        {
            var times = cands.ToDictionary(c => c.Name, _ => new List<double>());
            for (var i = 0; i < 9; i++)
            {
                foreach (var c in cands)
                {
                    var r = await Run(c.Sql, p, null);
                    times[c.Name].Add(r.Ms);
                }
            }

            foreach (var c in cands)
            {
                var t = times[c.Name];
                var first = t[0];
                var warm = t.Skip(1).OrderBy(x => x).ToList();
                L($"TIME pick={p.Name} {c.Name}: first={first:F0}ms warm median={warm[warm.Count / 2]:F0} min={warm[0]:F0} max={warm[^1]:F0}");
            }
        }

        /* explain of dev */
        foreach (var p in picks.Take(2))
        {
            await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON) " + dev, connection);
            ViewerDataService.AddComparisonParameters(cmd, ServerId, p.S, p.E, p.BS, p.BE);
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            await using var rd = await cmd.ExecuteReaderAsync(ct);
            while (await rd.ReadAsync(ct))
            {
                var line = rd.GetString(0);
                if (line.Contains("Scan on") || line.Contains("Execution Time") || line.Contains("WindowAgg") || line.Contains("Sort Method") || line.Contains("CTE") || line.Contains("Buffers:"))
                {
                    L($"EXPLAIN {p.Name}: {line.Trim()}");
                }
            }
        }

        File.WriteAllText("qs-lab.txt", log.ToString());
        Console.WriteLine(log.ToString());
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> Scalar(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }
}
