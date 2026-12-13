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

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to CREATE and DROP its own database through
   ScratchPostgres and works entirely inside it. It runs only with PM_TIMING_HARNESS=1. */
[Collection("timing")]
public sealed class QueryStoreComparisonLabHarness
{
    private const int ServerId = -11493;

    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 (and DARLING_TEST_PG) to run the #11493 timing harness.");
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string.");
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
        var days = 10.5;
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
        /* One 60-minute capture per database every twelve hours, so the edge margin narrows as it does on a store that reports its length, and a
           coverage claim that starts before the seed, as a store that has been filling for longer does. */
        await Exec(connection, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT 114930 + row_number() OVER (), c, " + ServerId + @", 'lab', 'db' || d, 60
FROM generate_series(0, 3) AS dbs(d)
CROSS JOIN generate_series(now()::timestamp - interval '9 days', now()::timestamp, interval '12 hours') AS caps(c)", ct);
        await Exec(connection, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = now()::timestamp - interval '12 days' WHERE server_id = " + ServerId, ct);

        /* #11493 text step: query_store_text holds a text of a few kilobytes for every query_id, as a store does once the text moved to it, so the
           statement that joins text for every row of a period pays a lookup and a detoast for each. */
        await Exec(connection, @"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
SELECT DISTINCT server_id, database_name, query_id, repeat(md5(query_id::text || database_name), 200), now()
FROM collect.query_store_stats
WHERE server_id = " + ServerId, ct);
        await Exec(connection, "ANALYZE collect.query_store_text", ct);

        var dev = QueryStoreComparisonReferenceSql.Sql;
        var rawNew = ViewerDataService.QueryStoreComparisonSql;
        /* The table statement's two window CTEs with the reference tail (text joined before the cut) and with the product's tail, to time the
           text step alone on the table path. The margin is the 60 minute interval's, as the store reports it above. */
        var margin = QueryStoreIntervalWide.EdgeMarginFor(TimeSpan.FromMinutes(60));
        var tableNew = ViewerDataService.QueryStoreComparisonTableSql(true, margin, true, margin);
        var tableOld = tableNew[..tableNew.IndexOf("top_current AS (", StringComparison.Ordinal)]
            + dev[dev.IndexOf("top_current AS (", StringComparison.Ordinal)..];
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var curStart = top.AddHours(-24);
        var curEnd = top;
        var picks = new (string Name, DateTime S, DateTime E, DateTime BS, DateTime BE)[]
        {
            ("Yesterday", curStart, curEnd, curStart.AddDays(-1), curStart),
            ("Last week", curStart, curEnd, curStart.AddDays(-7), curEnd.AddDays(-7) > curStart ? curStart : curEnd.AddDays(-7)),
        };

        async Task<(double Ms, long N)> RunDev((string Name, DateTime S, DateTime E, DateTime BS, DateTime BE) p) => await RunSql(dev, p);

        async Task<(double Ms, long N)> RunRawNew((string Name, DateTime S, DateTime E, DateTime BS, DateTime BE) p) => await RunSql(rawNew, p);

        async Task<(double Ms, long N)> RunTableOld((string Name, DateTime S, DateTime E, DateTime BS, DateTime BE) p) => await RunSql(tableOld, p);

        async Task<(double Ms, long N)> RunTableNew((string Name, DateTime S, DateTime E, DateTime BS, DateTime BE) p) => await RunSql(tableNew, p);

        async Task<(double Ms, long N)> RunSql(string sql, (string Name, DateTime S, DateTime E, DateTime BS, DateTime BE) p)
        {
            var t = Stopwatch.StartNew();
            await using var cmd = new NpgsqlCommand(sql, connection);
            cmd.CommandTimeout = 300;
            ViewerDataService.AddComparisonParameters(cmd, ServerId, p.S, p.E, p.BS, p.BE);
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            long n = 0;
            await using var rd = await cmd.ExecuteReaderAsync(ct);
            while (await rd.ReadAsync(ct)) { n++; }
            return (t.Elapsed.TotalMilliseconds, n);
        }

        async Task<(double Ms, long N)> RunProduct((string Name, DateTime S, DateTime E, DateTime BS, DateTime BE) p)
        {
            var t = Stopwatch.StartNew();
            var rows = await viewer.GetQueryStoreComparisonAsync(ServerId, p.S, p.E, p.BS, p.BE, null, ct);
            return (t.Elapsed.TotalMilliseconds, rows.Count);
        }

        if (Environment.GetEnvironmentVariable("PM_EXPLAIN") == "1")
        {
            var yesterday = picks[0];
            foreach (var (name, sql) in new[] { ("tableOld", tableOld), ("tableNew", tableNew) })
            {
                await using var ex = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, COSTS ON) " + sql, connection);
                ViewerDataService.AddComparisonParameters(ex, ServerId, yesterday.S, yesterday.E, yesterday.BS, yesterday.BE);
                ex.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
                await using var rd = await ex.ExecuteReaderAsync(ct);
                while (await rd.ReadAsync(ct))
                {
                    var line = rd.GetString(0);
                    if (line.Contains("CTE ", StringComparison.Ordinal) || line.Contains("query_store_text", StringComparison.Ordinal)
                        || line.Contains("Execution Time", StringComparison.Ordinal) || line.Contains("Join", StringComparison.Ordinal)
                        || line.Contains("Nested Loop", StringComparison.Ordinal) || line.Contains("Aggregate", StringComparison.Ordinal))
                    {
                        L($"EXPLAIN {name}: {line.Trim()}");
                    }
                }
            }
        }

        /* Interleaved: dev, then the product's read, repeated. The first run of each is cold and is reported apart. */
        foreach (var p in picks)
        {
            var devTimes = new List<double>();
            var productTimes = new List<double>();
            var rawNewTimes = new List<double>();
            var tableOldTimes = new List<double>();
            var tableNewTimes = new List<double>();
            long tableOldRows = 0;
            long tableNewRows = 0;
            long rawNewRows = 0;
            long devRows = 0;
            long productRows = 0;
            for (var i = 0; i < 9; i++)
            {
                var d = await RunDev(p);
                var n = await RunProduct(p);
                var r = await RunRawNew(p);
                rawNewTimes.Add(r.Ms);
                rawNewRows = r.N;
                var to = await RunTableOld(p);
                var tn = await RunTableNew(p);
                tableOldTimes.Add(to.Ms);
                tableNewTimes.Add(tn.Ms);
                tableOldRows = to.N;
                tableNewRows = tn.N;
                devTimes.Add(d.Ms);
                productTimes.Add(n.Ms);
                devRows = d.N;
                productRows = n.N;
            }

            string Describe(List<double> t)
            {
                var warm = t.Skip(1).OrderBy(x => x).ToList();
                return $"first={t[0]:F0}ms warm median={warm[warm.Count / 2]:F0} min={warm[0]:F0} max={warm[^1]:F0}";
            }

            L($"TIME pick={p.Name} rows dev={devRows} product={productRows} rawNew={rawNewRows} tableOld={tableOldRows} tableNew={tableNewRows}");
            L($"TIME pick={p.Name} dev: {Describe(devTimes)}");
            L($"TIME pick={p.Name} product: {Describe(productTimes)}");
            L($"TIME pick={p.Name} rawNew (text after the cut, raw dedupe): {Describe(rawNewTimes)}");
            L($"TIME pick={p.Name} table dedupe, text before the cut: {Describe(tableOldTimes)}");
            L($"TIME pick={p.Name} table dedupe, text after the cut: {Describe(tableNewTimes)}");
        }

        File.WriteAllText("qs-lab.txt", log.ToString());
        foreach (var line in log.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            Console.WriteLine("KEEP: " + line.TrimEnd());
        }
    }

    /// <summary>
    /// Prints the two statements the Viewer sends for a 24 hour current window with the key test applied, `$1` to `$6` left as placeholders:
    /// both windows on the table path (a 60 minute interval, so its edge margin) and both on the raw path. Each is gzip + base64 in lines of
    /// 200 characters, `name index text`, so a build run's kept lines carry it whole.
    /// </summary>
    [Fact]
    public void PrintFinalStatements()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_PRINT_STATEMENTS") == "1", "Set PM_PRINT_STATEMENTS=1 to print the statements.");
        var margin = QueryStoreIntervalWide.EdgeMarginFor(TimeSpan.FromMinutes(60));
        var table = QueryStoreSelfStatement.WithComparisonKeyTest(ViewerDataService.QueryStoreComparisonTableSql(true, margin, true, margin));
        var raw = QueryStoreSelfStatement.WithComparisonKeyTest(ViewerDataService.QueryStoreComparisonSql);
        foreach (var (name, sql) in new[] { ("table", table), ("raw", raw) })
        {
            using var packed = new MemoryStream();
            using (var gz = new System.IO.Compression.GZipStream(packed, System.IO.Compression.CompressionLevel.SmallestSize, leaveOpen: true))
            {
                gz.Write(Encoding.UTF8.GetBytes(sql));
            }

            var b64 = Convert.ToBase64String(packed.ToArray());
            for (var i = 0; i * 200 < b64.Length; i++)
            {
                Console.WriteLine($"KEEP: {name} {i} {b64.Substring(i * 200, Math.Min(200, b64.Length - i * 200))}");
            }
        }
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
