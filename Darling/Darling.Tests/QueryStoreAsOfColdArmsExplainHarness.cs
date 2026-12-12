// Scratch harness for #11358: plan shape of the as-of statement at a seeded ratio. Not part of the final diff.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed class QueryStoreAsOfColdArmsExplainHarness
{
    private const int ServerId = QueryStoreIntervalWideBelowFloorLiveTests.ServerId;
    private const string Db = "qsColdArms";
    private const string ServerName = "qscoldarms";

    [Fact]
    public async Task Explain()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        var outPath = Environment.GetEnvironmentVariable("DARLING_EXPLAIN_OUT");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs) || string.IsNullOrEmpty(outPath), "scratch harness");
        var ct = TestContext.Current.CancellationToken;
        var late = int.Parse(Environment.GetEnvironmentVariable("DARLING_EXPLAIN_LATE") ?? "12000", CultureInfo.InvariantCulture);
        var variants = (Environment.GetEnvironmentVariable("DARLING_EXPLAIN_VARIANTS") ?? "base").Split(',');

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = LiveClock.NowNotAfterReal();
        var asOf = now.AddMinutes(-34);
        asOf = asOf.AddTicks(-(asOf.Ticks % TimeSpan.TicksPerSecond));
        var windowStart = asOf.AddHours(-168);
        var baselineStart = asOf.AddHours(-336);

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, $@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@server_id, '{ServerName}', '{ServerName}', TRUE, 16, now(), now())
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", null, ct);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName + "-host", CollectionTime = DateTime.SpecifyKind(now, DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName + "-host" },
            ConnectionString = "Server=" + ServerName + "-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = ServerName + "-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };

        long intervalId = 500_000;
        QueryStoreCollector.Row Row(long queryId, DateTime first, DateTime lastRun, long count, long cpuUs, long interval) => new()
        {
            DatabaseName = Db, QueryId = queryId, PlanId = queryId + 91, ExecutionTypeDesc = "Regular",
            FirstExecutionTime = first, LastExecutionTime = lastRun,
            QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture), QueryPlanHash = "0x" + (queryId + 91).ToString("X8", CultureInfo.InvariantCulture),
            QueryText = "SELECT " + queryId.ToString(CultureInfo.InvariantCulture), ExecutionCount = count, AvgCpuTimeUs = cpuUs, AvgDurationUs = cpuUs * 2, AvgLogicalIoReads = 100,
            IsForcedPlan = false, ForceFailureCount = 0, RuntimeStatsIntervalId = interval, IntervalStartTimeUtc = first.AddMinutes(-10),
        };

        /* Filler: every hour from 19 days back to 5 hours before the end, 40 queries an hour (about 750 queries' worth of days in the table). */
        var filler = new List<QueryStoreCollector.Row>();
        for (var t = now.AddDays(-19); t < asOf.AddHours(-5); t = t.AddHours(1))
        {
            for (var q = 0; q < 40; q++)
            {
                filler.Add(Row(1000 + q, t.AddMinutes(-50), t, 10, t < windowStart ? 1_000 : 5_000, ++intervalId));
            }
        }

        foreach (var batch in filler.GroupBy(r => r.LastExecutionTime!.Value.Date).OrderBy(g => g.Key))
        {
            var collected = batch.Max(r => r.LastExecutionTime!.Value).AddMinutes(10);
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, batch.ToList(), server, DateTime.SpecifyKind(collected, DateTimeKind.Unspecified), context, ct);
        }

        /* Late intervals: first execution inside the 250 minute margin, last execution before the end. 43 percent have a snapshot before the end. */
        var rnd = new Random(11358);
        var lateRows = new List<(QueryStoreCollector.Row First, QueryStoreCollector.Row Second, bool Found)>();
        for (var i = 0; i < late; i++)
        {
            var first = asOf.AddMinutes(-(80 + rnd.Next(0, 160)));
            var id = ++intervalId;
            var q = 100_000 + i;
            lateRows.Add((Row(q, first, first.AddMinutes(45), 20, 4_000, id), Row(q, first, first.AddMinutes(45), 40, 4_000, id), rnd.NextDouble() < 0.43));
        }

        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, lateRows.Where(r => r.Found).Select(r => r.First).ToList(), server,
            DateTime.SpecifyKind(asOf.AddMinutes(-20), DateTimeKind.Unspecified), context, ct);
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, lateRows.Select(r => r.Second).ToList(), server,
            DateTime.SpecifyKind(asOf.AddMinutes(10), DateTimeKind.Unspecified), context, ct);

        await QueryStoreIntervalWideBelowFloorLiveTests.SeedQueryStoreLogAsync(connection, ServerId, now.AddDays(-20), now.AddMinutes(-30), null, null, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ForceFilledSinceAsync(connection, now.AddDays(-20), ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection,
            "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @cutoff WHERE server_id = @server_id", now.AddDays(-20), ct);
        await using (var health = new NpgsqlCommand(@"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT row_number() OVER (), c.c, @server_id, 'qsasof', @db, 60
FROM generate_series(@from::timestamp, @to::timestamp, interval '6 hours') AS c(c)", connection))
        {
            health.Parameters.AddWithValue("server_id", ServerId);
            health.Parameters.AddWithValue("db", Db);
            health.Parameters.AddWithValue("from", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(baselineStart.AddDays(-3), DateTimeKind.Unspecified));
            health.Parameters.AddWithValue("to", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(asOf.AddHours(1), DateTimeKind.Unspecified));
            await health.ExecuteNonQueryAsync(ct);
        }

        await PlanRegressionDaily.RunTickAsync(postgres, now, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, "ANALYZE", null, ct);

        var sb = new StringBuilder();
        foreach (var variant in variants)
        {
            sb.AppendLine("## variant " + variant);
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
            await DarlingQueryStoreRegressionReader.SetReadOnlyAsync(connection, transaction, ct);
            var wide = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, ServerId, baselineStart, asOf, asOf, DarlingDataReader.QueryStoreTopMinWindow,
                120, null, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, ct, splitAtLiteralEnd: true, inTransaction: true);
            Assert.True(wide.UseTable);
            var spans = await QueryStoreRegressionBaseline.ResolveSpansAsync(connection, transaction, ServerId, baselineStart, wide, 120, null, ct);
            var (edgeMargin, longestSpan) = await QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync(
                connection, ServerId, spans.RegularStart < spans.FailureStart ? spans.RegularStart : spans.FailureStart, asOf, 120, ct);
            var plan = await QueryStoreRegressionBaseline.ResolveAsync(
                connection, transaction, ServerId, spans.RegularStart, windowStart, 120, null, ct, windowEnd: asOf, spans: spans, anchored: wide.SplitAtEnd, asOfWholeMargin: edgeMargin);
            spans = QueryStoreRegressionBaseline.WithPlanStart(spans, plan);
            plan = QueryStoreRegressionBaseline.WithArmStarts(plan, spans, wide.ClampedStart, null);
            var sql = DarlingQueryStoreRegressionReader.TableSqlFor(plan, wide.SplitAtEnd);
            if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
            {
                sql = QueryStoreIntervalWide.WithEdgeMargin(sql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
            }

            var liveFloor = QueryStoreRegressionBaseline.LiveFloorFor(longestSpan);
            sql = QueryStoreRegressionBaseline.WithLiveFloor(sql, liveFloor);
            plan = QueryStoreRegressionBaseline.WithMeasuredHighStart(plan, liveFloor);
            sb.AppendLine($"edgeMargin={edgeMargin} recentDays={plan.RecentDays.Length} regularFromLatest={plan.RegularFromLatest} lateRowsSeeded={late}");

            await using (var workMem = new NpgsqlCommand(DarlingQueryStoreRegressionReader.TableReadWorkMemSql, connection) { Transaction = transaction })
            {
                await workMem.ExecuteNonQueryAsync(ct);
            }

            if (variant.Contains("par", StringComparison.Ordinal))
            {
                foreach (var set in new[] { "parallel_setup_cost = 0", "parallel_tuple_cost = 0", "min_parallel_table_scan_size = 0", "min_parallel_index_scan_size = 0" })
                {
                    await using var setCmd = new NpgsqlCommand("SET LOCAL " + set, connection, transaction);
                    await setCmd.ExecuteNonQueryAsync(ct);
                }
            }

            sql = Transform(sql, variant);
            await using (var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql, connection, transaction) { CommandTimeout = 300 })
            {
                DarlingQueryStoreRegressionReader.AddParameters(command, ServerId, windowStart, asOf, DatabaseFilter.All, 15, spans.RegularStart, plan, spans.FailureStart);
                await using var reader = await command.ExecuteReaderAsync(ct);
                var lines = new List<string>();
                while (await reader.ReadAsync(ct))
                {
                    lines.Add(reader.GetString(0));
                }

                var keep = new Regex(@"Gather|Workers Launched|Scan on (?!asof_late|deduped|recent_perf|failure_perf)|Execution Time|Planning Time", RegexOptions.CultureInvariant);
                foreach (var line in lines.Where(l => !l.TrimStart().StartsWith("Buffers", StringComparison.Ordinal) && keep.IsMatch(l)))
                {
                    var compact = Regex.Replace(line.Trim(), @"\(cost=[^)]*\)\s*", "");
                    compact = Regex.Replace(compact, @"\(actual time=([0-9.]+)\.\.([0-9.]+) rows=([0-9.]+) loops=([0-9]+)\)", "[$2ms r=$3 x$4]");
                    sb.AppendLine((line.Length - line.TrimStart().Length).ToString(CultureInfo.InvariantCulture) + " " + (compact.Length > 120 ? compact[..120] : compact));
                }

                sb.AppendLine("buffers(top)=" + lines.FirstOrDefault(l => l.TrimStart().StartsWith("Buffers", StringComparison.Ordinal))?.Trim());
            }

            await transaction.RollbackAsync(ct);
        }

        File.WriteAllText(outPath!, sb.ToString());
    }

    private static string Transform(string sql, string variant) => variant switch
    {
        _ when variant.StartsWith("nocount", StringComparison.Ordinal) =>
            Regex.Replace(sql, @",\s*\(SELECT COUNT\(DISTINCT \(late\.database_name, late\.runtime_stats_interval_id\)\) FROM asof_late AS late WHERE late\.from_after_end\) AS asof_after_end", ""),
        _ => sql,
    };
}
