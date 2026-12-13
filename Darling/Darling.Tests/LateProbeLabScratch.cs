using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

[Collection("gap-cache-serial")]
public sealed class LateProbeLabScratch
{
    [Fact]
    public async Task Lab()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        var sid = QueryStoreIntervalWideBelowFloorLiveTests.ServerId;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@server_id, 'lab', 'lab', TRUE, 16, now(), now()) ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", null, ct);
        var start = LiveClock.NowNotAfterReal().AddHours(-24);
        start = start.AddTicks(-(start.Ticks % TimeSpan.TicksPerSecond));
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = sid, ServerName = "lab-host", CollectionTime = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "lab", Host = "lab-host" }, ConnectionString = "Server=lab-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 }, StorageName = "lab-host", ServerId = sid, EngineEdition = 3,
        };
        var found = int.Parse(Environment.GetEnvironmentVariable("LAB_FOUND") ?? "1500", CultureInfo.InvariantCulture);
        var unfound = int.Parse(Environment.GetEnvironmentVariable("LAB_UNFOUND") ?? "8000", CultureInfo.InvariantCulture);
        long interval = 9000;
        async Task Batch(int from, int count, DateTime first, TimeSpan firstSnap)
        {
            for (var off = 0; off < count; off += 500)
            {
                interval++;
                List<QueryStoreCollector.Row> Rows(long k)
                {
                    var l = new List<QueryStoreCollector.Row>();
                    for (var i = off; i < Math.Min(off + 500, count); i++)
                    {
                        long q = from + i;
                        l.Add(new QueryStoreCollector.Row
                        {
                            DatabaseName = "labdb", QueryId = q, PlanId = q, ExecutionTypeDesc = "Regular", FirstExecutionTime = first,
                            LastExecutionTime = first.AddMinutes(30), QueryHash = "0x" + q.ToString("X8", CultureInfo.InvariantCulture),
                            QueryPlanHash = "0x" + q.ToString("X8", CultureInfo.InvariantCulture), QueryText = "SELECT " + q,
                            ExecutionCount = 5 * k, AvgCpuTimeUs = 1000, AvgDurationUs = 2000, AvgLogicalIoReads = 10, IsForcedPlan = false,
                            ForceFailureCount = 0, RuntimeStatsIntervalId = interval, IntervalStartTimeUtc = first,
                        });
                    }
                    return l;
                }
                await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, Rows(1), server, first + firstSnap, context, ct);
                await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, Rows(3), server, first.AddMinutes(50), context, ct);
            }
        }
        await Batch(0, found, start.AddHours(10), TimeSpan.FromMinutes(20));
        await Batch(100000, unfound, start.AddHours(10).AddMinutes(30), TimeSpan.FromMinutes(20));
        var end = start.AddHours(10).AddMinutes(35);
        await connection.ReloadTypesAsync(ct);
        var late = QueryStoreRegressionBaseline.AsOfLateSelectSql("$1", "$2", "$3");
        var newSql = "SELECT count(*), count(*) FILTER (WHERE from_after_end) FROM (" + late + ") q";
        var oldLate = System.Text.RegularExpressions.Regex.Replace(late, @"WITH m AS MATERIALIZED \(.*?GROUP BY d\.database_name\s+\)", "", System.Text.RegularExpressions.RegexOptions.Singleline);
        oldLate = oldLate.Replace("LEFT JOIN m ON m.database_name = w.database_name", "", StringComparison.Ordinal);
        oldLate = System.Text.RegularExpressions.Regex.Replace(oldLate, @"WHERE w\.first_execution_time <= m\.max_fet\s+AND\s+s\.server_id", "WHERE s.server_id");
        Assert.NotEqual(late, oldLate);
        var oldSql = "SELECT count(*), count(*) FILTER (WHERE from_after_end) FROM (" + oldLate + ") q";
        var sb = new System.Text.StringBuilder();
        foreach (var (label, sql) in new[] { ("OLD", oldSql), ("NEW", newSql) })
        {
            for (var run = 0; run < 3; run++)
            {
                await using var cmd = new NpgsqlCommand((run == 2 ? "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY ON) " : "") + sql, connection);
                cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = sid });
                cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
                await using var r = await cmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct))
                {
                    sb.AppendLine(label + " run" + run + ": " + (run == 2 ? r.GetString(0) : r.GetInt64(0) + " late, " + r.GetInt64(1) + " from_after_end"));
                }
            }
        }
        File.WriteAllText("lab.txt", sb.ToString());
    }
}
