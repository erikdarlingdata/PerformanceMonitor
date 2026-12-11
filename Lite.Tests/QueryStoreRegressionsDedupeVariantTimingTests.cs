using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

[Collection("timing")]
/// <summary>
/// #11245: times the regressions statement beside variants of its newest-snapshot-per-interval step (the ROW_NUMBER window it has, an
/// arg_max over a struct payload, and a materialized scan with an arg_max over the collection id joined back) over the store
/// <c>PM_QS_DIR</c> keeps from <see cref="QueryStoreRegressionsArchiveSizeTimingTests"/>, four runs each, alternating, and says whether each
/// variant returns the rows of the statement. Runs only when <c>PM_TIMING_HARNESS</c> is <c>1</c>; <c>PM_TIMING_OUT</c> is the report file.
/// </summary>
public sealed class QueryStoreRegressionsDedupeVariantTimingTests
{
    private const string Key = "(epoch_us(collection_time)::HUGEINT * 4611686018427387904::HUGEINT + COALESCE(execution_count, -1) + 1)";
    private const string Keys = "database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role";
    private const string Where = "WHERE server_id = $1 AND collection_time >= $4 AND collection_time <= $3";

    private static string H1 => $@"WITH latest AS (
  SELECT database_name, query_id, plan_id, execution_type_desc, newest.collection_id AS collection_id, newest.collection_time AS collection_time,
         newest.execution_count AS execution_count, newest.avg_duration_us AS avg_duration_us, newest.avg_cpu_time_us AS avg_cpu_time_us,
         newest.last_execution_time AS last_execution_time, 1 AS rn
  FROM (SELECT database_name, query_id, plan_id, execution_type_desc,
        arg_max({{'collection_id': collection_id, 'collection_time': collection_time, 'execution_count': execution_count, 'avg_duration_us': avg_duration_us, 'avg_cpu_time_us': avg_cpu_time_us, 'last_execution_time': last_execution_time}}, {Key}) AS newest
        FROM v_query_store_stats {Where} GROUP BY {Keys}) g
),
deduped_baseline AS (";

    private static string H2 => $@"WITH src AS MATERIALIZED (
  SELECT collection_id, collection_time, database_name, query_id, plan_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
         runtime_stats_interval_id, first_execution_time, replica_role
  FROM v_query_store_stats {Where}
),
newest_ids AS (
  SELECT arg_max(collection_id, {Key}) AS collection_id FROM src GROUP BY {Keys}
),
latest AS (
  SELECT s.collection_id, s.collection_time, s.database_name, s.query_id, s.plan_id, s.execution_type_desc, s.execution_count, s.avg_duration_us, s.avg_cpu_time_us, s.last_execution_time, 1 AS rn
  FROM src s JOIN newest_ids n ON n.collection_id = s.collection_id
),
deduped_baseline AS (";

    [Fact]
    public async Task Experiment()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "x");
        var dir = Environment.GetEnvironmentVariable("PM_QS_DIR")!;
        var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
        await duckDb.InitializeAsync();
        await duckDb.CreateArchiveViewsAsync();
        var end = DateTime.UtcNow;
        var start = end.AddHours(-168);
        var baseline = start.AddDays(-7);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(new Models.ServerConnection { ServerName = "RegressionsArchiveSrv" }));
        var oldSql = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
        var cut = oldSql.IndexOf("deduped_baseline AS (", StringComparison.Ordinal);
        var tail = oldSql[cut..];
        var variants = new Dictionary<string, string> { ["window"] = oldSql, ["arg_max_struct"] = H1 + tail["deduped_baseline AS (".Length..], ["materialized_id_join"] = H2 + tail["deduped_baseline AS (".Length..] };
        var times = variants.Keys.ToDictionary(k => k, _ => new List<long>());
        var shown = new Dictionary<string, string>();
        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        for (var rep = 0; rep < 4; rep++)
            foreach (var (name, sql) in variants)
            {
                var started = System.Diagnostics.Stopwatch.GetTimestamp();
                using var cmd = connection.CreateCommand();
                cmd.CommandText = LocalDataService.SwapArchiveView(sql, "query_store_stats", "v_query_store_stats");
                foreach (var v in new object[] { serverId, start, end, baseline, 31 }) cmd.Parameters.Add(new DuckDBParameter { Value = v });
                var sb = new System.Text.StringBuilder();
                using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
                while (await reader.ReadAsync(TestContext.Current.CancellationToken))
                    for (var i = 0; i < 39; i++) sb.Append(reader.IsDBNull(i) ? "<n>" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)).Append('|');
                times[name].Add((long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                shown[name] = sb.ToString();
            }
        var report = new System.Text.StringBuilder();
        foreach (var (name, t) in times)
            report.AppendLine($"{name}: median {t.OrderBy(x => x).ElementAt(t.Count / 2)} range {t.Min()}-{t.Max()} runs {string.Join("/", t)} same-rows-as-window {shown[name] == shown["window"]}");
        File.WriteAllText(Environment.GetEnvironmentVariable("PM_TIMING_OUT")!, report.ToString());
    }
}
