/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Scratch measurement for #11431 (not kept): times the PLAN_REGRESSION fact pass and the regressed-queries drill-down on a seeded store.</summary>
[Collection("live-postgres")]
public sealed class PlanRegressionHandoverMeasure
{
    private const int ServerId = -431431;
    private const int Queries = 3000;
    private const int Regressed = 150;

    [Fact]
    public async Task Measure()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG.");
        var ct = TestContext.Current.CancellationToken;
        var output = Path.Combine(AppContext.BaseDirectory, "handover-measure.txt");
        var lines = new List<string>();

        await using var seed = new NpgsqlConnection(cs);
        await seed.OpenAsync(ct);
        await using (var path = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, seed)) await path.ExecuteNonQueryAsync(ct);
        await using (var del = new NpgsqlCommand("DELETE FROM query_store_stats WHERE server_id = " + ServerId, seed)) await del.ExecuteNonQueryAsync(ct);
        await using (var del2 = new NpgsqlCommand("DELETE FROM collect.query_store_text WHERE server_id = " + ServerId, seed)) await del2.ExecuteNonQueryAsync(ct);
        try
        {
            var end = DateTime.SpecifyKind(new DateTime(LiveClock.Now().Ticks - (LiveClock.Now().Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);
            var start = end.AddHours(-4);
            var sw = Stopwatch.StartNew();
            await using (var ins = new NpgsqlCommand(@"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time, last_execution_time, query_hash, query_plan_hash,
     execution_count, avg_cpu_time_us, avg_duration_us, is_forced_plan, force_failure_count)
SELECT $1 + row_number() OVER (), t, $2, 'MeasSrv', 'MeasDb' || (q % 4), q, q * 10 + pl, 'Regular', NULL,
       pl * 1000 + n, t, t, t + interval '1 hour', '0xQH' || q, '0xPLAN' || q || '_' || pl,
       100, CASE WHEN pl = 1 AND q <= $3 THEN 500000 ELSE 100000 END, 600000, false, 0
FROM generate_series(1, $4) AS q
CROSS JOIN generate_series(0, 1) AS pl
CROSS JOIN generate_series(0, 27) AS n
CROSS JOIN LATERAL (SELECT CASE WHEN pl = 0 THEN $5::timestamp - interval '13 days' + n * interval '6 hours'
                                ELSE $5::timestamp - interval '5 days' + n * interval '4 hours' END AS t) AS x", seed) { CommandTimeout = 600 })
            {
                ins.Parameters.AddWithValue(CollectionIdGenerator.Next());
                ins.Parameters.AddWithValue(ServerId);
                ins.Parameters.AddWithValue(Regressed);
                ins.Parameters.AddWithValue(Queries);
                ins.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
                await ins.ExecuteNonQueryAsync(ct);
            }

            await using (var txt = new NpgsqlCommand(@"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
SELECT $1, 'MeasDb' || (q % 4), q, 'SELECT ' || q || ' FROM dbo.T', $2 FROM generate_series(1, $3) AS q", seed) { CommandTimeout = 600 })
            {
                txt.Parameters.AddWithValue(ServerId);
                txt.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
                txt.Parameters.AddWithValue(Queries);
                await txt.ExecuteNonQueryAsync(ct);
            }

            await using (var analyze = new NpgsqlCommand("ANALYZE query_store_stats", seed) { CommandTimeout = 600 }) await analyze.ExecuteNonQueryAsync(ct);
            lines.Add($"seeded {Queries} queries x 2 plans x 28 intervals in {sw.ElapsedMilliseconds} ms, {Regressed} regressed");

            await using var postgres = NpgsqlDataSource.Create(cs!);
            for (var run = 1; run <= 8; run++)
            {
                var context = new AnalysisContext { ServerId = ServerId, ServerName = "MeasSrv", TimeRangeStart = start, TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero };
                if (run == 2)
                {
                    PgFactCollector.TestOnlyBeforeRegressionRead.Value = async (conn, tx, cmd) =>
                    {
                        await using var ex = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + cmd.CommandText, conn, tx) { CommandTimeout = 600 };
                        foreach (NpgsqlParameter prm in cmd.Parameters) ex.Parameters.Add(prm.Clone());
                        await using var rd = await ex.ExecuteReaderAsync(ct);
                        var n = 0;
                        while (await rd.ReadAsync(ct))
                        {
                            var line = rd.GetString(0);
                            if (n++ == 0 || line.Contains("Execution Time") || line.Contains("Planning Time") || line.TrimStart().StartsWith("CTE ", StringComparison.Ordinal) && line.Contains("(actual"))
                                lines.Add("EXPLAIN " + line.Trim());
                            if (line.Contains("Buffers:") && n < 4) lines.Add("EXPLAIN " + line.Trim());
                        }
                    };
                }

                sw.Restart();
                var fact = (await new PgFactCollector(postgres).CollectFactsAsync(context)).Single(f => f.Key == "PLAN_REGRESSION");
                var factMs = sw.ElapsedMilliseconds;
                PgFactCollector.TestOnlyBeforeRegressionRead.Value = null;
                sw.Restart();
                var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };
                var statements = 0;
                var drill = new PgDrillDownCollector(postgres);
                await drill.EnrichFindingsAsync([finding], context);
                var rows = finding.DrillDown is not null && finding.DrillDown.TryGetValue("regressed_queries", out var raw) ? JsonSerializer.SerializeToElement(raw).GetArrayLength() : 0;
                lines.Add($"run {run}: fact {factMs} ms (offenders {fact.Metadata["offender_count"]}, table {context.PlanRegressionReadsIntervalTable}, daily start {context.PlanRegressionWindowStart is not null}), drill-down {sw.ElapsedMilliseconds} ms, {rows} rows{(statements == 0 ? "" : "")}");
            }
        }
        finally
        {
            await using var del = new NpgsqlCommand("DELETE FROM query_store_stats WHERE server_id = " + ServerId, seed) { CommandTimeout = 600 };
            await del.ExecuteNonQueryAsync(ct);
            await using var del3 = new NpgsqlCommand("DELETE FROM collect.query_store_text WHERE server_id = " + ServerId, seed) { CommandTimeout = 600 };
            await del3.ExecuteNonQueryAsync(ct);
            File.WriteAllLines(output, lines);
        }
    }
}
