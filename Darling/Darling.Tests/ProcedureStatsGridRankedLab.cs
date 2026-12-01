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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Scratch lab for #10177, removed before the PR is done: plans and timings of the grid's two statements, before and after.</summary>
/* #1776 own-store: the test mints a scratch database. */
public sealed class ProcedureStatsGridRankedLab
{
    private const int ServerId = -101772;
    private static readonly DateTime Hour = new(DateTime.UtcNow.Year, DateTime.UtcNow.Month, DateTime.UtcNow.Day, DateTime.UtcNow.Hour, 0, 0, DateTimeKind.Unspecified);

    private const string OldDetailTail = """
        FROM unnest($4::text[], $5::text[], $6::text[]) AS w(win_database_name, win_schema_name, win_object_name)
        CROSS JOIN LATERAL
        (
            {0}
            FROM procedure_stats
            WHERE server_id = $1
            AND   database_name = w.win_database_name
            AND   COALESCE(NULLIF(schema_name, '') || '.', '') || object_name = COALESCE(NULLIF(w.win_schema_name, '') || '.', '') || w.win_object_name
            AND   schema_name IS NOT DISTINCT FROM w.win_schema_name
            AND   object_name = w.win_object_name
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY database_name, schema_name, object_name, object_type
            HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
        ) AS s
        ORDER BY s.total_elapsed_us DESC
        """;

    [Fact]
    public async Task Lab()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the lab.");
        var ct = TestContext.Current.CancellationToken;
        var output = new StringBuilder();
        var timings = new StringBuilder();
        void Say(string line) { output.AppendLine(line); }
        static bool Keep(string line)
        {
            var t = line.TrimStart();
            if (t.StartsWith("->  Subquery", StringComparison.Ordinal) || t.StartsWith("->  Append", StringComparison.Ordinal) || t.StartsWith("->  Sort", StringComparison.Ordinal)
                || t.StartsWith("->  HashAggregate", StringComparison.Ordinal) || t.StartsWith("->  Result", StringComparison.Ordinal))
            {
                return false;
            }

            return t.StartsWith("->", StringComparison.Ordinal) || t.StartsWith("Index Cond", StringComparison.Ordinal) || t.StartsWith("Recheck", StringComparison.Ordinal)
                || t.StartsWith("Execution Time", StringComparison.Ordinal) || t.StartsWith("Filter", StringComparison.Ordinal) || t.StartsWith("Join Filter", StringComparison.Ordinal);
        }

        static string Trim(string line) => line.Replace("::timestamp without time zone", "", StringComparison.Ordinal).Replace("'-101772'::integer", "S", StringComparison.Ordinal)
            .Replace("(actual rows=", "(r=", StringComparison.Ordinal).Replace(" loops=1)", ")", StringComparison.Ordinal).Replace("_hyper_24_", "c", StringComparison.Ordinal)
            .Replace("_chunk", "", StringComparison.Ordinal).Replace("idx_procedure_stats_", "", StringComparison.Ordinal).Replace("2026-", "", StringComparison.Ordinal);

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "lab-ranked", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await Exec(connection, "SELECT set_chunk_time_interval('collect.procedure_stats', interval '6 hours')", ct);

        /* This server: 300 procedures every 5 minutes for 30 hours, plus about 1,900 zero-interval rows. Forty other servers: a few
           regular rows each and 3,000 zero-interval rows each, over four days (so the all-server restart-row index is large). */
        await Exec(connection, $@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle, plan_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads,
     min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, cached_time, last_execution_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 1000000 + row_number() OVER (), t, {ServerId}, 'lab-ranked', 'Db' || (p % 3),
       CASE WHEN p = 40 THEN NULL ELSE 'dbo' END, CASE WHEN p = 40 THEN 'usp_nullschema' ELSE 'usp_' || p END, 'P ',
       '0x' || lpad(to_hex(p), 40, '0'), '0xPLAN' || p,
       1 + (p % 5), 400 + p, 1000 * p + extract(minute FROM t)::int, 50 + p, p % 4, p % 3,
       1, 90 + p, 2, 900 + p, t - interval '1 day', t - interval '10 seconds', 300
FROM generate_series(timestamp '{Hour.AddHours(-30):yyyy-MM-dd HH:mm:ss}', timestamp '{Hour.AddHours(-1).AddMinutes(-5):yyyy-MM-dd HH:mm:ss}', interval '5 minutes') AS t,
     generate_series(1, 300) AS p", ct);
        await Exec(connection, $@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 1000000 + 500000 + g, timestamp '{Hour.AddHours(-29):yyyy-MM-dd HH:mm:ss}' + (g * 0.0137 % 1) * interval '26 hours',
       {ServerId}, 'lab-ranked', 'Db' || (1 + g % 3), 'dbo', 'usp_' || (1 + g % 300), 'P ', '0xR', 1, 5, 7 + g % 50, 0
FROM generate_series(1, 1900) AS g", ct);
        await Exec(connection, $@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT -9000000000000::bigint - s * 100000 - g, timestamp '{Hour.AddHours(-90):yyyy-MM-dd HH:mm:ss}' + ((g * 0.6180339887 * s) % 1) * interval '88 hours',
       -200000 - s, 'other' || s, 'DbX', 'dbo', 'usp_' || (g % 50), 'P ', '0xO', 1, 5, 9, CASE WHEN g <= 3000 THEN 0 ELSE 300 END
FROM generate_series(1, 40) AS s, generate_series(1, 3600) AS g", ct);

        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-100));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }

        await Exec(connection, PgTableTuning.Statements.Single(s => s.Contains(PgTableTuning.ProcedureStatsRestartRowIndexName + " ON", StringComparison.Ordinal)), ct);
        await Exec(connection, ProcedureStatsNameIndex.CreateSql, ct);
        await Exec(connection, "ANALYZE collect.procedure_stats", ct);
        Say("chunks: " + await Scalar(connection, "SELECT count(*) FROM show_chunks('collect.procedure_stats')", ct));

        var start = Hour.AddHours(-27).AddMinutes(17);
        var end = Hour.AddHours(-3).AddMinutes(33);
        var wholeStart = Hour.AddHours(-26);
        var wholeEnd = Hour.AddHours(-3);
        var rankingSql = ViewerDataService.BuildRankedWinnersSql("collect.procedure_stats_io_hourly");
        var selectList = ViewerDataService.TopProceduresSql[..ViewerDataService.TopProceduresSql.IndexOf("FROM procedure_stats", StringComparison.Ordinal)];
        var oldDetailSql = "SELECT s.*\n" + string.Format(CultureInfo.InvariantCulture, OldDetailTail, selectList);

        NpgsqlCommand Ranking(string sql, string? prefix = null)
        {
            var c = new NpgsqlCommand((prefix ?? "") + sql, connection);
            c.Parameters.AddWithValue(ServerId);
            c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            c.Parameters.AddWithValue(NpgsqlDbType.Integer, 50);
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, wholeStart);
            c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, wholeEnd);
            return c;
        }

        var dbs = new List<string?>();
        var schemas = new List<string?>();
        var objs = new List<string?>();
        await using (var c = Ranking(rankingSql))
        await using (var r = await c.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
            {
                dbs.Add(r.GetString(0));
                schemas.Add(r.IsDBNull(1) ? null : r.GetString(1));
                objs.Add(r.GetString(2));
            }
        }

        Say("winners: " + dbs.Count);

        NpgsqlCommand Detail(string sql, string? prefix = null)
        {
            var c = new NpgsqlCommand((prefix ?? "") + sql, connection);
            c.Parameters.AddWithValue(ServerId);
            c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = dbs.ToArray() });
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = schemas.ToArray() });
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = objs.ToArray() });
            return c;
        }

        async Task PlanAsync(string title, NpgsqlCommand command)
        {
            Say("=== " + title);
            await using (command)
            await using (var r = await command.ExecuteReaderAsync(ct))
            {
                while (await r.ReadAsync(ct))
                {
                    var line = r.GetString(0);
                    if (Keep(line))
                    {
                        var t = Trim(line.TrimStart());
                        Say((t.Length > 175 ? t[..175] : t));
                    }
                }
            }
        }

        async Task TimeAsync(string title, Func<NpgsqlCommand> make)
        {
            var pid = Convert.ToInt32(await Scalar(connection, "SELECT pg_backend_pid()", ct), CultureInfo.InvariantCulture);
            using var backend = Process.GetProcessById(pid);
            var ms = new List<double>();
            var cpuTotal = 0.0;
            for (var i = 0; i < 6; i++)
            {
                await using var c = make();
                var before = backend.TotalProcessorTime;
                backend.Refresh();
                before = backend.TotalProcessorTime;
                var sw = Stopwatch.StartNew();
                var rows = 0;
                await using (var r = await c.ExecuteReaderAsync(ct))
                {
                    while (await r.ReadAsync(ct)) { rows++; }
                }

                sw.Stop();
                backend.Refresh();
                var spent = backend.TotalProcessorTime - before;
                if (i > 0)
                {
                    ms.Add(sw.Elapsed.TotalMilliseconds);
                    cpuTotal += spent.TotalMilliseconds;
                }

                if (i == 0) { timings.AppendLine(title + " rows=" + rows); }
            }

            ms.Sort();
            timings.AppendLine($"TIMING {title}: median duration {ms[2]:F1} ms (runs {string.Join(" ", ms.Select(m => m.ToString("F1", CultureInfo.InvariantCulture)))}), mean cpu {cpuTotal / 5:F1} ms (process timer, 15.6 ms ticks)");
        }

        const string explain = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON) ";

        Say("##### BEFORE: no per-server restart-row index, lateral detail");
        await PlanAsync("ranking before", Ranking(rankingSql, explain));
        await TimeAsync("ranking before", () => Ranking(rankingSql));
        await PlanAsync("detail before", Detail(oldDetailSql, explain));
        await TimeAsync("detail before", () => Detail(oldDetailSql));
        var oldLines = await Lines(Detail(oldDetailSql), ct);

        await Exec(connection, PgTableTuning.Statements.Single(s => s.Contains(PgTableTuning.ProcedureStatsServerRestartRowIndexName + " ON", StringComparison.Ordinal)), ct);
        await Exec(connection, "ANALYZE collect.procedure_stats", ct);

        Say("##### AFTER: per-server restart-row index, one-statement detail");
        await PlanAsync("ranking after", Ranking(rankingSql, explain));
        await TimeAsync("ranking after", () => Ranking(rankingSql));
        await PlanAsync("detail after", Detail(ViewerDataService.RankedWinnersDetailSql, explain));
        await TimeAsync("detail after", () => Detail(ViewerDataService.RankedWinnersDetailSql));
        var newLines = await Lines(Detail(ViewerDataService.RankedWinnersDetailSql), ct);
        timings.AppendLine("detail rows equal: " + oldLines.SequenceEqual(newLines) + " (" + newLines.Count + ")");

        await File.WriteAllTextAsync("lab-out.txt", timings.ToString() + output, ct);
        Assert.True(oldLines.SequenceEqual(newLines));
    }

    private static async Task<List<string>> Lines(NpgsqlCommand command, CancellationToken ct)
    {
        var lines = new List<string>();
        await using (command)
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                lines.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i => Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
            }
        }

        return lines;
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = 600;
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> Scalar(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
    }
}
