/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11963: the Top Procedures comparison reads the whole hours of both windows from the procedure io hourly rollup and raw rows only for the partial hours
/// at each edge, as the Top Queries one does (#11952, <see cref="QueryStatsComparisonRollupLiveTests"/>). The oracle is the raw statement over the same windows
/// (<see cref="ViewerDataService.ProcedureStatsComparisonSql"/>, the read before the fix): the routed rows, text included, must equal it for a window pair
/// with rollup hours, partial edges, restart rows, a NEW and a GONE procedure, NULL and empty schema and object names and more than 100 procedures (the top 100
/// cut). A baseline whose raw rows are gone still answers from the rollup, and a window that starts past raw retention takes its start hour whole.
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database, so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ProcedureStatsComparisonRollupLiveTests
{
    private const int ServerId = -119631;
    private const string ServerName = "procedure-comparison-rollup";

    private static readonly DateTime Hour = FloorToHour(LiveClock.NowNotAfterReal());

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    private static (DateTime Start, DateTime End) Current => (Hour.AddHours(-12).AddMinutes(17), Hour.AddHours(-2).AddMinutes(33));

    private static (DateTime Start, DateTime End) Baseline => (Hour.AddHours(-26).AddMinutes(17), Hour.AddHours(-14).AddMinutes(33));

    [Fact]
    public Task Comparison_ReadsTheWholeHoursFromTheRollup_AndEveryRowEqualsTheRawStatement() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, Hour.AddHours(-32), ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            Assert.True((await viewer.PlanProcedureStatsComparisonWindowAsync(Current.Start, Current.End, ct)).UsesRollup);
            Assert.True((await viewer.PlanProcedureStatsComparisonWindowAsync(Baseline.Start, Baseline.End, ct)).UsesRollup);

            var expected = await RawAsync(connection, Current, Baseline, ct);
            Assert.Contains(expected, r => r.Object == "usp_gone" && r.Exec == 0 && r.BaselineExec > 0);
            Assert.Contains(expected, r => r.Object == "usp_new" && r.Exec > 0 && r.BaselineExec == 0);
            Assert.Contains(expected, r => r.Schema == "" && r.Object == "usp_3");
            Assert.Contains(expected, r => r.Object == "" && r.Database == "DbB");
            Assert.DoesNotContain(expected, r => r.Object == "usp_restart");
            Assert.Contains(expected, r => r.Object == "usp_0" && r.Text == "SELECT proc 0");
            Assert.Contains(expected, r => r.Object == "usp_1" && r.Text == "SELECT proc 1");
            Assert.True(expected.Count is > 90 and <= 200, $"the raw statement answered {expected.Count} rows");

            var routed = Rows(await viewer.GetProcedureStatsComparisonAsync(ServerId, Current.Start, Current.End, Baseline.Start, Baseline.End, cancellationToken: ct));
            Assert.Equal(expected, routed);

            var dbA = Rows(await viewer.GetProcedureStatsComparisonAsync(ServerId, Current.Start, Current.End, Baseline.Start, Baseline.End, ["DbA"], cancellationToken: ct));
            Assert.Equal(await RawAsync(connection, Current, Baseline, ct, ["DbA"]), dbA);
            Assert.NotEqual(expected, dbA);

            /* A raw row of a whole hour changed after the refresh: the rollup still holds the row as it was, so a routed read differs from raw. */
            await using (var bump = new NpgsqlCommand($"""
                UPDATE collect.procedure_stats SET delta_worker_time = delta_worker_time + 9000000
                WHERE collection_id = (SELECT collection_id FROM collect.procedure_stats
                                       WHERE server_id = {ServerId} AND collection_time > $1 AND collection_time < $2 AND sample_interval_seconds = 300
                                         AND object_name = 'usp_0' AND delta_execution_count > 0
                                       ORDER BY collection_time, collection_id LIMIT 1)
                """, connection))
            {
                bump.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-6));
                bump.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-5));
                Assert.Equal(1, await bump.ExecuteNonQueryAsync(ct));
            }

            await using var fresh = new ViewerDataService(scratch.ConnectionString);
            Assert.Equal(expected, Rows(await fresh.GetProcedureStatsComparisonAsync(ServerId, Current.Start, Current.End, Baseline.Start, Baseline.End, cancellationToken: ct)));
            Assert.NotEqual(expected, await RawAsync(connection, Current, Baseline, ct));
        });

    /// <summary>#13316: the average reads are logical, as in the plain grid, in the raw statement and the hourly one. Read by column: a comparison row needs Windows.</summary>
    [Fact]
    public Task Comparison_AveragesLogicalReads_FromRawRowsAndFromTheRollup() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, Hour.AddHours(-32), ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var current = await viewer.PlanProcedureStatsComparisonWindowAsync(Current.Start, Current.End, ct);
            var baseline = await viewer.PlanProcedureStatsComparisonWindowAsync(Baseline.Start, Baseline.End, ct);
            Assert.True(current.UsesRollup && baseline.UsesRollup);

            /* Each row of these two holds 40 logical reads, 6 physical reads and 3000 executions. */
            foreach (var (sql, whole) in new[]
            {
                (ViewerDataService.ProcedureStatsComparisonSql, Array.Empty<DateTime>()),
                (ViewerDataService.BuildProcedureStatsComparisonSql(current, baseline), [current.Whole!.Value.Start, current.Whole.Value.End, baseline.Whole!.Value.Start, baseline.Whole.Value.End]),
            })
            {
                await using var command = new NpgsqlCommand(sql, connection);
                ViewerDataService.AddComparisonParameters(command, ServerId, Current.Start, Current.End, Baseline.Start, Baseline.End);
                command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
                foreach (var edge in whole)
                {
                    command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, edge);
                }

                var reads = new Dictionary<string, (object Current, object Baseline)>(StringComparer.Ordinal);
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    if (reader["object_name"] is "usp_new" or "usp_gone")
                    {
                        reads.Add((string)reader["object_name"], (reader["avg_reads"], reader["baseline_avg_reads"]));
                    }
                }

                Assert.Equal(40.0 / 3000, Assert.IsType<double>(reads["usp_new"].Current), 9);
                Assert.Equal(40.0 / 3000, Assert.IsType<double>(reads["usp_gone"].Baseline), 9);
            }
        });

    /// <summary>#13522: a query tag cuts both windows before their first 100 are picked, in the whole hours of the rollup and in the raw edges.</summary>
    [Fact]
    public Task Comparison_WithAQueryTag_PicksItsFirst100AmongTheTagsOwnRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, Hour.AddHours(-32), ct);
            await QueryTagReadsTierLiveTests.TagAsync(connection, ServerId, "object", "CompareTag", ["DbB.dbo.usp_bulk000", "DbA.dbo.usp_0"], ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            Assert.True((await viewer.PlanProcedureStatsComparisonWindowAsync(Current.Start, Current.End, ct)).UsesRollup);
            async Task<List<Row>> ReadAsync(string? tag) => Rows(await viewer.GetProcedureStatsComparisonAsync(ServerId, Current.Start, Current.End, Baseline.Start, Baseline.End,
                tags: await viewer.ResolveQueryTagFilterAsync(tag, ct), cancellationToken: ct));

            var all = await ReadAsync(null);
            Assert.DoesNotContain(all, r => r.Object == "usp_bulk000");
            var tagged = await ReadAsync("CompareTag");
            Assert.Equal(["usp_0", "usp_bulk000"], tagged.Select(r => r.Object).Order(StringComparer.Ordinal));
            Assert.Equal(all.Where(r => r.Object == "usp_0"), tagged.Where(r => r.Object == "usp_0"));
            Assert.All(tagged, r => Assert.True(r.Exec > 0 && r.BaselineExec > 0));
            var untagged = await ReadAsync(ViewerDataService.UntaggedChoice);
            Assert.True(untagged.Count >= 100 && !untagged.Any(r => r.Object is "usp_bulk000" or "usp_0"), $"untagged answered {untagged.Count} rows");
        });

    [Fact]
    public Task Comparison_WhenTheBaselinesRawRowsAreGone_StillAnswersItFromTheRollup() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, Hour.AddHours(-32), ct);

            /* The baseline starts on an hour, so the raw rows of its first hour are the only part the rollup cannot answer: the rows the raw read held
               before the purge, from just before the first whole hour, are what the rollup must still give back. */
            var baseline = (Start: Hour.AddHours(-25), End: Hour.AddHours(-14).AddMinutes(33));
            var held = (Start: Hour.AddHours(-24).AddSeconds(-1), End: baseline.End);
            var expected = await RawAsync(connection, Current, held, ct);
            Assert.Contains(expected, r => r.BaselineExec > 0);

            await using (var purge = new NpgsqlCommand($"DELETE FROM collect.procedure_stats WHERE server_id = {ServerId} AND collection_time < $1", connection))
            {
                purge.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-20));
                Assert.True(await purge.ExecuteNonQueryAsync(ct) > 500);
            }

            Assert.NotEqual(expected, await RawAsync(connection, Current, baseline, ct));

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var routed = Rows(await viewer.GetProcedureStatsComparisonAsync(ServerId, Current.Start, Current.End, baseline.Start, baseline.End, cancellationToken: ct));
            Assert.Equal(expected.Where(r => r.BaselineExec > 0).Select(r => r.Key).Order(), routed.Where(r => r.BaselineExec > 0).Select(r => r.Key).Order());
            Assert.Equal(expected, routed);
        });

    /// <summary>#13201: a server whose history starts inside the baseline is reported from the rollup's first hour, not from where raw starts after a purge.</summary>
    [Fact]
    public Task Comparison_HandsOverWhereTheRollupsDataOfTheBaselineStarts() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);

            /* Another server's older rows take the store's rollup back past the baseline's start. */
            await using (var older = new NpgsqlCommand($"""
                INSERT INTO collect.procedure_stats
                    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
                SELECT {ServerId}::bigint * 1000000 - row_number() OVER (ORDER BY t), t, {ServerId - 1}, 'older', 'DbA', 'dbo', 'usp_old', 'P', '0xOLD', 10, 100, 100, 10, 0, 1, 300
                FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t
                """, connection))
            {
                older.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-40));
                older.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-38));
                Assert.True(await older.ExecuteNonQueryAsync(ct) > 0);
            }

            await RefreshAsync(connection, Hour.AddHours(-42), ct);
            await using (var purge = new NpgsqlCommand($"DELETE FROM collect.procedure_stats WHERE server_id = {ServerId} AND collection_time < $1", connection))
            {
                purge.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-20));
                Assert.True(await purge.ExecuteNonQueryAsync(ct) > 500);
            }

            /* The start is read without the database filter. A comparison row needs Windows, so the filter asks for none. */
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            async Task<DateTime?> StartAsync(DateTime baselineStart)
            {
                Task<DateTime?>? read = null;
                await viewer.GetProcedureStatsComparisonAsync(
                    ServerId, Current.Start, Current.End, baselineStart, Hour.AddHours(-14).AddMinutes(33), ["no-such-database"],
                    baselineDataStart: started => read = started, cancellationToken: ct);
                Assert.NotNull(read);
                return await read;
            }

            Assert.Equal(Hour.AddHours(-30), await StartAsync(Hour.AddHours(-36).AddMinutes(17)));
            Assert.False(RawWindowFloor.IsTruncated(await StartAsync(Baseline.Start), Baseline.Start));
        });

    [Fact]
    public Task Comparison_PastRawRetention_TakesTheHoursTheGridTakes() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            /* A window starting past raw retention reads whole hours only, each that starts in it. Raw is not purged at first, so the raw statement over
               those hours is the oracle for what the rollup holds. */
            var older = Hour.AddDays(-6);
            var current = (Start: older.AddMinutes(17), End: older.AddHours(8).AddMinutes(33));
            var baseline = (Start: older.AddDays(-1).AddMinutes(17), End: older.AddDays(-1).AddHours(8).AddMinutes(33));
            await using (var seed = new NpgsqlCommand($"""
                INSERT INTO collect.procedure_stats
                    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_physical_reads, sample_interval_seconds)
                SELECT {ServerId}::bigint * 1000000 + row_number() OVER (ORDER BY t, k), t, {ServerId}, '{ServerName}', 'DbA', 'dbo', 'usp_' || k, 'P', '0xS' || k,
                       1 + k + extract(minute FROM t)::int % 3, 1000 * (1 + k), 900 * (k + 1), 100, k + 1, 300
                FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(0, 2) AS k
                """, connection))
            {
                seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, older.AddDays(-1).AddHours(-1));
                seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, older.AddHours(10));
                Assert.True(await seed.ExecuteNonQueryAsync(ct) > 500);
            }

            await RefreshAsync(connection, Hour.AddDays(-8), ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            Assert.Equal((older.AddHours(1), older.AddHours(9)), (await viewer.PlanProcedureStatsComparisonWindowAsync(current.Start, current.End, ct)).Whole!.Value);

            var asAsked = await RawAsync(connection, current, baseline, ct);
            var wholeHour = await RawAsync(connection, (older.AddHours(1).AddSeconds(-1), older.AddHours(9).AddSeconds(-1)),
                (older.AddDays(-1).AddHours(1).AddSeconds(-1), older.AddDays(-1).AddHours(9).AddSeconds(-1)), ct);
            Assert.NotEqual(asAsked, wholeHour);
            Assert.Equal(wholeHour.Select(r => (r.Key, r.Exec, r.Duration, r.Cpu, r.Reads, r.BaselineExec, r.BaselineDuration, r.BaselineCpu, r.BaselineReads)),
                Rows(await viewer.GetProcedureStatsComparisonAsync(ServerId, current.Start, current.End, baseline.Start, baseline.End, cancellationToken: ct))
                    .Select(r => (r.Key, r.Exec, r.Duration, r.Cpu, r.Reads, r.BaselineExec, r.BaselineDuration, r.BaselineCpu, r.BaselineReads)));

            /* #13522: every range past raw retention compares the hours the grid shows for it, with the raw rows still there and with them gone. */
            async Task AssertGridHoursAsync(int fromMinute, int toMinute)
            {
                var range = (Start: older.AddMinutes(fromMinute), End: older.AddMinutes(toMinute));
                var grid = (await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, range.Start, range.End, cancellationToken: ct)).Rows;
                Assert.Equal(3, grid.Count);
                var rows = Rows(await viewer.GetProcedureStatsComparisonAsync(ServerId, range.Start, range.End, range.Start.AddDays(-1), range.End.AddDays(-1), cancellationToken: ct));
                Assert.Equal(grid.Select(r => (r.ObjectName, r.TotalExecutions)).Order(), rows.Select(r => (r.Object, r.Exec)).Order());
                Assert.All(rows, r => Assert.Equal(r.Exec, r.BaselineExec));
            }

            (int From, int To)[] ranges = [(0, 60), (30, 90), (0, 120), (17, 513)];
            foreach (var (from, to) in ranges)
            {
                await AssertGridHoursAsync(from, to);
            }

            await using (var purge = new NpgsqlCommand($"DELETE FROM collect.procedure_stats WHERE server_id = {ServerId}", connection))
            {
                Assert.True(await purge.ExecuteNonQueryAsync(ct) > 500);
            }

            foreach (var (from, to) in ranges)
            {
                await AssertGridHoursAsync(from, to);
            }
        });

    /// <summary>#13253: raw is purged, the io hourly rollup starts inside the window and after the baseline, and the interval hourly rows reach back over
    /// both. The comparison reads those, with blank reads.</summary>
    [Fact]
    public Task Comparison_ThatStartsBeforeTheReadsRollup_ReadsTheOlderHourlyRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var older = Hour.AddDays(-6);
            var current = (Start: older.AddMinutes(17), End: older.AddHours(8).AddMinutes(33));
            var baseline = (Start: older.AddDays(-1).AddMinutes(17), End: older.AddDays(-1).AddHours(8).AddMinutes(33));
            await using (var seed = new NpgsqlCommand($"""
                INSERT INTO collect.procedure_stats
                    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_physical_reads, sample_interval_seconds)
                SELECT {ServerId}::bigint * 1000000 + row_number() OVER (ORDER BY t, k), t, {ServerId}, '{ServerName}', 'DbA', 'dbo', 'usp_' || k, 'P', '0xS' || k,
                       1 + k + extract(minute FROM t)::int % 3, 1000 * (1 + k), 900 * (k + 1), 100, k + 1, 300
                FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(0, 2) AS k
                """, connection))
            {
                seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, older.AddDays(-1).AddHours(-1));
                seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, older.AddHours(10));
                Assert.True(await seed.ExecuteNonQueryAsync(ct) > 500);
            }

            foreach (var (view, from) in new[] { (TimescaleSupport.ProcedureStatsIntervalHourlyView, Hour.AddDays(-8)), (TimescaleSupport.ProcedureStatsIoHourlyView, older.AddHours(4)) })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
                await refresh.ExecuteNonQueryAsync(ct);
            }

            /* The hours that start in a window are read whole. */
            var wholeHours = await RawAsync(connection, (older.AddHours(1).AddSeconds(-1), older.AddHours(9).AddSeconds(-1)),
                (older.AddDays(-1).AddHours(1).AddSeconds(-1), older.AddDays(-1).AddHours(9).AddSeconds(-1)), ct);
            Assert.Equal(3, wholeHours.Count(r => r.Exec > 0 && r.BaselineExec > 0));
            await using (var purge = new NpgsqlCommand("DELETE FROM collect.procedure_stats", connection))
            {
                Assert.True(await purge.ExecuteNonQueryAsync(ct) > 500);
            }

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var read = Rows(await viewer.GetProcedureStatsComparisonAsync(ServerId, current.Start, current.End, baseline.Start, baseline.End, cancellationToken: ct));
            Assert.Equal(wholeHours.Select(r => (r.Key, r.Exec, r.Duration, r.Cpu, r.BaselineExec, r.BaselineDuration, r.BaselineCpu)),
                read.Select(r => (r.Key, r.Exec, r.Duration, r.Cpu, r.BaselineExec, r.BaselineDuration, r.BaselineCpu)));
            Assert.All(read, r => Assert.Equal((null, null), (r.Reads, r.BaselineReads)));
        });

    /// <summary>#13522: a recent half hour comes from raw rows and an older one from the hour that starts in it, so a steady procedure shows no change.</summary>
    [Fact]
    public Task Comparison_OfARecentRangeWithAnOlderHour_ComparesExecutionsPerHour() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var current = (Start: Hour.AddHours(-3).AddMinutes(50), End: Hour.AddHours(-2).AddMinutes(20));
            var baseline = (From: current.Start.AddDays(-6), To: current.End.AddDays(-6));
            foreach (var start in new[] { current.Start, baseline.From })
            {
                await using var seed = new NpgsqlCommand($"""
                    INSERT INTO collect.procedure_stats
                        (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                         delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_physical_reads, sample_interval_seconds)
                    SELECT extract(epoch FROM t)::bigint, t, {ServerId}, '{ServerName}', 'DbSteady', 'dbo', 'usp_steady', 'P', '0xSTEADY', 10, 1000, 1000, 100, 1, 300
                    FROM generate_series($1::timestamp - interval '1 hour', $1::timestamp + interval '2 hours', interval '5 minutes') AS t
                    """, connection);
                seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
                Assert.Equal(37, await seed.ExecuteNonQueryAsync(ct));
            }

            await RefreshAsync(connection, Hour.AddDays(-8), ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            ((DateTime From, DateTime To) Current, (DateTime From, DateTime To) Baseline)? ranges = null;
            var row = Assert.Single(await ViewerServerTab.WithWindowLengths(current.Start, current.End, baseline,
                viewer.GetProcedureStatsComparisonAsync(ServerId, current.Start, current.End, baseline.From, baseline.To, ["DbSteady"],
                    rangesRead: (now, before) => ranges = (now, before), cancellationToken: ct), () => ranges));

            Assert.Equal((60L, 120L), (row.ExecutionCount, row.BaselineExecutionCount));
            Assert.Equal(0.0, row.ExecutionDeltaPct!.Value, 6);
            Assert.Equal((baseline.From.AddMinutes(10), baseline.From.AddMinutes(70)), ranges!.Value.Baseline);
        });

    private sealed record Row(string Database, string Schema, string Object, string Text, long Exec, double Duration, double Cpu, double? Reads,
        long BaselineExec, double BaselineDuration, double BaselineCpu, double? BaselineReads)
    {
        public string Key => $"{Database}|{Schema}|{Object}";
    }

    private static List<Row> Rows(List<ProcedureStatsComparisonItem> items) =>
    [
        .. items.Select(i => new Row(i.DatabaseName, i.SchemaName, i.ObjectName, i.QueryText, i.ExecutionCount, i.AvgDurationMs, i.AvgCpuMs, i.AvgReads,
            i.BaselineExecutionCount, i.BaselineAvgDurationMs, i.BaselineAvgCpuMs, i.BaselineAvgReads))
            .OrderBy(r => r.Database, StringComparer.Ordinal).ThenBy(r => r.Schema, StringComparer.Ordinal).ThenBy(r => r.Object, StringComparer.Ordinal)
            .ThenBy(r => r.Exec).ThenBy(r => r.BaselineExec),
    ];

    /// <summary>The raw statement the comparison ran before the rollup route, over these windows, mapped as the read maps it.</summary>
    private static async Task<List<Row>> RawAsync(NpgsqlConnection connection, (DateTime Start, DateTime End) current, (DateTime Start, DateTime End) baseline,
        CancellationToken ct, IReadOnlyList<string>? databases = null)
    {
        await using var command = new NpgsqlCommand(ViewerDataService.ProcedureStatsComparisonSql, connection);
        ViewerDataService.AddComparisonParameters(command, ServerId, current.Start, current.End, baseline.Start, baseline.End);
        command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(databases));
        var items = new List<ProcedureStatsComparisonItem>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new ProcedureStatsComparisonItem
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ObjectName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                ExecutionCount = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                AvgDurationMs = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                AvgCpuMs = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                AvgReads = reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6)),
                BaselineExecutionCount = reader.IsDBNull(7) ? 0 : Convert.ToInt64(reader.GetValue(7)),
                BaselineAvgDurationMs = reader.IsDBNull(8) ? 0 : Convert.ToDouble(reader.GetValue(8)),
                BaselineAvgCpuMs = reader.IsDBNull(9) ? 0 : Convert.ToDouble(reader.GetValue(9)),
                BaselineAvgReads = reader.IsDBNull(10) ? 0 : Convert.ToDouble(reader.GetValue(10)),
                QueryText = reader.IsDBNull(11) ? "" : reader.GetString(11),
            });
        }

        return Rows(items);
    }

    /// <summary>
    /// Six procedures over two databases (one with an empty schema, one with a NULL schema, one with no object name), every five minutes from 30 hours back to the
    /// hour before the current one; one that exists only early (GONE) and one only late (NEW); 105 more, one row an hour with fewer executions than the rest, so the
    /// top 100 cuts the list among them; restart rows (a zero interval, zero deltas) in an edge, in a whole hour and for a procedure seen only as restarts; and a
    /// statement text, in the day before the windows end, for the first three procedures' handles.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        const string Columns = """
            (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle, delta_execution_count,
             delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
            """;
        await using (var seed = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats {Columns}
            SELECT {ServerId}::bigint * 1000000 + row_number() OVER (ORDER BY t, k), t, {ServerId}, '{ServerName}',
                   CASE WHEN k < 3 THEN 'DbA' ELSE 'DbB' END,
                   CASE WHEN k = 3 THEN '' WHEN k = 4 THEN NULL ELSE 'dbo' END,
                   CASE WHEN k = 5 THEN NULL ELSE 'usp_' || k END, 'P', '0xS' || k, 1000 * (1 + k),
                   100 * (k + 1) + extract(minute FROM t)::int, 90 * (k + 1) + extract(hour FROM t)::int, 1000 + 17 * k + extract(minute FROM t)::int,
                   k % 3 + extract(minute FROM t)::int % 4, CASE WHEN (k + extract(minute FROM t)::int) % 11 = 0 THEN NULL ELSE k + 1 END, 300
            FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(0, 5) AS k
            WHERE (k + extract(hour FROM t)::int) % 4 <> 0 OR k = 0
            """, connection))
        {
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-30));
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-1).AddMinutes(-5));
            Assert.True(await seed.ExecuteNonQueryAsync(ct) > 1000);
        }

        await using (var only = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats {Columns}
            SELECT {ServerId}::bigint * 1000000 + 500000 + row_number() OVER (ORDER BY t, k), t, {ServerId}, '{ServerName}', 'DbA', 'dbo',
                   CASE k WHEN 0 THEN 'usp_gone' ELSE 'usp_new' END, 'P', '0xS' || (k + 6), 3000, 500, 700, 40, 0, 6, 300
            FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(0, 1) AS k
            WHERE (k = 0 AND t < $3::timestamp) OR (k = 1 AND t >= $4::timestamp)
            """, connection))
        {
            only.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-28));
            only.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-1).AddMinutes(-5));
            only.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-13));
            only.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-8));
            Assert.True(await only.ExecuteNonQueryAsync(ct) > 100);
        }

        await using (var bulk = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats {Columns}
            SELECT {ServerId}::bigint * 1000000 + 700000 + row_number() OVER (ORDER BY t, i), t, {ServerId}, '{ServerName}', 'DbB', 'dbo',
                   'usp_bulk' || lpad(i::text, 3, '0'), 'P', '0xB' || i, 1 + i, 10 + i, 20 + i, 5, 0, 1 + i % 3, 300
            FROM generate_series($1::timestamp, $2::timestamp, interval '1 hour') AS t, generate_series(0, 104) AS i
            """, connection))
        {
            bulk.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-30).AddMinutes(10));
            bulk.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-2).AddMinutes(10));
            Assert.True(await bulk.ExecuteNonQueryAsync(ct) > 3000);
        }

        await using (var restarts = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats {Columns}
            SELECT {ServerId}::bigint * 1000000 + 900000 + i, t, {ServerId}, '{ServerName}', 'DbA', 'dbo',
                   CASE WHEN i % 2 = 0 THEN 'usp_restart' ELSE 'usp_1' END, 'P', '0xS1', 0, 0, 0, 0, 0, 0, 0
            FROM unnest(ARRAY[$1::timestamp, $2::timestamp, $3::timestamp, $4::timestamp]) WITH ORDINALITY AS r(t, i)
            """, connection))
        {
            restarts.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Current.Start.AddMinutes(20));
            restarts.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-7).AddMinutes(20));
            restarts.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-3).AddMinutes(10));
            restarts.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Baseline.Start.AddMinutes(20));
            Assert.Equal(4, await restarts.ExecuteNonQueryAsync(ct));
        }

        /* The collector keeps a text in query_text_dim and its digest on the row, so one procedure's text is stored that way. */
        await using (var dim = new NpgsqlCommand(
            "INSERT INTO collect.query_text_dim (digest, query_text, last_seen) VALUES (sha256(convert_to('SELECT proc 1', 'UTF8')), 'SELECT proc 1', timezone('UTC', now()))", connection))
        {
            Assert.Equal(1, await dim.ExecuteNonQueryAsync(ct));
        }

        await using var texts = new NpgsqlCommand($"""
            INSERT INTO collect.query_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, query_text, query_text_digest, delta_execution_count, delta_worker_time,
                 delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
            SELECT {ServerId}::bigint * 1000000 + 950000 + k, $1::timestamp, {ServerId}, '{ServerName}', 'DbA', '0xQ' || k, '0xS' || k,
                   CASE WHEN k <> 1 THEN 'SELECT proc ' || k END, CASE WHEN k = 1 THEN sha256(convert_to('SELECT proc 1', 'UTF8')) END, 1, 1, 1, 1, 0, 0, 300
            FROM generate_series(0, 2) AS k
            """, connection);
        texts.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-5));
        Assert.Equal(3, await texts.ExecuteNonQueryAsync(ct));
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, DateTime from, CancellationToken ct)
    {
        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Top Procedures comparison test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live Top Procedures comparison test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        /* The text lookup seeks each procedure's rows through the name index, which the service's start path builds. */
        await using (var index = new NpgsqlCommand(ProcedureStatsNameIndex.CreateSql, connection))
        {
            await index.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt)));
            });
        }
    }
}
