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
using Xunit;
using static Darling.Tests.QueryStatsComparisonRollupLiveTests;

namespace Darling.Tests;

/// <summary>
/// #13253: the Top Queries comparison over windows that start before the hourly rollup with reads and writes. The statement is read by column, so the
/// class runs without Windows. <see cref="ProcedureStatsComparisonRollupLiveTests"/> has the twin over the grid's rows.
/// <para><b>#1776 own-store</b>: the test mints a scratch database, so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ComparisonBeforeReadsRollupLiveTests
{
    private static readonly DateTime Hour = new(LiveClock.NowNotAfterReal().Ticks / TimeSpan.TicksPerHour * TimeSpan.TicksPerHour, DateTimeKind.Unspecified);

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
                INSERT INTO collect.query_stats
                    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text, delta_execution_count, delta_worker_time,
                     delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
                SELECT {ServerId}::bigint * 1000000 + row_number() OVER (ORDER BY t, k), t, {ServerId}, '{ServerName}', 'DbA', '0xH' || k, 'SELECT ' || k,
                       1 + k + extract(minute FROM t)::int % 3, 1000 * (1 + k), 900 * (k + 1), 100, 0, k + 1, 300
                FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(0, 2) AS k
                """, connection))
            {
                seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, older.AddDays(-1).AddHours(-1));
                seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, older.AddHours(10));
                Assert.True(await seed.ExecuteNonQueryAsync(ct) > 500);
            }

            foreach (var (view, from) in new[] { (TimescaleSupport.QueryStatsIntervalHourlyView, Hour.AddDays(-8)), (TimescaleSupport.QueryStatsIoHourlyView, older.AddHours(4)) })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
                await refresh.ExecuteNonQueryAsync(ct);
            }

            /* The hour a window starts in is read whole and the minutes past the last whole hour are gone with raw. */
            await using var raw = new NpgsqlCommand(ViewerDataService.QueryStatsComparisonSql, connection);
            ViewerDataService.AddComparisonParameters(raw, ServerId, older.AddSeconds(-1), older.AddHours(8).AddSeconds(-1),
                older.AddDays(-1).AddSeconds(-1), older.AddDays(-1).AddHours(8).AddSeconds(-1));
            raw.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            var wholeHours = await MeasuresAsync(raw, 3, ct);
            Assert.Equal(3, wholeHours.Count);
            await using (var purge = new NpgsqlCommand("DELETE FROM collect.query_stats", connection))
            {
                Assert.True(await purge.ExecuteNonQueryAsync(ct) > 500);
            }

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var currentPlan = await viewer.PlanQueryStatsComparisonWindowAsync(current.Start, current.End, ct);
            var baselinePlan = await viewer.PlanQueryStatsComparisonWindowAsync(baseline.Start, baseline.End, ct);
            Assert.True(currentPlan.UsesRollup && baselinePlan.UsesRollup, $"current {currentPlan.Describe()}, baseline {baselinePlan.Describe()}");

            await using var command = new NpgsqlCommand(ViewerDataService.BuildQueryStatsComparisonSql(currentPlan, baselinePlan), connection);
            ViewerDataService.AddComparisonParameters(command, ServerId, current.Start, current.End, baseline.Start, baseline.End);
            command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            foreach (var edge in new[] { currentPlan.Whole!.Value.Start, currentPlan.Whole.Value.End, baselinePlan.Whole!.Value.Start, baselinePlan.Whole.Value.End })
            {
                command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, edge);
            }

            Assert.Equal(wholeHours, await MeasuresAsync(command, 2, ct));
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                Assert.True(await reader.ReadAsync(ct));
                Assert.True(reader.IsDBNull(5) && reader.IsDBNull(9), "reads of hours that hold none are blank, not a number");
            }

            /* The banner's start read finds the rows too, so the baseline is not called gone. */
            Task<DateTime?>? started = null;
            await viewer.GetQueryStatsComparisonAsync(ServerId, current.Start, current.End, baseline.Start, baseline.End, ["no-such-database"],
                baselineDataStart: read => started = read, cancellationToken: ct);
            Assert.True(await started! < baseline.End);
        });

    /// <summary>The key, executions, duration and CPU of both windows, read by column: a comparison row needs Windows.</summary>
    private static async Task<List<string>> MeasuresAsync(NpgsqlCommand command, int first, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", new[] { 1, first, first + 1, first + 2, first + 4, first + 5, first + 6 }
                .Select(i => i == 1 ? reader.GetString(i) : Convert.ToDouble(reader.GetValue(i)).ToString("F3", System.Globalization.CultureInfo.InvariantCulture))));
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }
}
