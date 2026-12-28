/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13324: the FinOps reads keep an average of a fraction of a read, so the grid has its decimals to show.</summary>
public sealed class FinOpsAverageReadsTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = 13324;
    private readonly SharedDuckDbFixture _fixture;

    public FinOpsAverageReadsTests(SharedDuckDbFixture fixture)
    {
        _fixture = fixture;
        fixture.ResetData();
    }

    [Fact]
    public async Task ExpensiveQueriesAndApplicationConnections_KeepAFractionOfARead()
    {
        var ct = TestContext.Current.CancellationToken;
        var at = DateTime.UtcNow.AddHours(-1);
        using (var connection = _fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(ct);
            string[] statements =
            [
                $@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                       delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, query_text)
                   VALUES (1, TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}', {ServerId}, 'S', 'Db', '0x11', '0x11', 16, 1000, 1000, 1, 'SELECT 1')",
                .. new[] { 0, 1 }.Select(reads => $@"INSERT INTO session_stats (collection_id, collection_time, server_id, server_name, program_name, connection_count,
                       running_count, sleeping_count, dormant_count, total_cpu_time_ms, total_reads, total_writes, total_logical_reads)
                   VALUES ({reads + 1}, TIMESTAMP '{at.AddMinutes(reads):yyyy-MM-dd HH:mm:ss}', {ServerId}, 'S', 'App', 1, 0, 1, 0, 1, {reads}, 0, {reads})"),
            ];
            foreach (var sql in statements)
            {
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                await command.ExecuteNonQueryAsync(ct);
            }
        }

        var data = new LocalDataService(_fixture.DuckDb);
        var query = Assert.Single(await data.GetExpensiveQueriesAsync(ServerId, cancellationToken: ct));
        var application = Assert.Single(await data.GetApplicationConnectionsAsync(ServerId, ct));

        Assert.Equal(0.0625, Convert.ToDouble(query.AvgReadsPerExec));
        Assert.Equal((0.5, 0.5), (Convert.ToDouble(application.AvgReads), Convert.ToDouble(application.AvgLogicalReads)));
    }

    /// <summary>#13431: a capture without the program stores no row for it and counts as 0 connections.</summary>
    [Fact]
    public async Task ApplicationConnections_AverageOverEveryCapture_NotOnlyTheOnesTheProgramWasIn()
    {
        var ct = TestContext.Current.CancellationToken;
        var at = DateTime.UtcNow.AddHours(-1);
        using (var connection = _fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(ct);
            (int Minute, string Program, int Connections)[] rows = [(0, "Burst", 100), (0, "Steady", 2), (1, "Steady", 2), (2, "Steady", 2), (3, "Steady", 2)];
            for (var i = 0; i < rows.Length; i++)
            {
                using var command = connection.CreateCommand();
                command.CommandText = $@"INSERT INTO session_stats (collection_id, collection_time, server_id, server_name, program_name, connection_count,
                       running_count, sleeping_count, dormant_count)
                   VALUES ({i + 1}, TIMESTAMP '{at.AddMinutes(rows[i].Minute):yyyy-MM-dd HH:mm:ss}', {ServerId}, 'S', '{rows[i].Program}', {rows[i].Connections}, {rows[i].Connections}, 0, 0)";
                await command.ExecuteNonQueryAsync(ct);
            }
        }

        var applications = await new LocalDataService(_fixture.DuckDb).GetApplicationConnectionsAsync(ServerId, ct);

        Assert.Equal([("Burst", 25m, 100, 25m, 1L), ("Steady", 2m, 2, 2m, 4L)],
            applications.Select(a => (a.ApplicationName, Convert.ToDecimal(a.AvgConnections), a.MaxConnections, Convert.ToDecimal(a.AvgRunning), a.SampleCount)));
    }

    /// <summary>#13431: a capture with no user session stores no row and logs a run with zero rows. It counts, a failed run and another collector do not.</summary>
    [Fact]
    public async Task ApplicationConnections_CountACaptureWithNoSessionAtAll()
    {
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        using (var connection = _fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(ct);
            var statements = Enumerable.Range(1, 24).Select(i => (Minutes: i * 5, Collector: "session_stats", Status: "SUCCESS"))
                .Append((Minutes: 3, Collector: "session_stats", Status: "ERROR")).Append((Minutes: 4, Collector: "wait_stats", Status: "SUCCESS"))
                .Select((run, i) => $@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                   VALUES ({i + 1}, {ServerId}, 'S', '{run.Collector}', TIMESTAMP '{now.AddMinutes(-run.Minutes):yyyy-MM-dd HH:mm:ss}', 5, '{run.Status}', {(run.Minutes == 60 ? 1 : 0)})")
                .Append($@"INSERT INTO session_stats (collection_id, collection_time, server_id, server_name, program_name, connection_count, running_count, sleeping_count, dormant_count)
                   VALUES (1, TIMESTAMP '{now.AddMinutes(-60):yyyy-MM-dd HH:mm:ss}', {ServerId}, 'S', 'Burst', 100, 6, 84, 1)");
            foreach (var sql in statements.ToList())
            {
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                await command.ExecuteNonQueryAsync(ct);
            }
        }

        var row = Assert.Single(await new LocalDataService(_fixture.DuckDb).GetApplicationConnectionsAsync(ServerId, ct));

        /* 100, 6, 84 and 1 over 24 captures. The last one is under 0.05 and is not 0 (#13834). */
        Assert.Equal((4.2m, 0.3m, 3.5m, 0.04166667m, 1L), (row.AvgConnections, row.AvgRunning, row.AvgSleeping, row.AvgDormant, row.SampleCount));
    }

    /// <summary>#13431: the run log outlives the rows of session_stats. A run that had rows and has none now is out of the average, a run that found no session is in it.</summary>
    [Fact]
    public async Task ApplicationConnections_LeaveOutACaptureWhoseRowsWerePurged()
    {
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        using (var connection = _fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(ct);
            for (var hour = 1; hour <= 12; hour++)
            {
                /* Hours 1 to 3 are stored, hour 4 found nothing, the rows of hours 5 to 12 were purged. */
                var at = $"TIMESTAMP '{now.AddHours(-hour):yyyy-MM-dd HH:mm:ss}'";
                using var command = connection.CreateCommand();
                command.CommandText = $@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                   VALUES ({hour}, {ServerId}, 'S', 'session_stats', {at}, 5, 'SUCCESS', {(hour == 4 ? 0 : 1)});"
                    + (hour > 3 ? "" : $@"INSERT INTO session_stats (collection_id, collection_time, server_id, server_name, program_name, connection_count, running_count, sleeping_count, dormant_count)
                   VALUES ({hour}, {at}, {ServerId}, 'S', 'Steady', 10, 2, 8, 0);");
                await command.ExecuteNonQueryAsync(ct);
            }
        }

        var row = Assert.Single(await new LocalDataService(_fixture.DuckDb).GetApplicationConnectionsAsync(ServerId, ct));

        /* 30 connections over 3 stored captures and 1 empty one. */
        Assert.Equal((7.5m, 3L), (row.AvgConnections, row.SampleCount));
    }

    /// <summary>#13509: runs that found no query store no row. They are read hours: the budget starts at the first of them, not at the first sample.
    /// A failed run and another collector's run read no queries.</summary>
    [Fact]
    public async Task ExpensiveQueries_AfterAQuietStart_ShareTheBudgetFromTheFirstRunOn()
    {
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        now = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, now.Kind);
        using (var connection = _fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(ct);
            (int HoursBack, string Collector, string Status, int Rows)[] runs = [(23, "query_stats", "ERROR", 0), (22, "wait_stats", "SUCCESS", 3), (20, "query_stats", "SUCCESS", 0), (1, "query_stats", "SUCCESS", 1)];
            for (var i = 0; i < runs.Length; i++)
            {
                using var command = connection.CreateCommand();
                command.CommandText = $@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                   VALUES ({i + 1}, {ServerId}, 'S', '{runs[i].Collector}', TIMESTAMP '{now.AddHours(-runs[i].HoursBack):yyyy-MM-dd HH:mm:ss}', 5, '{runs[i].Status}', {runs[i].Rows})";
                await command.ExecuteNonQueryAsync(ct);
            }
            using var sample = connection.CreateCommand();
            sample.CommandText = $@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                       delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, query_text)
                   VALUES (1, TIMESTAMP '{now.AddHours(-1):yyyy-MM-dd HH:mm:ss}', {ServerId}, 'S', 'Db', '0x11', '0x11', 5, 600000, 1000, 10, 'SELECT 1')";
            await sample.ExecuteNonQueryAsync(ct);
        }

        var top = await new LocalDataService(_fixture.DuckDb).GetExpensiveQueriesAsync(ServerId, cancellationToken: ct);
        /* $1 an hour, and the only query of the window. */
        ExpensiveQueryRow.SetCostShares(top, 0m, 24, now);
        Assert.Equal((decimal?)null, Assert.Single(top).MonthlyCostShare);
        ExpensiveQueryRow.SetCostShares(top, 730m, 24, now);
        Assert.Equal(20m, Math.Round((decimal)Assert.Single(top).MonthlyCostShare!, 2));
    }

    /// <summary>#13509: the cost is a share of the CPU of the whole window, and a sample with no CPU keeps its executions and reads.</summary>
    [Fact]
    public async Task ExpensiveQueries_ShareTheCpuOfTheWholeWindow_AndKeepASampleWithNoCpu()
    {
        var ct = TestContext.Current.CancellationToken;
        var at = DateTime.UtcNow.AddHours(-1);
        using (var connection = _fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(ct);
            (string Handle, int CpuUs)[] samples = [("0x11", 600_000), ("0x11", 0), ("0x22", 400_000), ("0x33", 0)];
            for (var i = 0; i < samples.Length; i++)
            {
                using var command = connection.CreateCommand();
                command.CommandText = $@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                       delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, query_text)
                   VALUES ({i + 1}, TIMESTAMP '{at.AddMinutes(i):yyyy-MM-dd HH:mm:ss}', {ServerId}, 'S', 'Db', '{samples[i].Handle}', '{samples[i].Handle}', 5, {samples[i].CpuUs}, 1000, 10, 'SELECT {samples[i].Handle}')";
                await command.ExecuteNonQueryAsync(ct);
            }
        }

        var data = new LocalDataService(_fixture.DuckDb);
        var top = await data.GetExpensiveQueriesAsync(ServerId, topN: 1, cancellationToken: ct);
        var row = Assert.Single(top);
        /* $1 an hour: the first stored sample is 2 hours before the first end, and before the whole window of the second. */
        var firstSample = new DateTime(at.Ticks - at.Ticks % TimeSpan.TicksPerSecond, at.Kind);
        ExpensiveQueryRow.SetCostShares(top, 730m, 24, firstSample.AddHours(2));
        Assert.Equal(1.20m, Math.Round((decimal)row.MonthlyCostShare!, 2));
        ExpensiveQueryRow.SetCostShares(top, 730m, 24, firstSample.AddHours(48));

        Assert.Equal((600L, 10L, 20L), (row.TotalCpuMs, row.Executions, row.TotalReads));
        Assert.Equal(14.40m, Math.Round((decimal)row.MonthlyCostShare!, 2));
        Assert.Equal(2, (await data.GetExpensiveQueriesAsync(ServerId, cancellationToken: ct)).Count);
    }
}
