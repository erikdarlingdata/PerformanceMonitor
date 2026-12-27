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

        Assert.Equal([("Burst", 25, 100, 25, 1L), ("Steady", 2, 2, 2, 4L)],
            applications.Select(a => (a.ApplicationName, a.AvgConnections, a.MaxConnections, a.AvgRunning, a.SampleCount)));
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
        ExpensiveQueryRow.SetCostShares(top, 730m, 24);
        var row = Assert.Single(top);

        Assert.Equal((600L, 10L, 20L), (row.TotalCpuMs, row.Executions, row.TotalReads));
        Assert.Equal(14.40m, Math.Round(row.MonthlyCostShare, 2));
        Assert.Equal(2, (await data.GetExpensiveQueriesAsync(ServerId, cancellationToken: ct)).Count);
    }
}
