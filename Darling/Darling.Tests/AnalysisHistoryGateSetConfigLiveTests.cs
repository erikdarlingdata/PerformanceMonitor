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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres and never touches another test's rows. */
/// <summary>
/// #11568: the analysis history gate's bounded probe goes out as one batch with no transaction block. A <c>SET LOCAL</c> as the batch's
/// first command makes PostgreSQL raise "SET LOCAL can only be used in transaction blocks" on every call, so the plan mode is set with
/// <c>set_config(..., true)</c>. These tests run the batch the service sends: it raises no such warning, the plan mode holds inside the
/// batch's implicit transaction and is the connection's own setting after it, and the probe's span is still read.
/// </summary>
public sealed class AnalysisHistoryGateSetConfigLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #11568 tests.";
    private const string SetLocalWarning = "can only be used in transaction blocks";
    private const int ServerId = 11568001;

    private static async Task<string> CurrentPlanModeAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT current_setting('plan_cache_mode')", connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    [Fact]
    public async Task TheBoundedProbeBatch_RaisesNoSetLocalOutsideTransactionWarning()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        var notices = new List<string>();
        connection.Notice += (_, e) => notices.Add(e.Notice.MessageText);
        await connection.OpenAsync(ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var engine = new DarlingAnalysisService(postgres).EngineFor(MonitoredEngineKind.SqlServer);
        var now = LiveClock.Now();

        await using (var batch = DarlingAnalysisService.BuildBoundedProbeBatch(connection, engine, ServerId, now.AddDays(-3), now))
        {
            await batch.ExecuteNonQueryAsync(ct);
        }

        var warned = notices.Where(n => n.Contains(SetLocalWarning, StringComparison.Ordinal)).ToList();
        Assert.True(warned.Count == 0, string.Join(" | ", warned));
    }

    [Fact]
    public async Task TheBoundedProbeBatch_HoldsForceCustomPlanInsideItself_AndLeavesTheConnectionsPlanModeAfterIt_AndStillReadsTheSpan()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var now = LiveClock.Now();
        await GateStore.SeedAsync(connection, "wait_stats", ServerId, now.AddHours(-10), now, 30, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var engine = new DarlingAnalysisService(postgres).EngineFor(MonitoredEngineKind.SqlServer);
        var before = await CurrentPlanModeAsync(connection, ct);
        Assert.NotEqual("force_custom_plan", before);

        double span;
        string inside;
        await using (var batch = DarlingAnalysisService.BuildBoundedProbeBatch(connection, engine, ServerId, now.AddDays(-3), now))
        {
            batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT current_setting('plan_cache_mode')"));
            await using var reader = await batch.ExecuteReaderAsync(ct);

            /* The plan-mode statement's one row, then the probe, then the setting read inside the same batch. */
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("force_custom_plan", reader.GetString(0));
            Assert.True(await reader.NextResultAsync(ct));
            Assert.True(await reader.ReadAsync(ct));
            span = Convert.ToDouble(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture);
            Assert.True(await reader.NextResultAsync(ct));
            Assert.True(await reader.ReadAsync(ct));
            inside = reader.GetString(0);
        }

        Assert.Equal("force_custom_plan", inside);
        Assert.Equal(10.0, span, 3);
        Assert.Equal(before, await CurrentPlanModeAsync(connection, ct));
    }
}
