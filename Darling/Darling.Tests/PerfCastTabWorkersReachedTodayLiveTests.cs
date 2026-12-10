/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10653: the PerfCast tab's read over a live scratch store, the store of
/// <see cref="HeadroomProjectionLimitsReadLiveTests.AWorkerSampleAtTheMaxWithAQueue_IsReachedToday_AtAValidTwiceTheQueries"/>: a worker
/// sample at the max with a task waiting, read at an accepted 2x on a valid fit, is reached today in the tab's read and in the rendered
/// limits table (STA), as get_headroom_projection gives it, never reached with growth.
/// </summary>
[Collection("live-postgres")]
public sealed class PerfCastTabWorkersReachedTodayLiveTests
{
    private const string Server = "darling-perfcast-workers-today";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    [Fact]
    public async Task AWorkerSampleAtTheMaxWithAQueue_ShowsReachedToday_AtAValidTwiceTheQueries()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast workers live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var bodySucceeded = false;
        try
        {
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                await using (var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", connection))
                {
                    if (await probe.ExecuteScalarAsync(ct) is true)
                    {
                        await DarlingMcpTestData.ExecAsync(connection, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
                    }
                }

                await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);
                await HeadroomProjectionLimitsReadLiveTests.SeedWorkersAtTheMaxAtGrowthAsync(connection, ct, ServerId, Server);
            }

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var query = new ViewerPerfCastQuery(
                new DarlingServer(ServerId, Server, Server, true, null), HeadroomProjectionLimitsReadLiveTests.WorkersAtTheMaxAsOf, 21,
                CpuHeadroomEngine.MaxLookaheadDays, 2.0, LevelShiftChoice.Unresolved);
            var read = await viewer.ReadPerfCastCpuAsync(query, ct);
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            Assert.Equal(2.0, read.Projection!.QueriesMultiplierApplied);
            Assert.Equal(DarlingSqlLimitsReader.StatusOk, read.Limits!.Status);
            var workers = Assert.Single(read.Limits.Summaries, s => s.Finding.Kind == SqlLimitKind.WorkerThreads);
            Assert.Equal(PerfCastHeadroomState.ReachedAtToday, workers.Summary.Headroom.State);
            string subject = PerfCastTab.LimitRows(new[] { workers.Summary })[0].Subject;

            StaTestThread.Run(() =>
            {
                var tab = new PerfCastTab();
                tab.Show(read);
                var rows = Assert.IsAssignableFrom<IReadOnlyList<PerfCastLimitRow>>(((DataGrid)tab.FindName("LimitsDataGrid")).ItemsSource);
                var row = Assert.Single(rows, r => r.Subject == subject);
                Assert.StartsWith(PerfCastTab.StateWords(PerfCastHeadroomState.ReachedAtToday), row.State, StringComparison.Ordinal);
                Assert.True(row.IsCurrentProblem, row.ToString());
                Assert.StartsWith("960 ", row.TodayUse, StringComparison.Ordinal);
            });
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
