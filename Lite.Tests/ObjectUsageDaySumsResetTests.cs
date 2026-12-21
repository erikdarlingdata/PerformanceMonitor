/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Darling.Tests;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12496: the per-day sums of <c>get_object_usage</c> survive the 512 MB archive-and-reset. The reset moves every hot row into an archive file,
/// which the read views still hold, so a day built before it still equals its rows and is read from its sums again at once.
/// </summary>
/* ArchiveAllAndResetAsync touches CollectionResetGate and ArchiveService's static archive lock, both process-wide. */
[Collection("CollectionResetGate")]
public sealed class ObjectUsageDaySumsResetTests : IDisposable
{
    private const int ServerId = 4260;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-daysums-reset-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private long _nextId = -1;

    public ObjectUsageDaySumsResetTests()
    {
        CollectionResetGate.ResetForTests();
    }

    public void Dispose()
    {
        _store?.Dispose();
        CollectionResetGate.ResetForTests();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private void Snapshot(DuckDBConnection connection, DateTime at, long queryId, long executions, string module)
    {
        using var command = connection.CreateCommand();
        command.CommandText = @"INSERT INTO query_store_stats
            (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
             execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
            VALUES ($1, $2, $3, 'S', 'Sales', $4, 1, 'Regular', $5, $6, $2, $4, $2, $2, 'select 1 from dbo.Orders')";
        foreach (var value in new object[] { _nextId--, at, ServerId, queryId, module, executions })
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        command.ExecuteNonQuery();
    }

    private long CountOf(string sql)
    {
        using (_store!.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            return Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
        }
    }

    /// <summary>Six closed days of two statements each, built into the sums. Returns the window start every read of these tests uses.</summary>
    private async Task<DateTime> BuildSixDaysAsync()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromTemplateAsync();
        using (_store.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            for (var d = 2; d <= 7; d++)
            {
                var at = _today.AddDays(-d).AddHours(3);
                Snapshot(connection, at, 1, 5 + d, "Adhoc");
                Snapshot(connection, at.AddHours(1), 2, 3 + d, "dbo.OrderProc");
            }
        }

        var built = await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(6, built);
        var start = _today.AddDays(-9);
        Assert.Equal(6, (await new LocalDataService(_store).PlanObjectUsageDaysAsync(ServerId, start)).SummedDays.Count);
        return start;
    }

    private async Task ResetFailingToRestoreAsync(string table)
    {
        ArchiveService.BeforePreservedTableRestoreForTests = t =>
        {
            if (t == table)
            {
                throw new InvalidOperationException("restore failed");
            }
        };
        try
        {
            await new ArchiveService(_store!, _store!.ArchivePath!, NullLogger<ArchiveService>.Instance).ArchiveAllAndResetAsync();
        }
        finally
        {
            ArchiveService.BeforePreservedTableRestoreForTests = null;
        }
    }

    private static IEnumerable<(string, long)> ModuleTotals(PerformanceMonitor.Common.ObjectExecutionWindow window) =>
        window.Modules.OrderBy(m => m.ModuleName, StringComparer.Ordinal).Select(m => (m.ModuleName, m.Executions));

    [Fact]
    public async Task DaysBuiltBeforeTheHotStoreReset_AreReadFromTheirSumsAfterIt_WithoutAnotherPass()
    {
        var start = await BuildSixDaysAsync();
        var service = new LocalDataService(_store!);
        var before = await service.PlanObjectUsageDaysAsync(ServerId, start);
        var statementRows = CountOf("SELECT count(*) FROM object_usage_day_statements");
        Assert.True(statementRows > 0);

        await new ArchiveService(_store!, _store!.ArchivePath!, NullLogger<ArchiveService>.Instance).ArchiveAllAndResetAsync();
        Assert.Equal(0L, CountOf("SELECT count(*) FROM query_store_stats"));

        /* No pass has run since the reset: the days are summed from the restored tables, once each. */
        var after = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(before.SummedDays, after.SummedDays);
        Assert.Equal(statementRows, CountOf("SELECT count(*) FROM object_usage_day_statements"));
        var scanned = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var summed = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, after);
        Assert.NotEmpty(summed.Modules);
        Assert.Equal(ModuleTotals(scanned), ModuleTotals(summed));
    }

    [Fact]
    public async Task AFailedSumsTableRestore_KeepsTheCatalogOut_AndTheNextStartPutsEveryTableBackOnce()
    {
        var start = await BuildSixDaysAsync();
        var service = new LocalDataService(_store!);
        var tables = ObjectUsageDaySums.AllTables.ToDictionary(t => t, t => CountOf($"SELECT count(*) FROM {t}"));
        Assert.All(tables.Values, rows => Assert.True(rows > 0));

        await ResetFailingToRestoreAsync(ObjectUsageDaySums.StatementsTable);

        /* The catalog vouches for the statements, which did not come back, so no day is read from sums that hold nothing of it. */
        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));
        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_statements"));
        Assert.Empty((await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays);
        Assert.True(PreservedTableRestore.IsRestorePendingFor(_store!.ArchivePath!, ObjectUsageDaySums.CatalogTable));

        /* The tables that did come back are restored again at the next start, and skip what they hold. */
        await _store.InitializeAsync();
        foreach (var (table, rows) in tables)
        {
            Assert.Equal(rows, CountOf($"SELECT count(*) FROM {table}"));
        }

        Assert.False(PreservedTableRestore.IsRestorePendingFor(_store.ArchivePath!, ObjectUsageDaySums.CatalogTable));
        Assert.Equal(6, (await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays.Count);
    }

    [Fact]
    public async Task AMissingSumsCopyAtTheNextStart_KeepsTheCatalogOut_SoItsDaysAreReadFromTheirRows()
    {
        var start = await BuildSixDaysAsync();
        await ResetFailingToRestoreAsync(ObjectUsageDaySums.StatementsTable);
        var copy = Directory.GetFiles(_store!.ArchivePath!, ObjectUsageDaySums.StatementsTable + ".parquet", SearchOption.AllDirectories).Single();
        File.Delete(copy);

        await _store.InitializeAsync();

        Assert.Equal(0L, CountOf("SELECT count(*) FROM object_usage_day_catalog"));
        Assert.True(PreservedTableRestore.IsRestorePendingFor(_store.ArchivePath!, ObjectUsageDaySums.CatalogTable), "the restore stays pending, so a later start retries");
        var service = new LocalDataService(_store);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Empty(plan.SummedDays);
        var scanned = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var read = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan);
        Assert.NotEmpty(read.Modules);
        Assert.Equal(ModuleTotals(scanned), ModuleTotals(read));
    }
}
