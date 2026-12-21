/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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

    [Fact]
    public async Task DaysBuiltBeforeTheHotStoreReset_AreReadFromTheirSumsAfterIt_WithoutAnotherPass()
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
        var service = new LocalDataService(_store);
        var start = _today.AddDays(-9);
        var before = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(6, before.SummedDays.Count);
        var statementRows = CountOf("SELECT count(*) FROM object_usage_day_statements");
        Assert.True(statementRows > 0);

        await new ArchiveService(_store, _store.ArchivePath!, NullLogger<ArchiveService>.Instance).ArchiveAllAndResetAsync();
        Assert.Equal(0L, CountOf("SELECT count(*) FROM query_store_stats"));

        /* No pass has run since the reset: the days are summed from the restored tables, once each. */
        var after = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(before.SummedDays, after.SummedDays);
        Assert.Equal(statementRows, CountOf("SELECT count(*) FROM object_usage_day_statements"));
        var scanned = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var summed = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, after);
        Assert.NotEmpty(summed.Modules);
        Assert.Equal(
            scanned.Modules.OrderBy(m => m.ModuleName, StringComparer.Ordinal).Select(m => (m.ModuleName, m.Executions)),
            summed.Modules.OrderBy(m => m.ModuleName, StringComparer.Ordinal).Select(m => (m.ModuleName, m.Executions)));
    }
}
