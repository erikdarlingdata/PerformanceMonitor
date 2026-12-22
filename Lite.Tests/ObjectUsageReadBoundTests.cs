/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12758: the executions and references reads of <c>get_object_usage</c> take their raw rows up to one bound and check the Query Store
/// write counter, also when the plan reads some days from the day sums. The reply is held to the one-statement reply.
/// </summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageReadBoundTests : IDisposable
{
    private const int ServerId = 4260;
    private const int SeededDays = 12;

    /* One statement's three texts: the engine keeps the largest by bytes. The older day has the middle one, a later day the largest, the latest the smallest. */
    private const string MidText = "select 1 from Sales.dbo.MidView";
    private const string LargestText = "select 1 from Sales.dbo.ZetaView";
    private const string SmallestText = "select 1 from Sales.dbo.AlphaView";

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-bound-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private long _nextId = -1;

    public void Dispose()
    {
        _store?.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private DateTime WindowStart => _today.AddDays(-SeededDays - 1);

    private static void Run(DuckDBConnection connection, string sql, params object?[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }

        command.ExecuteNonQuery();
    }

    private void Snapshot(
        DuckDBConnection connection, DateTime at, DateTime intervalStart, string database, long? queryId, long intervalId, long executions,
        string module, string? text, bool viaDimension, DateTime? firstExecution = null)
    {
        if (viaDimension && text is not null)
        {
            Run(connection, "INSERT INTO query_text_dim (digest, query_text) SELECT unhex(sha256($1)), $1 WHERE NOT EXISTS (SELECT 1 FROM query_text_dim WHERE digest = unhex(sha256($1)))", text);
        }

        Run(
            connection,
            @"INSERT INTO query_store_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                 execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text, query_text_digest)
              SELECT $1, $2, $3, 'S', CAST($4 AS VARCHAR), CAST($5 AS BIGINT), 1, 'Regular', $6, CAST($7 AS BIGINT), $2, CAST($8 AS BIGINT), $9, COALESCE(CAST($12 AS TIMESTAMP), $9),
                     CASE WHEN $11 THEN NULL ELSE CAST($10 AS VARCHAR) END,
                     CASE WHEN $11 AND $10 IS NOT NULL THEN unhex(sha256($10)) END",
            _nextId--, at, ServerId, database, queryId, module, executions, intervalId, intervalStart, text, viaDimension, firstExecution);
    }

    /// <summary>
    /// Closed days. The database's own statements repeat on every day, one of them with no text. Another database's statements mention it
    /// on every day, on one day only with a text that does not mention it on another day and no text on the rest, never and with no text,
    /// or on three days with three texts that name different views and no text on the rest. One interval of the
    /// other database has snapshots on two raw days.
    /// </summary>
    private void SeedDays(DuckDBConnection c)
    {
        for (var d = 1; d <= SeededDays; d++)
        {
            var day = _today.AddDays(-d);
            var id = d * 100L;
            Snapshot(c, day.AddHours(3).AddMinutes(10), day.AddHours(3), "Sales", 1, id + 3, 5 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: d % 2 == 0);
            Snapshot(c, day.AddHours(3).AddMinutes(40), day.AddHours(3), "Sales", 1, id + 3, 9 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: d % 2 == 0);
            Snapshot(c, day.AddHours(9).AddMinutes(2), day.AddHours(9), "Sales", 2, id + 9, d, "dbo.OrderProc", "exec dbo.OrderProc", viaDimension: false);
            Snapshot(c, day.AddHours(21).AddMinutes(2), day.AddHours(21), "Sales", 3, id + 21, 6, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(21).AddMinutes(3), day.AddHours(21), "Sales", null, id + 21, 2, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(5).AddMinutes(5), day.AddHours(5), "Other", 10, id + 5, 11 + d, "Adhoc", "select 1 from Sales.dbo.OrdersView", viaDimension: d % 2 == 1);
            Snapshot(c, day.AddHours(6).AddMinutes(5), day.AddHours(6), "Other", 12, id + 6, 3, "Adhoc", d == 2 ? "select 1 from Sales.dbo.Calendar" : d == 7 ? "select 2" : null, viaDimension: false);
            Snapshot(c, day.AddHours(7).AddMinutes(5), day.AddHours(7), "Other", 13, id + 7, 4, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(8).AddMinutes(5), day.AddHours(8), "Other", 11, id + 8, 2, "Adhoc", "select 1 from dbo.Nothing", viaDimension: true);
            Snapshot(c, day.AddHours(10).AddMinutes(5), day.AddHours(10), "Other", 14, id + 10, 2, "Adhoc", d == 10 ? MidText : d == 8 ? LargestText : d == 4 ? SmallestText : null, viaDimension: false);
            if (d == 7)
            {
                var first = day.AddHours(23);
                Snapshot(c, day.AddHours(23).AddMinutes(50), first, "Other", 4, 777, 20, "dbo.StraddleProc", "exec dbo.StraddleProc", viaDimension: false, firstExecution: first);
                Snapshot(c, _today.AddDays(-6).AddMinutes(20), _today.AddDays(-6), "Other", 4, 777, 31, "dbo.StraddleProc", "exec dbo.StraddleProc", viaDimension: false, firstExecution: first);
            }
        }
    }

    /// <summary>Seeds, archives the older days into a parquet file, builds the sums, and opens the read service.</summary>
    private async Task<LocalDataService> OpenAsync()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromTemplateAsync();
        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        var archive = new ArchiveService(_store, _store.ArchivePath)
        {
            TimestampForTests = DateTime.UtcNow.AddDays(-4).ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture),
        };
        await archive.ArchiveOldDataAsync(hotDataHours: 4 * 24);
        await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        return new LocalDataService(_store);
    }

    private static string CanonNode(JsonNode? node) => node switch
    {
        null => "null",
        JsonArray a => "[" + string.Join(",", a.Select(CanonNode).OrderBy(s => s, StringComparer.Ordinal)) + "]",
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => "\"" + p.Key + "\":" + CanonNode(p.Value))) + "}",
        _ => node.ToJsonString(),
    };

    private static string Canon<T>(T reply) => CanonNode(JsonSerializer.SerializeToNode(reply, typeof(T)));

    /// <summary>The reply of the one-statement reads over every row of the window: the answer the split read has to give.</summary>
    private async Task<(string Executions, string References)> ScannedReplyAsync(LocalDataService service, string database)
    {
        var executions = await service.GetObjectExecutionsAsync(ServerId, database, WindowStart, null, ObjectUsageDayPlan.None);
        var references = await service.GetObjectReferencesAsync(ServerId, database, WindowStart, executions, null, null, ObjectUsageDayPlan.None);
        return (Canon(executions), Canon(references));
    }

    /// <summary>What a build that catalogs a day unusable does: the day's sums go, and the day is read from its rows.</summary>
    private void MakeDayUnusable(DateTime day)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            foreach (var table in new[] { "object_usage_day_statements", "object_usage_day_modules", "object_usage_day_texts" })
            {
                Run(c, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);
            }

            Run(c, "UPDATE object_usage_day_catalog SET usable = false WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);
        }
    }

    /// <summary>One row of the read database collected at <paramref name="at"/>, for a statement and its module.</summary>
    private void LandRow(DateTime at, long queryId, string module, string text)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, at, at, "Sales", queryId, queryId * 100, 3, module, text, viaDimension: false);
        }
    }

    /// <summary>A backfill slice: a write marked as one, stamped inside a day the plan reads from its rows.</summary>
    private void LandBackfillSlice(DateTime day)
    {
        using (_store!.QueryStoreRuns.BeginWrite(ServerId))
        {
            LandRow(day.AddHours(12), 62, "dbo.LandedProc", "select 1 from dbo.Landed");
        }
    }

    /// <summary>
    /// A plan that takes sums for some days reads the others from their rows. A backfill slice that lands in such a day between the two
    /// reads is in one read only unless the read runs again, and the reply is the one-statement reply (#12758).
    /// </summary>
    [Fact]
    public async Task ABackfillSliceInARawDayBetweenTheReads_OfAReadWithSums_GivesTheOneStatementReply()
    {
        var service = await OpenAsync();
        var day = _today.AddDays(-5);
        MakeDayUnusable(day);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                LandBackfillSlice(day);
            }

            return Task.CompletedTask;
        });

        Assert.NotNull(executions.DaySumsOf);
        Assert.True(fired > 0);
        var after = await ScannedReplyAsync(service, "Sales");
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));
    }

    /// <summary>
    /// A run that is writing when the plan is read commits its next batch under the same stamp, between the two reads. The run is counted only
    /// when it starts, so the bound leaves its stamp out of both reads, and the reply is the one of the rows below it (#12648, #12758).
    /// </summary>
    [Fact]
    public async Task ARunStillWriting_IsInNeitherRead_OfAReadWithSums()
    {
        var service = await OpenAsync();
        var stamp = _today.AddHours(1);
        var before = await ScannedReplyAsync(service, "Sales");
        using var run = _store!.QueryStoreRuns.Enter(ServerId, stamp);
        LandRow(stamp, 61, "dbo.EarlyProc", "select 1 from dbo.EarlyBatch");
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart, betweenReads: () =>
        {
            fired++;
            LandRow(stamp, 62, "dbo.LandedProc", "select 1 from dbo.Landed");
            return Task.CompletedTask;
        });

        Assert.Equal(1, fired);
        Assert.NotNull(executions.DaySumsOf);
        Assert.Equal(before.Executions, Canon(executions));
        Assert.Equal(before.References, Canon(references));
    }

    /// <summary>
    /// #12758: the newest stamp that bounds the reads is the one a read of the whole window gives: with rows only older than 2 days,
    /// with a run in flight, and in a window that starts after every row.
    /// </summary>
    [Theory]
    [InlineData("old rows only")]
    [InlineData("run in flight")]
    [InlineData("window after every row")]
    public async Task TheNewestStamp_IsTheOneTheWholeWindowGives(string shape)
    {
        var service = await OpenAsync();
        var start = WindowStart;
        DateTime? below = null;
        IDisposable? run = null;
        if (shape == "old rows only")
        {
            using (_store!.AcquireReadLock())
            using (var c = _store.CreateConnection())
            {
                c.Open();
                Run(c, "DELETE FROM query_store_stats WHERE server_id = $1 AND collection_time >= $2", ServerId, _today.AddDays(-2));
            }
        }
        else if (shape == "run in flight")
        {
            below = _today.AddDays(-5);
            run = _store!.QueryStoreRuns.Enter(ServerId, below.Value);
        }
        else
        {
            start = _today.AddDays(1);
        }

        DateTime expected;
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            using var command = c.CreateCommand();
            command.CommandText = "SELECT MAX(collection_time) FROM v_query_store_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3";
            command.Parameters.Add(new DuckDBParameter { Value = ServerId });
            command.Parameters.Add(new DuckDBParameter { Value = start.AddDays(-1) });
            command.Parameters.Add(new DuckDBParameter { Value = below ?? _today.AddDays(30) });
            expected = command.ExecuteScalar() is DateTime newest ? newest : DateTime.MinValue;
        }

        using (run)
        {
            Assert.Equal(expected, await service.ReadObjectUsageCollectedThroughAsync(ServerId, start, null));
        }
    }
}
