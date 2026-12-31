/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12402: the statement and executions reads under <c>get_object_usage</c> take a closed day's stored sums in place of its snapshots. These
/// tests seed a store whose days sit in the hot table and in a parquet archive file, build the sums, and hold the reply of the read that takes
/// them to the reply of the read that scans every snapshot, for each window and database, as a whole (every list and field, in a canonical order).
/// </summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageDaySumsTests : IDisposable
{
    internal const int ServerId = 4250;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-daysums-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private long _nextId = -1;

    /// <summary>The store and the day that <see cref="ObjectUsageDayBuilderTests"/> seeds with this class's helpers.</summary>
    internal DuckDbInitializer Store => _store!;

    internal DateTime Today => _today;

    public void Dispose()
    {
        _store?.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private string StorePath => Path.Combine(_root, "monitor.duckdb");

    internal static void Run(DuckDBConnection connection, string sql, params object?[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }

        command.ExecuteNonQuery();
    }

    /// <summary>One snapshot: the text inline, or (with <paramref name="viaDimension"/>) held once in the dimension and referenced by its digest.</summary>
    internal void Snapshot(
        DuckDBConnection connection, DateTime at, DateTime? intervalStart, string? database, long? queryId, long? intervalId, long? executions,
        string? module, string? text, bool viaDimension, DateTime? firstExecution = null, DateTime? sharedFirstExecution = null, int serverId = ServerId)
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
              SELECT $1, $2, $3, 'S', CAST($4 AS VARCHAR), CAST($5 AS BIGINT), 1, 'Regular', $6, CAST($7 AS BIGINT), $2, CAST($8 AS BIGINT), $9, COALESCE(CAST($13 AS TIMESTAMP), $9, $12),
                     CASE WHEN $11 THEN NULL ELSE CAST($10 AS VARCHAR) END,
                     CASE WHEN $11 AND $10 IS NOT NULL THEN unhex(sha256($10)) END",
            _nextId--, at, serverId, database, queryId, module, executions, intervalId, intervalStart, text, viaDimension, firstExecution ?? at, sharedFirstExecution);
    }

    /// <summary>The seed of every test: nine closed days, each with the shapes the reads dedup and filter on.</summary>
    internal void SeedDays(DuckDBConnection c)
    {
        for (var d = 1; d <= 9; d++)
        {
            var day = _today.AddDays(-d);
            var id = d * 100L;

            /* The database's own statements: two intervals, each collected twice (the newer count wins), and a tie on collection_time. */
            Snapshot(c, day.AddHours(3).AddMinutes(10), day.AddHours(3), "Sales", 1, id + 3, 5 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: true);
            Snapshot(c, day.AddHours(3).AddMinutes(40), day.AddHours(3), "Sales", 1, id + 3, 9 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: true);
            Snapshot(c, day.AddHours(15).AddMinutes(5), day.AddHours(15), "Sales", 1, id + 15, 3, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            Snapshot(c, day.AddHours(16).AddMinutes(5), day.AddHours(16), "Sales", 5, id + 16, 4, "Adhoc", "select 1 from dbo.Tie", viaDimension: true);
            Snapshot(c, day.AddHours(16).AddMinutes(5), day.AddHours(16), "Sales", 5, id + 16, 8, "Adhoc", "select 1 from dbo.Tie", viaDimension: true);

            /* A module, a statement without a text, a NULL query id and a NULL count as the newest snapshot. */
            Snapshot(c, day.AddHours(9).AddMinutes(2), day.AddHours(9), "Sales", 2, id + 9, d, "dbo.OrderProc", "exec dbo.OrderProc", viaDimension: false);
            Snapshot(c, day.AddHours(21).AddMinutes(2), day.AddHours(21), "Sales", 3, id + 21, 6, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(21).AddMinutes(3), day.AddHours(21), "Sales", null, id + 21, 2, "Adhoc", null, viaDimension: false);
            Snapshot(c, day.AddHours(11).AddMinutes(2), day.AddHours(11), "Sales", 4, id + 11, 7, "Adhoc", "select 1 from dbo.Old", viaDimension: false);
            Snapshot(c, day.AddHours(11).AddMinutes(32), day.AddHours(11), "Sales", 4, id + 11, null, "Adhoc", "select 1 from dbo.Old", viaDimension: false);

            /* Another database's statements: one names Sales in a three-part name and its text changes from day to day, one does not. */
            var mention = d % 3 == 0 ? "select 1 from Sales.dbo.OrdersView as v2" : "select 1 from Sales.dbo.OrdersView";
            Snapshot(c, day.AddHours(5).AddMinutes(5), day.AddHours(5), "Other", 10, id + 5, 11 + d, "Adhoc", mention, viaDimension: d % 2 == 0);
            Snapshot(c, day.AddHours(5).AddMinutes(35), day.AddHours(5), "Other", 10, id + 5, 12 + d, "Adhoc", mention, viaDimension: d % 2 == 0);
            Snapshot(c, day.AddHours(6).AddMinutes(5), day.AddHours(6), "Other", 11, id + 6, 2, "Adhoc", "select 1 from dbo.Nothing", viaDimension: true);
            Snapshot(c, day.AddHours(7).AddMinutes(5), day.AddHours(7), "Reports", 20, id + 7, 4, "dbo.ReportProc", "select 1 from [Sales].dbo.Calendar", viaDimension: false);
        }
    }

    /// <summary>Seeds, archives the older days into a parquet file, builds the sums, and opens the read service.</summary>
    private async Task<LocalDataService> OpenAsync(Action<DuckDBConnection>? extra = null)
    {
        var ct = TestContext.Current.CancellationToken;
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            /* One commit for the seed's rows, not one a row. */
            Run(c, "BEGIN TRANSACTION");
            SeedDays(c);
            extra?.Invoke(c);
            Run(c, "COMMIT");
        }

        await ArchiveAsync(DateTime.UtcNow.AddDays(-4), hotDataHours: 4 * 24);
        await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: ct);
        return new LocalDataService(_store);
    }

    internal async Task InitStoreAsync()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(StorePath);
        await _store.InitializeFromTemplateAsync();
    }

    /// <summary>Moves the hot rows older than <paramref name="hotDataHours"/> into a parquet file named for <paramref name="fileDate"/>.</summary>
    internal async Task ArchiveAsync(DateTime fileDate, int hotDataHours)
    {
        var archive = new ArchiveService(_store!, _store!.ArchivePath)
        {
            TimestampForTests = fileDate.ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture),
        };
        await archive.ArchiveOldDataAsync(hotDataHours: hotDataHours);
    }

    private static string CanonNode(JsonNode? node) => node switch
    {
        null => "null",
        JsonArray a => "[" + string.Join(",", a.Select(CanonNode).OrderBy(s => s, StringComparer.Ordinal)) + "]",
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => "\"" + p.Key + "\":" + CanonNode(p.Value))) + "}",
        _ => node.ToJsonString(),
    };

    /// <summary>A whole reply as text, every list in a canonical order: the reads' row order is the engine's, the rows are the answer.</summary>
    internal static string Canon<T>(T reply) => CanonNode(JsonSerializer.SerializeToNode(reply, typeof(T)));

    /// <summary>Reads one window both ways, asserts the two replies are equal, and returns the plan the sums read took.</summary>
    private async Task<ObjectUsageDayPlan> AssertSameReplyAsync(LocalDataService service, string database, DateTime windowStart)
    {
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, windowStart);
        var scannedExecutions = await service.GetObjectExecutionsAsync(ServerId, database, windowStart, null, ObjectUsageDayPlan.None);
        var summedExecutions = await service.GetObjectExecutionsAsync(ServerId, database, windowStart, null, plan);
        Assert.Equal(Canon(scannedExecutions), Canon(summedExecutions));

        var scannedReferences = await service.GetObjectReferencesAsync(ServerId, database, windowStart, scannedExecutions, null, null, ObjectUsageDayPlan.None);
        var summedReferences = await service.GetObjectReferencesAsync(ServerId, database, windowStart, scannedExecutions, null, null, plan);
        Assert.Equal(Canon(scannedReferences), Canon(summedReferences));
        return plan;
    }

    [Fact]
    public async Task ASumsStore_HasTheDaySumsTables()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(StorePath);
        await _store.InitializeFromTemplateAsync();
        long tables;
        using (_store.AcquireReadLock())
        using (var connection = _store.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'main' AND table_name IN " +
                "('object_usage_day_catalog', 'object_usage_day_statements', 'object_usage_day_modules', 'object_usage_day_texts', 'object_usage_text_dim')";
            tables = Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        Assert.Equal(5L, tables);
    }

    [Fact]
    public async Task TheSumsRead_ReturnsTheScanReply_ForEveryWindowAndDatabase()
    {
        var service = await OpenAsync();

        var windowsUsingSums = 0;
        foreach (var database in new[] { "Sales", "Other", "Reports", "Nomatch" })
        {
            for (var k = 1; k <= 10; k++)
            {
                /* A window that starts at noon cuts its first day, and one that starts at midnight keeps it whole. */
                foreach (var start in new[] { _today.AddDays(-k).AddHours(12), _today.AddDays(-k) })
                {
                    var plan = await AssertSameReplyAsync(service, database, start);
                    if (plan.UsesSums)
                    {
                        windowsUsingSums++;
                    }
                }
            }
        }

        Assert.True(windowsUsingSums > 20, "the sums must answer most windows, or the comparison is vacuous");

        /* A window of five days and a half takes the four whole days after its first, the rest from the rows. */
        var noon = await service.PlanObjectUsageDaysAsync(ServerId, _today.AddDays(-5).AddHours(12));
        Assert.Equal(4, noon.SummedDays.Count);
        Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), noon.SummedDays);
    }

    private static (string Name, long Executions, DateTime? Last)[] NamesOf(ObjectReferenceWindow read, params string[] names) =>
        read.References.Where(r => names.Contains(r.ObjectName)).OrderBy(r => r.ObjectName, StringComparer.Ordinal)
            .Select(r => (r.ObjectName, r.Executions, r.LastExecutionUtc)).ToArray();

    /// <summary>#14155: Query Store gave ids 60 (Sales) and 61 (Other) to another statement between two days. A snapshot of a day without
    /// any text, and an id with one text beside a NULL one, are there too.</summary>
    [Fact]
    public async Task AQueryIdUsedForTwoStatements_CountsEachStatementsObjectsWithItsOwnExecutions_FromTheRowsAndFromTheSums()
    {
        var before = _today.AddDays(-7).AddHours(8);
        var after = _today.AddDays(-2).AddHours(8);
        var service = await OpenAsync(c =>
        {
            Snapshot(c, before.AddMinutes(5), before, "Sales", 60, 7001, 4, "Adhoc", "select 1 from dbo.vBefore", viaDimension: true);
            Snapshot(c, before.AddMinutes(35), before, "Sales", 60, 7001, 30, "Adhoc", "select 1 from dbo.vBefore", viaDimension: true);
            Snapshot(c, after.AddMinutes(5), after, "Sales", 60, 1, 5, "Adhoc", "select 1 from dbo.vAfter", viaDimension: false);
            Snapshot(c, before.AddDays(1).AddMinutes(5), before.AddDays(1), "Sales", 60, 7002, 100, "Adhoc", null, viaDimension: false);

            Snapshot(c, before.AddMinutes(5), before, "Other", 61, 7003, 11, "Adhoc", "select 1 from Sales.dbo.vCross", viaDimension: false);
            Snapshot(c, after.AddMinutes(5), after, "Other", 61, 2, 1000, "Adhoc", "select 1 from dbo.Elsewhere", viaDimension: true);

            Snapshot(c, before.AddMinutes(5), before, "Sales", 62, 7004, 3, "Adhoc", "select 1 from dbo.vOneText", viaDimension: true);
            Snapshot(c, after.AddMinutes(5), after, "Sales", 62, 3, 6, "Adhoc", null, viaDimension: false);
        });

        var start = _today.AddDays(-9);
        var plan = await AssertSameReplyAsync(service, "Sales", start);
        Assert.Contains(DateOnly.FromDateTime(before), plan.SummedDays);
        Assert.Contains(DateOnly.FromDateTime(after), plan.SummedDays);

        var executions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan);
        var read = await service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, plan);
        Assert.Equal(
            new (string, long, DateTime?)[]
            {
                ("vAfter", 5, after.AddMinutes(5)),
                ("vBefore", 30, before.AddMinutes(35)),
                ("vCross", 11, before.AddMinutes(5)),
                ("vOneText", 9, after.AddMinutes(5)),
            },
            NamesOf(read, "vAfter", "vBefore", "vCross", "vOneText"));
    }

    /// <summary>#14155: on the day of the change the rows and the sums give each statement its own executions, and an object both statements
    /// name counts once per execution. An interval both statements share counts for the newer one, and the older keeps its names.</summary>
    [Fact]
    public async Task TheDayAQueryIdChangesItsStatement_NamesBothStatementsObjects_FromTheRowsAndFromTheSums()
    {
        var hour = _today.AddDays(-2).AddHours(8);
        var service = await OpenAsync(c =>
        {
            Snapshot(c, hour.AddMinutes(5), hour, "Sales", 60, 7001, 30, "Adhoc", "select 1 from dbo.vBefore", viaDimension: true);
            Snapshot(c, hour.AddHours(2).AddMinutes(5), hour.AddHours(2), "Sales", 60, 1, 5, "Adhoc", "select 1 from dbo.vAfter", viaDimension: false);

            Snapshot(c, hour.AddMinutes(5), hour, "Sales", 63, 1, 8, "Adhoc", "select 1 from dbo.vHidden", viaDimension: false);
            Snapshot(c, hour.AddMinutes(35), hour, "Sales", 63, 1, 2, "Adhoc", "select 1 from dbo.vShown", viaDimension: false);

            Snapshot(c, hour.AddMinutes(5), hour, "Sales", 64, 1, 30, "Adhoc", "select 1 from dbo.vShared", viaDimension: true);
            Snapshot(c, hour.AddHours(2).AddMinutes(5), hour.AddHours(2), "Sales", 64, 2, 5, "Adhoc", "select 2 from dbo.vShared", viaDimension: false);
        });

        var start = _today.AddDays(-5);
        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Contains(DateOnly.FromDateTime(hour), plan.SummedDays);
        var executions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan);
        string[] names = ["vAfter", "vBefore", "vHidden", "vShared", "vShown"];

        var rows = NamesOf(await service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, ObjectUsageDayPlan.None), names);
        Assert.Equal([("vAfter", 5L), ("vBefore", 30L), ("vHidden", 0L), ("vShared", 35L), ("vShown", 2L)], rows.Select(r => (r.Name, r.Executions)));

        var sums = NamesOf(await service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, plan), names);
        Assert.Equal(rows, sums);
    }

    [Fact]
    public async Task ADayWhoseRowsChangedAfterTheBuild_IsReadFromItsRows_AndTheReplyStaysTheScans()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var before = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Equal(5, before.SummedDays.Count);

        /* A late snapshot of an interval of day -3: the day's fingerprint no longer equals the stored one. */
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            var day = _today.AddDays(-3);
            Snapshot(c, day.AddHours(3).AddMinutes(55), day.AddHours(3), "Sales", 1, 303, 40, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
        }

        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Equal(4, plan.SummedDays.Count);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-3)), plan.SummedDays);
        }
    }

    [Fact]
    public async Task AnIntervalWithSnapshotsOnTwoDays_KeepsBothDaysOutOfTheSums_AndTheReplyStaysTheScans()
    {
        /* No interval start: the snapshots' own times place them, and one key's snapshots sit on two days. */
        var service = await OpenAsync(c =>
        {
            var late = _today.AddDays(-6).AddHours(23).AddMinutes(50);
            Snapshot(c, late, null, "Sales", 77, null, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: late);
            Snapshot(c, late.AddMinutes(20), null, "Sales", 77, null, 9, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: late);
        });

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-6)), plan.SummedDays);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-4)), plan.SummedDays);
        }
    }

    [Fact]
    public async Task AnIntervalWithAStartAndNoIntervalId_OnTwoDays_KeepsBothDaysOutOfTheSums_AndTheReplyStaysTheScans() =>
        await AssertAStraddlingIntervalStaysOutOfTheSums(nullQueryId: false);

    [Fact]
    public async Task AnIntervalWithAStartAndNoQueryId_OnTwoDays_KeepsBothDaysOutOfTheSums_AndTheReplyStaysTheScans() =>
        await AssertAStraddlingIntervalStaysOutOfTheSums(nullQueryId: true);

    /* Every snapshot has an interval start, so the null-start check passes and only the straddle check sees that the interval has a snapshot on each day.
       The key's NULL column must match NULL for the straddle check to find the other snapshot. */
    private async Task AssertAStraddlingIntervalStaysOutOfTheSums(bool nullQueryId)
    {
        var shared = _today.AddDays(-6).AddHours(22);
        var service = await OpenAsync(c =>
        {
            var onDayMinus6 = _today.AddDays(-6).AddHours(23);
            var onDayMinus5 = _today.AddDays(-5).AddHours(1);
            Snapshot(c, onDayMinus6.AddMinutes(10), onDayMinus6, "Sales", nullQueryId ? null : 78, nullQueryId ? 780 : null, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, sharedFirstExecution: shared);
            Snapshot(c, onDayMinus5.AddMinutes(10), onDayMinus5, "Sales", nullQueryId ? null : 78, nullQueryId ? 780 : null, 9, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, sharedFirstExecution: shared);
        });

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-6)), plan.SummedDays);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-4)), plan.SummedDays);
        }
    }

    [Fact]
    public async Task ASnapshotThatLandsOnTheNextDay_AfterTheDayWasBuilt_KeepsTheReplyTheScans()
    {
        /* No interval start: the first snapshot sits on day -6 when the sums are built, and the second lands on day -5 afterwards. */
        var first = _today.AddDays(-6).AddHours(23).AddMinutes(50);
        var service = await OpenAsync(c =>
            Snapshot(c, first, null, "Sales", 77, null, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: first));
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, first.AddMinutes(20), null, "Sales", 77, null, 9, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: first);
        }

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-6)), plan.SummedDays);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-4)), plan.SummedDays);
        }
    }

    [Fact]
    public async Task ADayWhoseBuildFails_IsCatalogedUnusable_AndTheOlderDaysStillBuild()
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            for (var d = 1; d <= 3; d++)
            {
                var at = _today.AddDays(-d).AddHours(3);
                Snapshot(c, at, at, "Sales", 1, d * 100L + 3, 5 + d, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            }

            /* The newest day holds a statement whose newest snapshot has no count, which the sums table refuses once its column is NOT NULL. */
            var newest = _today.AddDays(-1).AddHours(5);
            Snapshot(c, newest, newest, "Sales", 2, 199, null, "Adhoc", "select 1 from dbo.Old", viaDimension: false);
            Run(c, "ALTER TABLE object_usage_day_statements ALTER COLUMN executions SET NOT NULL");
        }

        for (var pass = 0; pass < 3; pass++)
        {
            await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 1, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        }

        var catalog = new List<(DateTime Day, bool Usable)>();
        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            using var command = c.CreateCommand();
            command.CommandText = "SELECT CAST(day AS TIMESTAMP), usable FROM object_usage_day_catalog WHERE server_id = $1 ORDER BY day";
            command.Parameters.Add(new DuckDBParameter { Value = ServerId });
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                catalog.Add((reader.GetDateTime(0), reader.GetBoolean(1)));
            }
        }

        Assert.Equal(
            new[] { (_today.AddDays(-3), true), (_today.AddDays(-2), true), (_today.AddDays(-1), false) },
            catalog.ToArray());
    }

    /// <summary>Asks for the store's write lock from a thread of its own, as a housekeeping writer does, and returns why it did not get it, or null.</summary>
    private Exception? WriterOutcome()
    {
        Exception? failure = null;
        var writer = new Thread(() =>
        {
            try
            {
                using (_store!.AcquireWriteLock(TimeSpan.FromSeconds(10)))
                {
                }
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        }) { IsBackground = true };
        writer.Start();
        return writer.Join(TimeSpan.FromSeconds(60)) ? failure : new TimeoutException("the writer neither got the lock nor gave up");
    }

    /// <summary>
    /// Pins the slicing: each built day runs its clear, prepare, straddle, statements, modules, texts and catalog slices as seven holds, and no hold is still
    /// open when a step ends. The writer asks after the hold, so what fails on a build that holds across steps is the lock, and what fails on
    /// a build that merges slices is the step count. A writer that asks during a hold is the next test.
    /// </summary>
    [Fact]
    public async Task EachDayIsBuiltInSevenSlices_AndNoHoldOutlastsItsStep()
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        /* The outcomes are checked after the build, since the builder's catch blocks swallow a failure thrown from the seam. */
        var steps = new List<string>();
        var writerFailures = new List<Exception>();
        await ObjectUsageDaySums.BuildAsync(
            _store, logger: null, maxDays: 2, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken,
            afterStep: step =>
            {
                steps.Add(step);
                if (WriterOutcome() is { } failure)
                {
                    writerFailures.Add(failure);
                }
            });

        Assert.Empty(writerFailures);
        Assert.DoesNotContain("day unusable", steps);
        Assert.Contains("server list", steps);
        Assert.Contains("due scan", steps);
        Assert.Equal(2, steps.Count(s => s == "day catalog"));
        foreach (var slice in new[] { "day clear", "day prepare", "day straddle", "day statements", "day modules", "day texts" })
        {
            Assert.Equal(2, steps.Count(s => s == slice));
        }
    }

    /// <summary>
    /// A poll clock that never times out: a writer asks again when the builder's yield raises its wake, or at once when the yield is already
    /// counted (a raise before the writer took its wake is not seen by the wait). <paramref name="asked"/> shows the writer queued after a
    /// failed ask, and <paramref name="onYield"/> runs once, before the writer's next ask, so that ask finds the lock free.
    /// </summary>
    internal sealed class WakeOnlyPollClock(Func<bool> yielded, Action onYield, Task stop, Action asked) : IWritePollClock
    {
        private bool _released;

        public long NowTicks() => 0;

        public void WaitForWakeOrTime(Task wake, TimeSpan duration)
        {
            asked();
            if (_released || !yielded())
            {
                Task.WaitAny(new[] { wake, stop }, TimeSpan.FromSeconds(30));
            }

            if (!_released && yielded())
            {
                _released = true;
                onYield();
            }
        }
    }

    /// <summary>Another reader's hold and a writer on a thread of its own: the hold fails the writer's first ask, so the writer is polling.</summary>
    internal sealed class PollingWriterRig(DuckDbInitializer store)
    {
        private static readonly TimeSpan Hang = TimeSpan.FromSeconds(30);
        private readonly ManualResetEventSlim _writerAsked = new(false);
        private readonly ManualResetEventSlim _otherHeld = new(false);
        private readonly ManualResetEventSlim _otherRelease = new(false);
        private readonly ManualResetEventSlim _writerHeld = new(false);
        private readonly TaskCompletionSource _stop = new();
        private Thread? _otherReader;
        private Thread? _writer;

        internal Exception? WriterFailure { get; private set; }

        internal Task Stop => _stop.Task;

        internal void StartWriterBehindAnotherReader()
        {
            _otherReader = new Thread(() =>
            {
                using (store.AcquireReadLock())
                {
                    _otherHeld.Set();
                    _otherRelease.Wait(Hang);
                }
            }) { IsBackground = true };
            _otherReader.Start();
            if (!_otherHeld.Wait(Hang))
            {
                throw new TimeoutException("the other reader never took the read lock");
            }

            _writer = new Thread(() =>
            {
                try
                {
                    using (store.AcquireWriteLock(Hang))
                    {
                        _writerHeld.Set();
                    }
                }
                catch (Exception ex)
                {
                    WriterFailure = ex;
                }
            }) { IsBackground = true };
            _writer.Start();
            if (!_writerAsked.Wait(Hang))
            {
                throw new TimeoutException("the writer never asked for the lock");
            }
        }

        /// <summary>Raised by the poll clock when the writer's ask has failed and it is about to wait.</summary>
        internal void WriterAsked() => _writerAsked.Set();

        internal bool WriterHoldsTheLock() => _writerHeld.Wait(Hang);

        internal void ReleaseOtherReader()
        {
            _otherRelease.Set();
            _otherReader?.Join(Hang);
        }

        internal void Finish()
        {
            _stop.TrySetResult();
            ReleaseOtherReader();
            _writer?.Join(Hang);
        }
    }

    /// <summary>
    /// A writer already polling when a step's hold ends (held off by another reader until the builder's yield wakes it) takes the lock
    /// before the builder's next hold begins. Without the yield nothing wakes the writer, so it is still polling at the next step.
    /// </summary>
    [Fact]
    public async Task AWriterPollingWhenAStepEnds_GetsTheLockBeforeTheNextStep()
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        var store = _store!;
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        store.NotesNoMeasuredReadHoldForTests = true;
        var rig = new PollingWriterRig(store);
        store.WritePollClockForTests = new WakeOnlyPollClock(() => store.PollingWriterYieldCountForTests > 0, rig.ReleaseOtherReader, rig.Stop, rig.WriterAsked);
        var yields = -1;
        var heldBeforeNextStep = false;
        try
        {
            await ObjectUsageDaySums.BuildAsync(
                store, logger: null, maxDays: 1, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken,
                afterStep: step =>
                {
                    if (step == "server list")
                    {
                        rig.StartWriterBehindAnotherReader();
                    }
                    else if (step == "watermark")
                    {
                        yields = store.PollingWriterYieldCountForTests;
                        heldBeforeNextStep = yields > 0 && rig.WriterHoldsTheLock();
                    }
                });
        }
        finally
        {
            rig.Finish();
        }

        Assert.Null(rig.WriterFailure);
        Assert.True(yields > 0, "the builder did not yield to the writer that was polling when its step ended");
        Assert.True(heldBeforeNextStep, "the writer did not hold the lock before the builder's next step");
    }

    [Fact]
    public async Task ADayStoppedAfterItsFirstSums_HasNoCatalogRow_AndTheReadTakesItFromItsRows()
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        await ArchiveAsync(DateTime.UtcNow.AddDays(-4), hotDataHours: 4 * 24);

        /* Newest first: the third day stops after its statements slice, so the two days before it are built and the third holds some sums and no catalog row. */
        var statementSlices = 0;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ObjectUsageDaySums.BuildAsync(
            _store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken,
            afterStep: step =>
            {
                if (step == "day statements" && ++statementSlices == 3)
                {
                    throw new OperationCanceledException();
                }
            }));

        var stoppedDay = _today.AddDays(-3);
        long catalogRows;
        long statementRows;
        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            catalogRows = RowCount(c, "SELECT count(*) FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE)", stoppedDay);
            statementRows = RowCount(c, "SELECT count(*) FROM object_usage_day_statements WHERE server_id = $1 AND day = CAST($2 AS DATE)", stoppedDay);
        }

        Assert.Equal(0L, catalogRows);
        Assert.True(statementRows > 0, "the day stopped before its first sums were written, so the stop proves nothing");

        var service = new LocalDataService(_store);
        var start = _today.AddDays(-6).AddHours(12);
        foreach (var database in new[] { "Sales", "Other", "Reports" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Equal(new[] { DateOnly.FromDateTime(_today.AddDays(-2)), DateOnly.FromDateTime(_today.AddDays(-1)) }, plan.SummedDays.OrderBy(d => d).ToArray());
        }
    }

    private void ArchiveNow(DateTime fileDate, int hotDataHours) => ArchiveAsync(fileDate, hotDataHours).GetAwaiter().GetResult();

    /// <summary>
    /// #14023: a writer gets in after the named slice, a late snapshot lands and the older days move to the archive. The reads equal the rows
    /// after that pass and after the next, which leaves no day unbuilt. A server whose rows are all 60 days old is on the list
    /// although its rows change sides between two slices of it.
    /// </summary>
    [Theory]
    [InlineData("server list older")]
    [InlineData("day clear")]
    [InlineData("day straddle")]
    public async Task AWriteAndAnArchiveMoveBetweenTwoSlices_LeaveTheSumsRight(string slice)
    {
        const int OldServer = ServerId + 1;
        var ct = TestContext.Current.CancellationToken;
        await InitStoreAsync();
        var store = _store!;
        var old = _today.AddDays(-60).AddHours(3);
        using (store.AcquireReadLock())
        using (var c = store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
            Snapshot(c, old, old, "Sales", 1, 9003, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false, serverId: OldServer);
        }

        var moved = false;
        Exception? writerFailure = null;
        await ObjectUsageDaySums.BuildAsync(
            store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: ct,
            afterStep: step =>
            {
                if (step != slice || moved)
                {
                    return;
                }

                moved = true;
                writerFailure = WriterOutcome();
                using (store.AcquireReadLock())
                using (var c = store.CreateConnection())
                {
                    c.Open();
                    Snapshot(c, _today.AddDays(-1).AddHours(3).AddMinutes(55), _today.AddDays(-1).AddHours(3), "Sales", 1, 103, 40, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
                }

                ArchiveNow(DateTime.UtcNow.AddDays(-4), hotDataHours: 4 * 24);
            });

        Assert.True(moved, $"the pass has no slice '{slice}'");
        Assert.Null(writerFailure);
        var service = new LocalDataService(store);
        var start = _today.AddDays(-6).AddHours(12);
        foreach (var database in new[] { "Sales", "Other", "Reports" })
        {
            await AssertSameReplyAsync(service, database, start);
        }

        await ObjectUsageDaySums.BuildAsync(store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: ct);

        foreach (var database in new[] { "Sales", "Other", "Reports" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Equal(5, plan.SummedDays.Count);
        }

        using (store.AcquireReadLock())
        using (var c = store.CreateConnection())
        {
            c.Open();
            Assert.Equal(1L, CountOf(c, $"SELECT count(*) FROM object_usage_day_catalog WHERE usable AND server_id = {OldServer}"));
        }
    }

    /// <summary>
    /// A snapshot of a day arrives after the day's statements slice: the catalog slice finds rows that no longer match the first slice's
    /// fingerprint, so the pass writes no catalog row and does not count the day, the reads take the day from its rows, and the next pass builds it.
    /// </summary>
    [Fact]
    public async Task ADayWhoseRowsMovedAfterItsStatementsSlice_GetsNoCatalogRow_AndTheNextPassBuildsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await InitStoreAsync();
        var store = _store!;
        using (store.AcquireReadLock())
        using (var c = store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        await ArchiveAsync(DateTime.UtcNow.AddDays(-4), hotDataHours: 4 * 24);

        /* Newest first: the first statements slice is the newest day's, and the late snapshot adds an execution count to one of its intervals. */
        var movedDay = _today.AddDays(-1);
        var moved = false;
        var built = await ObjectUsageDaySums.BuildAsync(
            store, logger: null, maxDays: 3, nowUtc: _today.AddHours(12), cancellationToken: ct,
            afterStep: step =>
            {
                if (step == "day statements" && !moved)
                {
                    using (store.AcquireReadLock())
                    using (var c = store.CreateConnection())
                    {
                        c.Open();
                        Snapshot(c, movedDay.AddHours(3).AddMinutes(55), movedDay.AddHours(3), "Sales", 1, 103, 40, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
                    }

                    moved = true;
                }
            });

        Assert.True(moved, "the late snapshot was never written, so the pass proves nothing");
        Assert.Equal(0L, CatalogRowsOf(movedDay));
        Assert.Equal(2, built);

        var service = new LocalDataService(store);
        var start = _today.AddDays(-6).AddHours(12);
        var expectedAfterFirstPass = new[] { DateOnly.FromDateTime(_today.AddDays(-3)), DateOnly.FromDateTime(_today.AddDays(-2)) };
        foreach (var database in new[] { "Sales", "Other", "Reports" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Equal(expectedAfterFirstPass, plan.SummedDays.OrderBy(d => d).ToArray());
        }

        var rebuilt = await ObjectUsageDaySums.BuildAsync(store, logger: null, maxDays: 1, nowUtc: _today.AddHours(12), cancellationToken: ct);
        Assert.Equal(1, rebuilt);
        Assert.Equal(1L, CatalogRowsOf(movedDay));

        var expectedAfterSecondPass = new[] { DateOnly.FromDateTime(_today.AddDays(-3)), DateOnly.FromDateTime(_today.AddDays(-2)), DateOnly.FromDateTime(movedDay) };
        foreach (var database in new[] { "Sales", "Other", "Reports" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Equal(expectedAfterSecondPass, plan.SummedDays.OrderBy(d => d).ToArray());
        }
    }

    /// <summary>What a build that catalogs a day unusable does: the day's sums go, and its catalog row says it is not usable.</summary>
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

    /// <summary>
    /// True when another thread takes the store's write lock. A read lock held across the caller refuses it until the wait ends, so the
    /// caller's thread stays blocked here and a read held by the caller is released on the thread that took it.
    /// </summary>
    private bool WriteLockIsFree()
        => Task.Run(() =>
        {
            try
            {
                using (_store!.AcquireWriteLock(TimeSpan.FromSeconds(2)))
                {
                    return true;
                }
            }
            catch (StoreLockTimeoutException)
            {
                return false;
            }
        }).GetAwaiter().GetResult();

    private async Task<(string Executions, string References)> ScannedReplyAsync(LocalDataService service, string database, DateTime start)
    {
        var executions = await service.GetObjectExecutionsAsync(ServerId, database, start, null, ObjectUsageDayPlan.None);
        var references = await service.GetObjectReferencesAsync(ServerId, database, start, executions, null, null, ObjectUsageDayPlan.None);
        return (Canon(executions), Canon(references));
    }

    [Fact]
    public async Task BetweenThePlanAndTheReads_NoReadLockIsHeld_SoAWriterGetsIn()
    {
        var service = await OpenAsync();
        var taken = false;

        await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", _today.AddDays(-6).AddHours(12), afterPlan: () =>
        {
            taken = WriteLockIsFree();
            return Task.CompletedTask;
        });

        Assert.True(taken);
    }

    [Fact]
    public async Task BetweenTheExecutionsAndReferencesReads_NoReadLockIsHeld_SoAWriterGetsIn()
    {
        var service = await OpenAsync();
        var taken = false;

        await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", _today.AddDays(-6).AddHours(12), betweenReads: () =>
        {
            taken = WriteLockIsFree();
            return Task.CompletedTask;
        });

        Assert.True(taken);
    }

    [Fact]
    public async Task ASumsChangeBetweenThePlanAndTheReads_RunsTheSplitReadAgain_AndTheReplyIsTheScans()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var scanned = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            fired++;
            MakeDayUnusable(_today.AddDays(-3));
            return Task.CompletedTask;
        });

        Assert.Equal(2, fired);
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    [Fact]
    public async Task AnArchiveViewChangeBetweenThePlanAndTheReads_RunsTheSplitReadAgain_AndTheReplyIsTheScans()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var scanned = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            if (fired++ == 0)
            {
                _store!.BumpArchiveViewGeneration();
            }

            return Task.CompletedTask;
        });

        Assert.Equal(2, fired);
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    [Fact]
    public async Task APlanThatKeepsChanging_EndsOnTheOneTransactionRead_AndTheReplyIsTheScans()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var scanned = await ScannedReplyAsync(service, "Sales", start);
        var pruned = new[] { -3, -2, -1 };
        var fired = 0;
        var phases = new ReadPhaseSplit();
        var inTheTransaction = TimeSpan.FromMilliseconds(1500);
        var statementReads = 0;
        service.InObjectUsageHoldForTests = (read, _) => statementReads += fired == 3 && read == LocalDataService.ObjectUsageStatementsReadName ? 1 : 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, phases, afterPlan: () =>
        {
            /* Every try's plan is changed by the time its reads end: two split tries, then the one-transaction read. */
            MakeDayUnusable(_today.AddDays(pruned[fired++]));
            if (fired == 3)
            {
                TestWait.Elapse(inTheTransaction);
            }

            return Task.CompletedTask;
        });

        Assert.Equal(3, fired);
        /* The days -3, -2 and -1 are raw by then, and one statement over several days with their texts can need more memory than DuckDB may take. */
        Assert.True(statementReads >= 3, $"{statementReads} statements read the raw days");
        /* The transaction is one hold, and the slow-read line names it when it is the longest (#14220). */
        var longest = Regex.Match(phases.Describe(phases.Total), @"longest hold (\d+) ms");
        Assert.True(longest.Success && long.Parse(longest.Groups[1].Value, CultureInfo.InvariantCulture) >= inTheTransaction.TotalMilliseconds - 50, longest.Value);
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    /// <summary>A collection newer than every stored row of the server: a module run, and a statement that names a table no other row names.</summary>
    private void LandCollection(int serverId)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, _today.AddTicks(10), _today.AddTicks(10), "Sales", 62, 6200, 3, "dbo.LandedProc", "select 1 from dbo.Landed", viaDimension: false, serverId: serverId);
        }
    }

    /// <summary>With the sums catalog gone the plan takes no day, so both reads scan every row (#12648).</summary>
    private void DropTheSumsCatalog()
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Run(c, "DROP TABLE object_usage_day_catalog");
        }
    }

    /// <summary>
    /// A read that takes no sums bounds both reads by the newest collection_time, so a collection that lands between them is in neither and
    /// the reply is the one before it landed (#12648).
    /// </summary>
    [Fact]
    public async Task ACollectionLandingBetweenTheReads_OfAReadWithNoSums_IsInNeitherRead()
    {
        var service = await OpenAsync();
        DropTheSumsCatalog();
        var start = _today.AddDays(-6).AddHours(12);
        Assert.False((await service.PlanObjectUsageDaysAsync(ServerId, start)).UsesSums);
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            fired++;
            LandCollection(ServerId);
            return Task.CompletedTask;
        });

        Assert.Equal(1, fired);
        Assert.Equal(before.Executions, Canon(executions));
        Assert.Equal(before.References, Canon(references));
        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
    }

    /// <summary>A server with no row in the window has no newest collection_time, and a collection landing between its reads is still in neither (#12648).</summary>
    [Fact]
    public async Task ACollectionLandingBetweenTheReads_OfAServerWithNoRows_IsInNeitherRead()
    {
        var service = await OpenAsync();
        const int emptyServer = ServerId + 1;
        var start = _today.AddDays(-6).AddHours(12);

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(emptyServer, "Sales", start, betweenReads: () =>
        {
            LandCollection(emptyServer);
            return Task.CompletedTask;
        });

        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Assert.Equal(1L, CountOf(c, "SELECT COUNT(*) FROM query_store_stats WHERE server_id = $1", emptyServer));
        }

        Assert.Empty(executions.Modules);
        Assert.Null(executions.CoveredToUtc);
        Assert.Empty(references.References);
        Assert.Equal(0L, references.Statements);
    }

    /// <summary>A collection that lands after the plan and before the executions read is in both reads of a read with no sums, so the bound is read after the plan (#12648).</summary>
    [Fact]
    public async Task ACollectionLandingAfterThePlan_OfAReadWithNoSums_IsInBothReads()
    {
        var service = await OpenAsync();
        DropTheSumsCatalog();
        var start = _today.AddDays(-6).AddHours(12);
        var before = await ScannedReplyAsync(service, "Sales", start);

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            LandCollection(ServerId);
            return Task.CompletedTask;
        });

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.References, after.References);
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));
    }

    /// <summary>One database's batch of a Query Store run stamped <paramref name="at"/>, for a statement and, when it is one, its module.</summary>
    private void LandBatch(DateTime at, string database, long queryId, string module, string text, int serverId = ServerId)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, at, at, database, queryId, queryId * 100, 3, module, text, viaDimension: false, serverId: serverId);
        }
    }

    /// <summary>
    /// A Query Store run commits one batch per database under one stamp, so a batch of a run still writing can land between the two reads
    /// whatever the newest stamp is. The reads leave the run out whole: a late batch of the read database, or of another database whose text
    /// names it, is in neither, and the reply is the one of the rows below the run's stamp (#12648).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunStillWriting_HasItsLateBatchInNeitherRead_OfAReadWithNoSums(bool lateBatchIsAnotherDatabase)
    {
        var service = await OpenAsync();
        DropTheSumsCatalog();
        var start = _today.AddDays(-6).AddHours(12);
        var stamp = _today.AddTicks(10);
        var before = await ScannedReplyAsync(service, "Sales", start);

        using var run = _store!.QueryStoreRuns.Enter(ServerId, stamp);
        LandBatch(stamp, "Archive", 70, "Adhoc", "select 1 from dbo.EarlyBatch");
        var fired = 0;
        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            fired++;
            if (lateBatchIsAnotherDatabase)
            {
                LandBatch(stamp, "Other", 71, "Adhoc", "select 1 from Sales.dbo.LateView");
            }
            else
            {
                LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
            }

            return Task.CompletedTask;
        });

        Assert.Equal(1, fired);
        Assert.Equal(before.Executions, Canon(executions));
        Assert.Equal(before.References, Canon(references));
        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.References, after.References);
    }

    /// <summary>
    /// A run that has ended is final: the newest one is in both reads, so the reply does not lag a collection behind when nothing is landing.
    /// Another server's run, older than the stamp, holds nothing back (#12648).
    /// </summary>
    [Fact]
    public async Task TheNewestEndedRun_IsInBothReads_OfAReadWithNoSums_WhateverAnotherServerIsRunning()
    {
        var service = await OpenAsync();
        DropTheSumsCatalog();
        var start = _today.AddDays(-6).AddHours(12);
        var stamp = _today.AddTicks(10);
        var before = await ScannedReplyAsync(service, "Sales", start);

        using (_store!.QueryStoreRuns.Enter(ServerId, stamp))
        {
            LandBatch(stamp, "Archive", 70, "Adhoc", "select 1 from dbo.EarlyBatch");
            LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
        }

        using var anotherServersRun = _store.QueryStoreRuns.Enter(ServerId + 1, _today);
        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start);

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));
    }

    /// <summary>A server whose only rows are of a run still writing has nothing final to read: both reads are empty, and neither fails (#12648).</summary>
    [Fact]
    public async Task AServerWhoseOnlyRowsAreOfARunStillWriting_ReadsNothing()
    {
        var service = await OpenAsync();
        const int firstRunServer = ServerId + 2;
        var stamp = _today.AddTicks(10);
        var start = _today.AddDays(-6).AddHours(12);

        using var run = _store!.QueryStoreRuns.Enter(firstRunServer, stamp);
        LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed", firstRunServer);
        var (executions, references) = await service.ReadObjectUsageStatementsAsync(firstRunServer, "Sales", start);

        Assert.Empty(executions.Modules);
        Assert.Null(executions.CoveredToUtc);
        Assert.Empty(references.References);
        Assert.Equal(0L, references.Statements);
    }

    /// <summary>
    /// A Query Store backfill slice is stamped at its slice ceiling, below the newest stamp, so the bound does not leave it out. The slice's
    /// write is marked, and a read it straddles reads again: the reply is the one before the slice or the one after it, never a read of each (#12715).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABackfillSliceLandingBetweenTheReads_OfAReadWithNoSums_GivesTheReplyBeforeOrAfter(bool writeUnderWayAtTheStart)
    {
        var service = await OpenAsync();
        DropTheSumsCatalog();
        var start = _today.AddDays(-6).AddHours(12);
        var sliceCeiling = _today.AddDays(-2).AddHours(1);
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        using var underWay = writeUnderWayAtTheStart ? _store!.QueryStoreRuns.BeginWrite(ServerId) : null;
        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                using (writeUnderWayAtTheStart ? null : _store!.QueryStoreRuns.BeginWrite(ServerId))
                {
                    LandBatch(sliceCeiling, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
                }
            }

            return Task.CompletedTask;
        });

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        var asBefore = Canon(executions) == before.Executions && Canon(references) == before.References;
        var asAfter = Canon(executions) == after.Executions && Canon(references) == after.References;
        Assert.True(asBefore || asAfter);
    }

    /// <summary>A delete of the server's Query Store rows under the write lock, between the reads, leaves the reply as it was before the delete or as it is after it (#12715).</summary>
    [Fact]
    public async Task ADeleteOfQueryStoreRowsBetweenTheReads_OfAReadWithNoSums_GivesTheReplyBeforeOrAfter()
    {
        var service = await OpenAsync();
        DropTheSumsCatalog();
        var start = _today.AddDays(-6).AddHours(12);
        LandBatch(_today.AddDays(-2).AddHours(1), "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                using (_store!.AcquireWriteLock(TimeSpan.FromSeconds(2)))
                using (var c = _store.CreateConnection())
                {
                    c.Open();
                    Run(c, "DELETE FROM query_store_stats WHERE server_id = $1 AND query_id = 62", ServerId);
                    _store.QueryStoreRuns.NoteWriteToAllServers();
                }
            }

            return Task.CompletedTask;
        });

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        var asBefore = Canon(executions) == before.Executions && Canon(references) == before.References;
        var asAfter = Canon(executions) == after.Executions && Canon(references) == after.References;
        Assert.True(asBefore || asAfter);
    }

    /// <summary>
    /// A run stamped below the newest stamp (a clock set back) that enters after the bound is read, lands a batch between the two reads and ends
    /// is in the second read only unless the read runs again. The reply is the one before the run or the one after it, never a read of each (#12715).
    /// </summary>
    [Fact]
    public async Task ARunBelowTheNewestStampEnteringBetweenTheReads_OfAReadWithNoSums_GivesTheReplyBeforeOrAfter()
    {
        var service = await OpenAsync();
        DropTheSumsCatalog();
        var start = _today.AddDays(-6).AddHours(12);
        var stamp = _today.AddDays(-2).AddHours(1);
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenReads: () =>
        {
            if (fired++ == 0)
            {
                using (_store!.QueryStoreRuns.Enter(ServerId, stamp))
                {
                    LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
                }
            }

            return Task.CompletedTask;
        });

        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.Executions, after.Executions);
        Assert.NotEqual(before.References, after.References);
        var asBefore = Canon(executions) == before.Executions && Canon(references) == before.References;
        var asAfter = Canon(executions) == after.Executions && Canon(references) == after.References;
        Assert.True(asBefore || asAfter);
    }

    /// <summary>
    /// A run stamped above the newest stamp that enters and lands its first batch between the bound's two reads is not in the reply: the
    /// entering run moves the write count, the read runs again, and the second bound sits below the run's stamp (#12715).
    /// </summary>
    [Fact]
    public async Task ARunEnteringAndLandingABatchBetweenTheBoundReads_OfAReadWithNoSums_LeavesTheBatchOutOfTheReply()
    {
        var service = await OpenAsync();
        DropTheSumsCatalog();
        var start = _today.AddDays(-6).AddHours(12);
        var stamp = _today.AddTicks(10);
        var before = await ScannedReplyAsync(service, "Sales", start);
        var fired = 0;
        IDisposable? run = null;

        try
        {
            var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, betweenBoundReads: () =>
            {
                if (fired++ == 0)
                {
                    run = _store!.QueryStoreRuns.Enter(ServerId, stamp);
                    LandBatch(stamp, "Sales", 62, "dbo.LandedProc", "select 1 from dbo.Landed");
                }

                return Task.CompletedTask;
            });

            Assert.Equal(2, fired);
            Assert.Equal(before.Executions, Canon(executions));
            Assert.Equal(before.References, Canon(references));
            var after = await ScannedReplyAsync(service, "Sales", start);
            Assert.NotEqual(before.Executions, after.Executions);
            Assert.NotEqual(before.References, after.References);
        }
        finally
        {
            run?.Dispose();
        }
    }

    /// <summary>
    /// A writer that lands a row of a summed day after the plan leaves that day's catalog row as it was, so the write count is what runs
    /// the read again (#12496): a run that was writing before the read and ends, a backfill slice, and a rewrite of the rows.
    /// </summary>
    [Theory]
    [InlineData("run already writing")]
    [InlineData("backfill slice")]
    [InlineData("write to every server")]
    public async Task AWriterThatChangesASummedDaysRowsAfterThePlan_RunsTheReadAgain(string writer)
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var day = _today.AddDays(-3);
        var stamp = _today.AddHours(1);
        var before = await ScannedReplyAsync(service, "Sales", start);
        using var run = writer == "run already writing" ? _store!.QueryStoreRuns.Enter(ServerId, stamp) : null;
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            if (fired++ == 0)
            {
                using (writer == "backfill slice" ? _store!.QueryStoreRuns.BeginWrite(ServerId) : null)
                {
                    LandBatch(stamp, day.AddHours(3));
                }

                if (writer == "write to every server")
                {
                    _store!.QueryStoreRuns.NoteWriteToAllServers();
                }

                run?.Dispose();
            }

            return Task.CompletedTask;
        });

        Assert.Equal(2, fired);
        var after = await ScannedReplyAsync(service, "Sales", start);
        Assert.NotEqual(before.References, after.References);
        Assert.Equal(after.Executions, Canon(executions));
        Assert.Equal(after.References, Canon(references));

        void LandBatch(DateTime at, DateTime intervalStart)
        {
            using (_store!.AcquireReadLock())
            using (var c = _store.CreateConnection())
            {
                c.Open();
                Snapshot(c, at, intervalStart, "Sales", 1, 303, 400, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            }
        }
    }

    /// <summary>A run that was writing before the read and ends once the bound is read changes nothing the read took, so the read runs once (#12496).</summary>
    [Fact]
    public async Task ARunThatEndsAfterTheBound_DoesNotRunTheReadAgain()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var expected = await ScannedReplyAsync(service, "Sales", start);
        var run = _store!.QueryStoreRuns.Enter(ServerId, _today.AddHours(1));
        var plans = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(
            ServerId, "Sales", start,
            afterPlan: () =>
            {
                plans++;
                return Task.CompletedTask;
            },
            betweenReads: () =>
            {
                run.Dispose();
                return Task.CompletedTask;
            });

        Assert.Equal(1, plans);
        Assert.Equal(expected.Executions, Canon(executions));
        Assert.Equal(expected.References, Canon(references));
    }

    /// <summary>What a build's first slice does to a day: its catalog row and its sums go.</summary>
    private void ClearDay(DateTime day)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            foreach (var table in new[] { "object_usage_day_catalog", "object_usage_day_statements", "object_usage_day_modules", "object_usage_day_texts" })
            {
                Run(c, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);
            }
        }
    }

    /// <summary>
    /// A summed day is cleared after the plan and rebuilt between the two reads, with a late snapshot of one of its intervals collected after
    /// midnight. The re-plan sees the day summed again, with the same raw ranges and a new fingerprint, so only the fingerprint tells the
    /// executions read took none of its modules.
    /// </summary>
    [Fact]
    public async Task ASummedDayRebuiltBetweenTheReads_RunsTheSplitReadAgain_AndTheReplyKeepsItsExecutions()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var day = _today.AddDays(-3);
        var fired = 0;
        var rebuilt = false;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(
            ServerId, "Sales", start,
            afterPlan: () =>
            {
                if (fired++ == 0)
                {
                    using (_store!.AcquireReadLock())
                    using (var c = _store.CreateConnection())
                    {
                        c.Open();
                        Snapshot(c, _today.AddHours(1), day.AddHours(3), "Sales", 1, 303, 40, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
                    }

                    ClearDay(day);
                }

                return Task.CompletedTask;
            },
            betweenReads: async () =>
            {
                if (!rebuilt)
                {
                    rebuilt = true;
                    await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
                }
            });

        Assert.Equal(2, fired);
        var scanned = await ScannedReplyAsync(service, "Sales", start);
        Assert.Equal(scanned.Executions, Canon(executions));
        Assert.Equal(scanned.References, Canon(references));
    }

    /// <summary>
    /// A collection that lands during the read, with rows past every raw range (a day with no rows before, or a day whose newest row is the
    /// range's upper bound), is outside both reads' raw predicate, so the read does not run again and the reply is the one before it landed.
    /// Only the covered-to end and the count of days with data move, since both read every stored row from the window start. The rows sit
    /// ticks after the day's midnight, so they are never ahead of the clock at any hour.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACollectionLandingPastTheRawRangesDuringTheRead_DoesNotRunTheReadAgain(bool todayHasRows)
    {
        var service = await OpenAsync(c =>
        {
            if (todayHasRows)
            {
                Snapshot(c, _today.AddTicks(10), _today.AddTicks(10), "Sales", 61, 6100, 3, "Adhoc", "select 1 from dbo.Today", viaDimension: false);
            }
        });
        var start = _today.AddDays(-6).AddHours(12);
        var beforeExecutions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var beforeReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, beforeExecutions, null, null, ObjectUsageDayPlan.None);
        var fired = 0;

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            fired++;
            using (_store!.AcquireReadLock())
            using (var c = _store.CreateConnection())
            {
                c.Open();
                Snapshot(c, _today.AddTicks(20), _today.AddTicks(20), "Sales", 61, 6100 + fired, 4, "Adhoc", "select 1 from dbo.Today", viaDimension: false);
            }

            return Task.CompletedTask;
        });

        Assert.Equal(1, fired);
        Assert.True(executions.CoveredToUtc > beforeExecutions.CoveredToUtc, "the landed collection was not in the read's window");
        var daysWithData = beforeExecutions.DaysWithData + (todayHasRows ? 0 : 1);
        Assert.Equal(Canon(beforeExecutions with { CoveredToUtc = executions.CoveredToUtc, DaysWithData = daysWithData }), Canon(executions));
        Assert.Equal(Canon(beforeReferences with { CoveredToUtc = references.CoveredToUtc, DaysWithData = daysWithData }), Canon(references));
    }

    /// <summary>
    /// A budgeted writer queued behind another reader when the executions read starts stays queued through the first yield and takes the
    /// lock at the yield after that read, so it holds the lock before the references read opens. The writer's wake frees it only then.
    /// </summary>
    [Fact]
    public async Task AWriterQueuedDuringTheExecutionsRead_HoldsTheLockBeforeTheReferencesReadOpens()
    {
        var service = await OpenAsync();
        var store = _store!;
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        store.NotesNoMeasuredReadHoldForTests = true;
        var rig = new PollingWriterRig(store);
        /* Yields counted before the read (a parallel class's polling writer during the open's build) are not this read's. */
        var baseline = store.PollingWriterYieldCountForTests;
        store.WritePollClockForTests = new WakeOnlyPollClock(() => store.PollingWriterYieldCountForTests > baseline + 1, rig.ReleaseOtherReader, rig.Stop, rig.WriterAsked);
        var queued = false;
        var heldBeforeReferences = false;
        try
        {
            await service.ReadObjectUsageStatementsAsync(
                ServerId, "Sales", _today.AddDays(-6).AddHours(12),
                afterPlan: () =>
                {
                    if (!queued)
                    {
                        rig.StartWriterBehindAnotherReader();
                        queued = true;
                    }

                    return Task.CompletedTask;
                },
                betweenReads: () =>
                {
                    heldBeforeReferences = rig.WriterHoldsTheLock();
                    return Task.CompletedTask;
                });
        }
        finally
        {
            rig.Finish();
        }

        Assert.Null(rig.WriterFailure);
        Assert.True(heldBeforeReferences, "the writer did not hold the lock before the references read opened");
    }

    private long CatalogRowsOf(DateTime day)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            return RowCount(c, "SELECT count(*) FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE)", day);
        }
    }

    private static long RowCount(DuckDBConnection connection, string sql, DateTime day)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.Parameters.Add(new DuckDBParameter { Value = ServerId });
        command.Parameters.Add(new DuckDBParameter { Value = day });
        return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task ADayCatalogedUnusableBetweenThePlanAndTheReads_DoesNotChangeTheReply()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var scannedExecutions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var scannedReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, scannedExecutions, null, null, ObjectUsageDayPlan.None);

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start, afterPlan: () =>
        {
            /* A build that catalogs the day unusable drops its sums. */
            using (_store!.AcquireReadLock())
            using (var c = _store.CreateConnection())
            {
                c.Open();
                var day = _today.AddDays(-3);
                foreach (var table in new[] { "object_usage_day_statements", "object_usage_day_modules", "object_usage_day_texts" })
                {
                    Run(c, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);
                }

                Run(c, "UPDATE object_usage_day_catalog SET usable = false WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);
            }

            return Task.CompletedTask;
        });

        Assert.Equal(Canon(scannedExecutions), Canon(executions));
        Assert.Equal(Canon(scannedReferences), Canon(references));
    }

    [Fact]
    public async Task ADayThatLosesRowsToTheRetentionPurge_IsReadFromItsRows_AndTheReplyStaysTheScans()
    {
        await InitStoreAsync();

        /* One snapshot of day -6 goes into an archive file old enough for the retention purge. */
        var gone = _today.AddDays(-6).AddHours(10);
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, gone, gone, "Sales", 31, 631, 40, "Adhoc", "select 1 from dbo.Gone", viaDimension: false);
        }

        await ArchiveAsync(DateTime.UtcNow.AddMonths(-4), hotDataHours: 5 * 24);
        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedDays(c);
        }

        await ArchiveAsync(DateTime.UtcNow.AddDays(-4), hotDataHours: 4 * 24);
        await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        var service = new LocalDataService(_store);

        var start = _today.AddDays(-8);
        var before = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-6)), before.SummedDays);

        var deleted = await new RetentionService(_store.ArchivePath).CleanupOldArchivesAndRefreshViewsAsync(_store);
        Assert.True(deleted > 0, "the purge must remove the old archive file");

        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-6)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
        }
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(5)]
    public async Task ASnapshotWithNoStartOfASummedInterval_OnAnotherDay_KeepsThatDayOutOfTheSums_AndTheReplyStaysTheScans(int daysAfter)
    {
        /* The interval starts on day -5, which is built. Its later snapshot has no interval start and is placed by its collection time, however far from day -5. */
        var started = _today.AddDays(-5).AddHours(3);
        var service = await OpenAsync(c =>
            Snapshot(c, started.AddMinutes(10), started, "Sales", 77, 555, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false));
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            var late = _today.AddDays(-5 + daysAfter).AddHours(3).AddMinutes(50);
            Snapshot(c, late, null, "Sales", 77, 555, 9, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: started);
        }

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-7)), plan.SummedDays);
        }
    }

    [Fact]
    public async Task ASnapshotWithNoStartOfAnotherInterval_DoesNotKeepACleanDayOutOfTheSums()
    {
        /* Day -5 is whole and built. The same statement has other intervals whose snapshots have no start, on each of the five days after it. */
        var started = _today.AddDays(-5).AddHours(3);
        var service = await OpenAsync(c =>
        {
            Snapshot(c, started.AddMinutes(10), started, "Sales", 77, 555, 5, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false);
            for (var after = 1; after <= 5; after++)
            {
                var at = _today.AddDays(-5 + after).AddHours(4);
                Snapshot(c, at, null, "Sales", 77, 555 + after, 3, "Adhoc", "select 1 from dbo.Legacy", viaDimension: false, firstExecution: at);
            }
        });

        var start = _today.AddDays(-8).AddHours(12);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-5)), plan.SummedDays);
            Assert.DoesNotContain(DateOnly.FromDateTime(_today.AddDays(-4)), plan.SummedDays);
        }
    }

    [Theory]
    [InlineData("object_usage_day_catalog")]
    [InlineData("object_usage_day_statements")]
    [InlineData("object_usage_day_modules")]
    [InlineData("object_usage_day_texts")]
    [InlineData("object_usage_text_dim")]
    public async Task AStoreWithoutOneOfTheSumsTables_ReadsEveryRow_AndTheReplyIsTheScans(string missing)
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        Assert.True((await service.PlanObjectUsageDaysAsync(ServerId, start)).UsesSums);
        var scannedExecutions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);
        var scannedReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, scannedExecutions, null, null, ObjectUsageDayPlan.None);

        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Run(c, $"DROP TABLE {missing}");
        }

        var (executions, references) = await service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start);
        Assert.Equal(Canon(scannedExecutions), Canon(executions));
        Assert.Equal(Canon(scannedReferences), Canon(references));
    }

    private static long CountOf(DuckDBConnection connection, string sql, params object[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    /// <summary>A day with a statement of its own text, a statement of a text every day shares, and a module.</summary>
    private void SeedRetentionDay(DuckDBConnection c, DateTime day, string ownText)
    {
        var at = day.AddHours(3);
        Snapshot(c, at, at, "Sales", 1, 1, 5, "Adhoc", ownText, viaDimension: false);
        Snapshot(c, at, at, "Sales", 2, 2, 4, "Adhoc", "select 1 from dbo.Shared", viaDimension: false);
        Snapshot(c, at, at, "Sales", 3, 3, 6, "dbo.SomeProc", "exec dbo.SomeProc", viaDimension: false);
    }

    /// <summary>How many rows each of a day's four sums tables holds: catalog, statements, modules, texts.</summary>
    private static long[] SumsRowsOf(DuckDBConnection c, DateTime day) =>
        ObjectUsageDaySums.AllTables
            .Where(table => table != ObjectUsageDaySums.TextDimTable)
            .Select(table => CountOf(c, $"SELECT count(*) FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day))
            .ToArray();

    private static long TextRowsOf(DuckDBConnection c, string text) =>
        CountOf(c, $"SELECT count(*) FROM {ObjectUsageDaySums.TextDimTable} WHERE query_text = $1", text);

    [Fact]
    public async Task ADayThatLeavesTheArchiveRetention_LeavesTheSumsAndItsTexts_AndADayInsideItStays()
    {
        await InitStoreAsync();
        var older = _today.AddDays(-10);
        var newer = _today.AddDays(-2);
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedRetentionDay(c, older, "select 1 from dbo.OlderOnly");
            SeedRetentionDay(c, newer, "select 1 from dbo.NewerOnly");
        }

        await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);

        /* A pass whose archive cutoff falls between the two days. */
        var later = _today.AddDays(-6).AddMonths(RetentionService.ArchiveRetentionMonths).AddHours(12);
        var cutoff = RetentionService.ArchiveCutoff(later);
        Assert.True(older < cutoff && cutoff <= newer, "the later pass must put its cutoff between the two days");

        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Assert.All(SumsRowsOf(c, older), n => Assert.True(n > 0, "the older day must be built before the prune"));
            Assert.All(SumsRowsOf(c, newer), n => Assert.True(n > 0, "the newer day must be built before the prune"));
            Assert.Equal(1L, TextRowsOf(c, "select 1 from dbo.OlderOnly"));

            ObjectUsageDaySums.Prune(c, later);

            Assert.All(SumsRowsOf(c, older), n => Assert.Equal(0L, n));
            Assert.All(SumsRowsOf(c, newer), n => Assert.True(n > 0, "the day inside the retention keeps its sums"));
            Assert.Equal(0L, TextRowsOf(c, "select 1 from dbo.OlderOnly"));
            Assert.Equal(1L, TextRowsOf(c, "select 1 from dbo.NewerOnly"));
            Assert.Equal(1L, TextRowsOf(c, "select 1 from dbo.Shared"));
        }
    }

    [Fact]
    public async Task ADayOlderThanTheArchiveRetention_IsNotBuilt_AndADayInsideItIs()
    {
        await InitStoreAsync();
        var tooOld = _today.AddMonths(-RetentionService.ArchiveRetentionMonths).AddDays(-3);
        var inside = _today.AddDays(-2);
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            SeedRetentionDay(c, tooOld, "select 1 from dbo.TooOld");
            SeedRetentionDay(c, inside, "select 1 from dbo.Inside");
        }

        await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);

        using (_store.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Assert.All(SumsRowsOf(c, tooOld), n => Assert.Equal(0L, n));
            Assert.All(SumsRowsOf(c, inside), n => Assert.True(n > 0, "the day inside the retention is built"));
            Assert.Equal(0L, TextRowsOf(c, "select 1 from dbo.TooOld"));
        }
    }

    private static (DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed) PlanDay(DateTime day, bool summed) =>
        (day, day.AddHours(1), day.AddHours(2), summed);

    [Fact]
    public void AWindowWithMoreRawRangesThanTheLimit_ReadsEveryRow_AndOneAtTheLimitStillUsesSums()
    {
        var start = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
        List<(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed)> Days(int ranges)
        {
            var days = new List<(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed)>();
            for (var i = 0; i < ranges; i++)
            {
                days.Add(PlanDay(start.AddDays(i * 2), summed: true));
                days.Add(PlanDay(start.AddDays(i * 2 + 1), summed: false));
            }

            return days;
        }

        Assert.True(ObjectUsageDaySums.BuildPlan(Days(ObjectUsageDaySums.MaxRawRanges)).UsesSums);
        Assert.Same(ObjectUsageDayPlan.None, ObjectUsageDaySums.BuildPlan(Days(ObjectUsageDaySums.MaxRawRanges + 1)));
    }

    [Fact]
    public void ManyRawDaysBesideEachOther_AreOneRange_AndTheWindowUsesSums()
    {
        var start = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
        var days = Enumerable.Range(0, 61).Select(i => PlanDay(start.AddDays(i), summed: i >= 44)).ToList();

        var plan = ObjectUsageDaySums.BuildPlan(days);

        Assert.Equal(17, plan.SummedDays.Count);
        var range = Assert.Single(plan.RawRanges);
        Assert.Equal((days[0].MinCt, days[43].MaxCt), range);
    }

    [Fact]
    public async Task MoreOldRawDaysThanTheRangeLimit_BesideEachOther_LeaveTheNewerDaysOnTheSums()
    {
        var service = await OpenAsync();

        /* Twenty older days written after the build, so they have rows and no sums. */
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            for (var d = 10; d <= 29; d++)
            {
                var at = _today.AddDays(-d).AddHours(4);
                Snapshot(c, at, at, "Sales", 1, d * 100L + 4, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            }
        }

        var plan = await AssertSameReplyAsync(service, "Sales", _today.AddDays(-31).AddHours(12));

        Assert.All(Enumerable.Range(1, 9), d => Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-d)), plan.SummedDays));
    }

    /// <summary>The rows the day key (interval start, else collection time) puts on <paramref name="day"/>, and what the catalog stored for it.</summary>
    private (long Rows, long Cataloged) DayRowsAndCatalog(DateTime day)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            return (
                CountOf(c, "SELECT count(*) FROM v_query_store_stats WHERE server_id = $1 AND CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) = CAST($2 AS DATE)", ServerId, day),
                CountOf(c, "SELECT COALESCE(max(row_count), -1) FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day));
        }
    }

    [Fact]
    public async Task AnOldDayThatChangedAfterPassOne_IsRebuiltByPassTwo_AndItsCatalogRowEqualsTheNewRows()
    {
        var service = await OpenAsync();
        var oldDay = _today.AddDays(-6);
        var start = _today.AddDays(-8).AddHours(12);
        Assert.Contains(DateOnly.FromDateTime(oldDay), (await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays);

        /* A new interval of day -6, collected on day -6: the day is older than the recent days and its rows changed. */
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            var at = oldDay.AddHours(20);
            Snapshot(c, at, at, "Sales", 61, 661, 12, "Adhoc", "select 1 from dbo.Changed", viaDimension: false);
        }

        Assert.DoesNotContain(DateOnly.FromDateTime(oldDay), (await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays);

        var built = await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(1, built);
        var (rows, cataloged) = DayRowsAndCatalog(oldDay);
        Assert.Equal(rows, cataloged);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Contains(DateOnly.FromDateTime(oldDay), plan.SummedDays);
        }
    }

    [Fact]
    public async Task ALateRowOfAnOldDay_CollectedInTheRecentDays_GetsThatDayRebuiltByTheNextPass()
    {
        var service = await OpenAsync();
        var oldDay = _today.AddDays(-6);
        var start = _today.AddDays(-8).AddHours(12);
        Assert.Contains(DateOnly.FromDateTime(oldDay), (await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays);

        /* The interval starts on day -6 and the snapshot is collected on day -1, inside the recent days the builder re-fingerprints every pass. */
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Snapshot(c, _today.AddDays(-1).AddHours(4), oldDay.AddHours(20), "Sales", 62, 662, 12, "Adhoc", "select 1 from dbo.Late", viaDimension: false);
        }

        Assert.DoesNotContain(DateOnly.FromDateTime(oldDay), (await service.PlanObjectUsageDaysAsync(ServerId, start)).SummedDays);

        var built = await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(1, built);
        var (rows, cataloged) = DayRowsAndCatalog(oldDay);
        Assert.Equal(rows, cataloged);
        foreach (var database in new[] { "Sales", "Other" })
        {
            var plan = await AssertSameReplyAsync(service, database, start);
            Assert.Contains(DateOnly.FromDateTime(oldDay), plan.SummedDays);
        }
    }

    [Fact]
    public async Task AStandaloneReadWithNoPlan_ReadsTheRows_EvenWhenAnEqualFingerprintDayHoldsDifferentSums()
    {
        var service = await OpenAsync();
        var start = _today.AddDays(-6).AddHours(12);
        var scanned = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, ObjectUsageDayPlan.None);

        /* Sums that disagree with their rows under a catalog row that still matches: the read that takes the day's sums shows it. */
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Run(c, "UPDATE object_usage_day_modules SET executions = executions + 1000 WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, _today.AddDays(-3));
        }

        var plan = await service.PlanObjectUsageDaysAsync(ServerId, start);
        Assert.Contains(DateOnly.FromDateTime(_today.AddDays(-3)), plan.SummedDays);
        Assert.NotEqual(Canon(scanned), Canon(await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, plan)));

        var standaloneExecutions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start);
        Assert.Equal(Canon(scanned), Canon(standaloneExecutions));

        var scannedReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, scanned, null, null, ObjectUsageDayPlan.None);
        var standaloneReferences = await service.GetObjectReferencesAsync(ServerId, "Sales", start, scanned);
        Assert.Equal(Canon(scannedReferences), Canon(standaloneReferences));
    }

    [Fact]
    public async Task AStoreStampedV94_UpgradesToV95WithAllFiveSumsTables()
    {
        Directory.CreateDirectory(_root);
        var path = Path.Combine(_root, "v94.duckdb");
        using (var first = new DuckDbInitializer(path))
        {
            await first.InitializeAsync();
        }

        /* The shape of a v94 store: no sums tables. */
        using (var connection = new DuckDBConnection($"Data Source={path}"))
        {
            connection.Open();
            foreach (var table in ObjectUsageDaySums.AllTables)
            {
                Run(connection, $"DROP TABLE {table}");
            }

            Run(connection, "DELETE FROM schema_version");
            Run(connection, "INSERT INTO schema_version (version) VALUES (94)");
        }

        using (var upgraded = new DuckDbInitializer(path))
        {
            await upgraded.InitializeAsync();
        }

        using (var connection = new DuckDBConnection($"Data Source={path}"))
        {
            connection.Open();
            Assert.Equal((long)DuckDbInitializer.CurrentSchemaVersion, CountOf(connection, "SELECT MAX(version) FROM schema_version"));
            Assert.Equal((long)ObjectUsageDaySums.AllTables.Length, CountOf(connection, ObjectUsageDaySums.TablesPresentSql));
        }
    }

    /// <summary>#14155: a v98 store holds one row of executions per query id and day. The day an id changed its statement is archived, and the
    /// day with one text per id keeps its sums.</summary>
    [Fact]
    public async Task AV98StoresSums_KeepADayWithOneTextPerId_AndBuildADayWithTwoAgain()
    {
        var changed = _today.AddDays(-6).AddHours(8);
        await OpenAsync(c =>
        {
            Snapshot(c, changed.AddMinutes(5), changed, "Sales", 60, 7001, 30, "Adhoc", "select 1 from dbo.vBefore", viaDimension: true);
            Snapshot(c, changed.AddHours(2).AddMinutes(5), changed.AddHours(2), "Sales", 60, 7002, 5, "Adhoc", "select 1 from dbo.vAfter", viaDimension: false);
            Snapshot(c, changed.AddDays(1), changed.AddDays(1), "Sales", 60, 7003, 7, "Adhoc", "select 1 from dbo.vAfter", viaDimension: false);
        });
        _store!.Dispose();
        using (var old = new DuckDBConnection($"Data Source={StorePath}"))
        {
            old.Open();
            Run(old, @"CREATE OR REPLACE TABLE object_usage_day_statements AS
SELECT server_id, day, database_name, query_id, CAST(sum(executions) AS BIGINT) AS executions, max(last_execution_time) AS last_execution_time
FROM object_usage_day_statements
GROUP BY server_id, day, database_name, query_id");
            Run(old, "UPDATE schema_version SET version = 98");
        }

        _store = new DuckDbInitializer(StorePath);
        await _store.InitializeAsync();
        var service = new LocalDataService(_store);
        var start = _today.AddDays(-9);
        var upgraded = await AssertSameReplyAsync(service, "Sales", start);
        Assert.Equal(8, upgraded.SummedDays.Count);
        Assert.DoesNotContain(DateOnly.FromDateTime(changed), upgraded.SummedDays);
        await AssertSameReplyAsync(service, "Other", start);
        Assert.Equal(1L, OwedRewrites());

        long OwedRewrites()
        {
            using var readLock = _store.AcquireReadLock();
            using var connection = _store.CreateConnection();
            connection.Open();
            return CountOf(connection, "SELECT count(*) FROM collector_state WHERE state_key = 'rewrite_owed'");
        }

        Assert.Equal(1, await ObjectUsageDaySums.BuildAsync(
            _store, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken));
        /* The pass wrote the kept rows again, so the removed day's blocks do not count against the sums' size. */
        Assert.Equal(0L, OwedRewrites());
        var built = await AssertSameReplyAsync(service, "Sales", start);
        Assert.Equal(9, built.SummedDays.Count);
        var executions = await service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, built);
        var read = await service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, built);
        Assert.Equal([("vAfter", 12L), ("vBefore", 30L)], NamesOf(read, "vAfter", "vBefore").Select(r => (r.Name, r.Executions)));
    }

    /// <summary>A clock that moves a fixed step at every reading, so a pass spends its budget by the days it starts and never by wall time.</summary>
    internal sealed class SteppedTime(TimeSpan step) : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => _ticks += step.Ticks;
    }

    /// <summary>A clock a test moves by hand, so a seam can spend a pass's budget at a chosen step.</summary>
    private sealed class ManualTime : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _ticks);

        public void Advance(TimeSpan by) => Interlocked.Add(ref _ticks, by.Ticks);
    }

    /// <summary>Three servers with <paramref name="days"/> closed days each, one snapshot a day, none built.</summary>
    private async Task SeedServersWithClosedDaysAsync(int days)
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            foreach (var server in new[] { ServerId, ServerId + 1, ServerId + 2 })
            {
                for (var d = 2; d < 2 + days; d++)
                {
                    var at = _today.AddDays(-d).AddHours(3);
                    Snapshot(c, at, at, "Sales", 1, d * 100L, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false, serverId: server);
                }
            }
        }
    }

    /// <summary>One pass with a clock past its budget at every reading, and whether it asked to run again at once.</summary>
    private async Task<(int Built, bool MoreDue)> SlowPassAsync(int maxDays = 100, Action<string>? afterStep = null, HotStoreResetLimit? resetPoint = null, Action? moreDueAfterMeasure = null)
    {
        var moreDue = false;
        var built = await ObjectUsageDaySums.BuildAsync(
            _store!, logger: null, maxDays, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken,
            afterStep: afterStep, budget: TimeSpan.FromSeconds(20), time: new SteppedTime(TimeSpan.FromSeconds(30)), resetPoint: resetPoint,
            moreDueNow: () => moreDue = true, moreDueAfterMeasure: moreDueAfterMeasure);
        return (built, moreDue);
    }

    [Fact]
    public async Task APassTheBudgetEnded_AsksToRunAgainAtOnce_UntilNoDayIsDue()
    {
        await SeedServersWithClosedDaysAsync(days: 3);

        Assert.Equal((ObjectUsageDaySums.BudgetFloorTries, true), await SlowPassAsync());
        Assert.Equal((ObjectUsageDaySums.BudgetFloorTries, true), await SlowPassAsync());
        Assert.Equal((1, false), await SlowPassAsync());
    }

    [Fact]
    public async Task APassTheDayCountTheDayCapOrTheSizeTargetEnded_DoesNotAskToRunAgain()
    {
        await InitStoreAsync();
        void Seed(int from, int to)
        {
            using var held = _store!.AcquireReadLock();
            using var c = _store.CreateConnection();
            c.Open();
            for (var d = from; d <= to; d++)
            {
                var at = _today.AddDays(-d).AddHours(3);
                Snapshot(c, at, at, "Sales", 1, d * 100L, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            }
        }

        /* Five days with sums on disk: a measure of five usable days, so a pass tries five new days. */
        Seed(10, 14);
        await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        using (_store!.AcquireWriteLock(TimeSpan.FromSeconds(30)))
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Run(c, "CHECKPOINT");
        }

        Seed(2, 9);
        var roomy = new HotStoreResetLimit(1_000_000, "test");

        Assert.Equal((ObjectUsageDaySums.BudgetFloorTries, true), await SlowPassAsync(resetPoint: roomy));
        /* The pass that runs at once has the rest of the cap, not a cap of its own. */
        Assert.Equal((1, false), await SlowPassAsync(resetPoint: roomy));
        /* Three days are still due: the day count ends one pass, and the size target the next. */
        Assert.Equal((2, false), await SlowPassAsync(maxDays: 2));
        Assert.Equal((0, false), await SlowPassAsync(resetPoint: new HotStoreResetLimit(0.000001, "test")));
    }

    [Fact]
    public async Task APassTheBudgetEnded_AsksToRunAgain_ThoughADayOfAServerNobodyReadIsHeldBack()
    {
        await InitStoreAsync();
        void Seed(int server, int from, int to)
        {
            using var held = _store!.AcquireReadLock();
            using var c = _store.CreateConnection();
            c.Open();
            for (var d = from; d <= to; d++)
            {
                var at = _today.AddDays(-d).AddHours(3);
                Snapshot(c, at, at, "Sales", 1, d * 100L, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false, serverId: server);
            }
        }

        /* One more day beside these five passes half of the target, and the share for days no read needs has room for four more (#12496). */
        Seed(ServerId, 40, 44);
        await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        double target;
        using (_store!.AcquireWriteLock(TimeSpan.FromSeconds(30)))
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Run(c, "CHECKPOINT");
            target = 2.3 * ObjectUsageDaySums.UsedBytes(c);
        }

        /* The other server's recent day comes before the older days of the server that was read, and is held at half of the target. */
        Seed(ServerId, 45, 50);
        Seed(Busy, 3, 3);
        ObjectUsageDaySums.NoteAsked(_store, ServerId, _today.AddHours(12));

        Assert.Equal(
            (ObjectUsageDaySums.BudgetFloorTries, true),
            await SlowPassAsync(resetPoint: new HotStoreResetLimit(target / ObjectUsageDaySums.BuildTargetBytes(1.0), "test")));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task APassAWriterWaitsBehind_DoesNotAskToRunAgain(bool writerHasATimeout)
    {
        await SeedServersWithClosedDaysAsync(days: 3);
        using var release = new ManualResetEventSlim();
        using var reading = new ManualResetEventSlim();
        Thread? reader = null;
        Thread? writer = null;
        TimeSpan? writerTimeout = writerHasATimeout ? TimeSpan.FromSeconds(30) : null;

        /* After the pass's last hold, a writer waits behind another thread's read lock. */
        var result = await SlowPassAsync(afterStep: step =>
        {
            if (step != "prune")
            {
                return;
            }

            reader = new Thread(() =>
            {
                using var held = _store!.AcquireReadLock();
                reading.Set();
                release.Wait();
            });
            reader.Start();
            reading.Wait();
            writer = new Thread(() => { using var held = _store!.AcquireWriteLock(writerTimeout); });
            writer.Start();
            SpinWait.SpinUntil(() => _store!.WriterIsWaiting, TimeSpan.FromSeconds(10));
        });
        release.Set();
        reader!.Join();
        writer!.Join();

        Assert.Equal((ObjectUsageDaySums.BudgetFloorTries, false), result);
    }

    [Fact]
    public async Task APassTheBudgetEndedOnTheLastDayOfTheCap_AsksToRunAfterAMeasure()
    {
        /* Four closed days with sums on disk: a measure of four usable days, so the next pass has a cap of four, the tries its budget allows. */
        await SeedServersWithClosedDaysAsync(days: 3);
        await ObjectUsageDaySums.BuildAsync(
            _store!, logger: null, maxDays: ObjectUsageDaySums.BudgetFloorTries, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        using (_store!.AcquireWriteLock(TimeSpan.FromSeconds(30)))
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Run(c, "CHECKPOINT");
        }

        var afterMeasure = false;
        var result = await SlowPassAsync(resetPoint: new HotStoreResetLimit(1_000_000, "test"), moreDueAfterMeasure: () => afterMeasure = true);

        Assert.Equal((ObjectUsageDaySums.BudgetFloorTries, false), result);
        Assert.True(afterMeasure);
    }

    private const int Busy = ServerId + 1;

    /// <summary>Two servers with the same closed days, three recent and two older than the last 30, the second server with the more source rows.</summary>
    private async Task SeedTwoServersAsync()
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            foreach (var (server, snapshots) in new[] { (ServerId, 2), (Busy, 3) })
            {
                foreach (var d in new[] { 2, 3, 4, 40, 41 })
                {
                    var at = _today.AddDays(-d).AddHours(3);
                    for (var i = 0; i < snapshots; i++)
                    {
                        Snapshot(c, at.AddMinutes(i), at, "Sales", i, d * 100L, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false, serverId: server);
                    }
                }
            }
        }
    }

    /// <summary>One pass of at most <paramref name="maxDays"/> days, then every cataloged day.</summary>
    private async Task<List<(int Server, int DaysAgo)>> BuiltAfterAPassAsync(int maxDays)
    {
        await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken);
        using var held = _store!.AcquireReadLock();
        using var c = _store.CreateConnection();
        c.Open();
        using var command = c.CreateCommand();
        command.CommandText = "SELECT server_id, CAST(day AS TIMESTAMP) FROM object_usage_day_catalog ORDER BY server_id DESC, day DESC";
        using var reader = command.ExecuteReader();
        var days = new List<(int, int)>();
        while (reader.Read())
        {
            days.Add((reader.GetInt32(0), (_today - reader.GetDateTime(1)).Days));
        }

        return days;
    }

    [Fact]
    public async Task WithNoServerAskedAbout_TheNewestDayOfEveryServerIsBuiltBeforeAnySecondNewest()
    {
        await SeedTwoServersAsync();

        Assert.Equal(new[] { (Busy, 2), (ServerId, 2) }, await BuiltAfterAPassAsync(2));
        Assert.Equal(new[] { (Busy, 2), (Busy, 3), (ServerId, 2), (ServerId, 3) }, await BuiltAfterAPassAsync(2));
        /* The last recent day of each, then the older days, newest first across the servers. */
        Assert.Equal(
            new[] { (Busy, 2), (Busy, 3), (Busy, 4), (Busy, 40), (ServerId, 2), (ServerId, 3), (ServerId, 4), (ServerId, 40) },
            await BuiltAfterAPassAsync(4));
    }

    [Fact]
    public async Task OfTwoServersAskedAbout_TheOneAskedLastHasItsRecentDaysBuiltFirst()
    {
        await SeedTwoServersAsync();
        ObjectUsageDaySums.NoteAsked(_store!, Busy, _today.AddHours(10));
        ObjectUsageDaySums.NoteAsked(_store!, ServerId, _today.AddHours(11));

        Assert.Equal(new[] { (ServerId, 2), (ServerId, 3) }, await BuiltAfterAPassAsync(2));
        Assert.Equal(new[] { (Busy, 2), (ServerId, 2), (ServerId, 3), (ServerId, 4) }, await BuiltAfterAPassAsync(2));
    }

    [Fact]
    public async Task APassWithATimeBudget_StopsAtTheBudgetAfterItsFloorWhenEachDayIsSlow_BuildsMoreWhenEachIsQuick_AndKeepsItsCap()
    {
        await SeedServersWithClosedDaysAsync(days: 4);
        var ct = TestContext.Current.CancellationToken;
        var now = _today.AddHours(12);
        var budget = TimeSpan.FromSeconds(20);

        /* Every reading of the slow clock is past the budget: the pass builds the floor of days it always tries, and stops. */
        var slow = await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: now, cancellationToken: ct, budget: budget, time: new SteppedTime(TimeSpan.FromSeconds(30)));
        Assert.Equal(ObjectUsageDaySums.BudgetFloorTries, slow);

        /* A quick clock never reaches the budget, so the count cap is what ends the pass. */
        var capped = await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 2, nowUtc: now, cancellationToken: ct, budget: budget, time: new SteppedTime(TimeSpan.FromMilliseconds(1)));
        Assert.Equal(2, capped);

        var quick = await ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays: 100, nowUtc: now, cancellationToken: ct, budget: budget, time: new SteppedTime(TimeSpan.FromMilliseconds(1)));
        Assert.True(quick > ObjectUsageDaySums.BudgetFloorTries, $"a pass of quick days builds more than the floor, built {quick}");
        Assert.Equal(12 - slow - capped, quick);

        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Assert.Equal(12L, CountOf(c, "SELECT count(*) FROM object_usage_day_catalog WHERE usable"));
        }
    }

    [Fact]
    public async Task TheDueScansDoNotSpendTheBudget_SoAFirstPassBuildsAsManyDaysAsTheNext()
    {
        await SeedServersWithClosedDaysAsync(days: 6);
        var clock = new ManualTime();

        /* Each due scan takes longer than the whole budget, and each day takes 3 seconds of it. */
        Task<int> Pass() => ObjectUsageDaySums.BuildAsync(
            _store!, logger: null, maxDays: 100, nowUtc: _today.AddHours(12), cancellationToken: TestContext.Current.CancellationToken,
            afterStep: step =>
            {
                if (step == "due scan")
                {
                    clock.Advance(TimeSpan.FromMinutes(5));
                }
                else if (step == "day prepare")
                {
                    clock.Advance(TimeSpan.FromSeconds(3));
                }
            },
            budget: TimeSpan.FromSeconds(20), time: clock);

        Assert.Equal(7, await Pass());
        Assert.Equal(7, await Pass());
    }

    [Fact]
    public async Task APassWhoseEveryDayFails_StopsAtTheBudgetAfterItsFloorOfTries_WhileAQuickOneTriesEachDay()
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            /* Days whose rows hold no count: a day's catalog row then has a null sum, which the column refuses for the build and for the unusable mark alike. */
            for (var d = 2; d <= 7; d++)
            {
                var at = _today.AddDays(-d).AddHours(3);
                Snapshot(c, at, at, "Sales", 1, d * 100L, null, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            }

            Run(c, "ALTER TABLE object_usage_day_catalog ALTER COLUMN exec_sum SET NOT NULL");
        }

        var ct = TestContext.Current.CancellationToken;
        var now = _today.AddHours(12);
        var budget = TimeSpan.FromSeconds(20);

        /* Each try starts with its prepare slice, whether the day then builds or fails. */
        var slowTries = 0;
        var built = await ObjectUsageDaySums.BuildAsync(
            _store!, logger: null, maxDays: 100, nowUtc: now, cancellationToken: ct,
            afterStep: step => slowTries += step == "day prepare" ? 1 : 0, budget: budget, time: new SteppedTime(TimeSpan.FromSeconds(30)));
        Assert.Equal(0, built);
        Assert.Equal(ObjectUsageDaySums.BudgetFloorTries, slowTries);

        var quickTries = 0;
        await ObjectUsageDaySums.BuildAsync(
            _store!, logger: null, maxDays: 100, nowUtc: now, cancellationToken: ct,
            afterStep: step => quickTries += step == "day prepare" ? 1 : 0, budget: budget, time: new SteppedTime(TimeSpan.FromMilliseconds(1)));
        Assert.Equal(6, quickTries);
    }

    /// <summary>Seeds one snapshot a day on the closed days <paramref name="from"/> to <paramref name="to"/> back, older than the recent days every pass rescans.</summary>
    private async Task SeedOldDaysAsync(int from, int to)
    {
        await InitStoreAsync();
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            for (var d = from; d <= to; d++)
            {
                var at = _today.AddDays(-d).AddHours(3);
                Snapshot(c, at, at, "Sales", 1, d * 100L, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);
            }
        }
    }

    [Fact]
    public async Task APassStoppedByItsBudget_LeavesItsUntriedOldDays_ForTheResumedPassToBuild()
    {
        const int Oldest = 11;
        var oldDays = Oldest - ObjectUsageDaySums.RecentDays;
        await SeedOldDaysAsync(from: ObjectUsageDaySums.RecentDays + 1, to: Oldest);
        var store = _store!;
        var ct = TestContext.Current.CancellationToken;
        var now = _today.AddHours(12);

        /* Every reading of the slow clock is past the budget: the pass tries its floor of days, newest first, and stops with the older days untried. */
        var first = await ObjectUsageDaySums.BuildAsync(
            store, logger: null, maxDays: 100, nowUtc: now, cancellationToken: ct,
            budget: TimeSpan.FromSeconds(20), time: new SteppedTime(TimeSpan.FromSeconds(30)));
        Assert.Equal(ObjectUsageDaySums.BudgetFloorTries, first);

        /* The newest built day loses its catalog row. A pass that rescans from the floor finds it due again, and the resumed pass reads only the days the first one left. */
        var newest = _today.AddDays(-(ObjectUsageDaySums.RecentDays + 1));
        using (store.AcquireReadLock())
        using (var c = store.CreateConnection())
        {
            c.Open();
            Run(c, "DELETE FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, newest);
        }

        var second = await ObjectUsageDaySums.BuildAsync(store, logger: null, maxDays: 100, nowUtc: now, cancellationToken: ct);
        Assert.Equal(oldDays - ObjectUsageDaySums.BudgetFloorTries, second);
        Assert.Equal(0L, CatalogRowsOf(newest));
        for (var d = ObjectUsageDaySums.RecentDays + 2; d <= Oldest; d++)
        {
            Assert.Equal(1L, CatalogRowsOf(_today.AddDays(-d)));
        }
    }

    [Fact]
    public async Task AnOldDayLeftUncatalogedByAMovedArchiveViewGeneration_IsBuiltByTheNextPass_BesideTheDaysTheCapLeft()
    {
        const int Oldest = 8;
        await SeedOldDaysAsync(from: ObjectUsageDaySums.RecentDays + 1, to: Oldest);
        var store = _store!;
        var ct = TestContext.Current.CancellationToken;
        var now = _today.AddHours(12);
        var bumped = false;

        /* The generation moves after the newest old day's statements slice, so its catalog slice writes no row, and the cap ends the pass after two tries. */
        var first = await ObjectUsageDaySums.BuildAsync(
            store, logger: null, maxDays: 2, nowUtc: now, cancellationToken: ct,
            afterStep: step =>
            {
                if (step == "day statements" && !bumped)
                {
                    store.BumpArchiveViewGeneration();
                    bumped = true;
                }
            });
        Assert.True(bumped, "the generation never moved, so the pass proves nothing");
        Assert.Equal(1, first);

        var uncataloged = _today.AddDays(-(ObjectUsageDaySums.RecentDays + 1));
        Assert.Equal(0L, CatalogRowsOf(uncataloged));

        var second = await ObjectUsageDaySums.BuildAsync(store, logger: null, maxDays: 100, nowUtc: now, cancellationToken: ct);
        Assert.Equal(Oldest - ObjectUsageDaySums.RecentDays - first, second);
        for (var d = ObjectUsageDaySums.RecentDays + 1; d <= Oldest; d++)
        {
            Assert.Equal(1L, CatalogRowsOf(_today.AddDays(-d)));
        }
    }
}
