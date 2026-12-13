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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #1119: the Report Failure alert's read on a migrated store. It takes one server's executions that did not succeed and were stored after
/// each catalog's mark (the seed for a catalog with none) and up to the pass's clock, oldest collection first, never older than a day before
/// the clock, and every column it reads comes back as stored.
/// </summary>
[Collection("live-postgres")]
public sealed class ReportFailureReadLiveTests
{
    private const int ServerId = 51119;

    private const string Catalog = "ReportServer";
    private const string SecondCatalog = "ReportServer$Second";

    private static readonly IReadOnlyDictionary<string, DateTime> NoMarks = new Dictionary<string, DateTime>();

    private const string Insert = @"
INSERT INTO collect.ssrs_execution_log
    (collection_id, collection_time, server_id, server_name, database_name, instance_name, item_path, user_name, execution_id, request_type,
     format, item_action, time_start, time_end, utc_offset_minutes, time_data_retrieval_ms, time_processing_ms, time_rendering_ms, source,
     status, byte_count, row_count, parameters, additional_info)
VALUES ($1, $2, $3, 'example', $11, 'RS-NODE-1', $4, 'EXAMPLE\svc-reports', $5, 'Interactive', 'RPL', 'Render',
        $6, $7, 60, 3000, 800, 200, 'Live', $8, 2048, 17, $9, $10)";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, DateTime collected, string path, string status,
        string? parameters = null, string database = Catalog) =>
        DarlingMcpTestData.ExecAsync(connection, ct, Insert,
            CollectionIdGenerator.Next(), collected, serverId, path, Guid.NewGuid().ToString("N"),
            collected.AddMinutes(55), collected.AddMinutes(59), status, (object?)parameters ?? DBNull.Value,
            status == SsrsExecutionLogCollector.SuccessStatus ? DBNull.Value : "<AdditionalInfo/>", database);

    /// <summary>
    /// The two reads that run every pass have an index each on a migrated store (#1119): the alert's read goes through a partial index of the
    /// failed rows (a server whose executions nearly all succeed does not read every row of its lookback), and the collector's per-catalog
    /// watermark read goes through an index that leads with the server and the catalog and ends in the watermark column. Read from the catalog
    /// (key columns, partial or not, valid), not from the migration's text.
    /// </summary>
    [Fact]
    public async Task TheMigratedStore_HasAPartialIndexOfTheFailedRows_AndAPerCatalogIndexOnTheWatermarkColumn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the live Report Failure read test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        const string Sql = @"
SELECT i.relname, ix.indpred IS NOT NULL AS is_partial, ix.indisvalid,
       (SELECT string_agg(a.attname, ',' ORDER BY k.ord)
        FROM unnest(ix.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)
        JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
        WHERE k.ord <= ix.indnkeyatts) AS key_columns
FROM pg_index AS ix
JOIN pg_class AS i ON i.oid = ix.indexrelid
JOIN pg_class AS t ON t.oid = ix.indrelid
JOIN pg_namespace AS n ON n.oid = t.relnamespace
WHERE n.nspname = 'collect'
AND   t.relname = 'ssrs_execution_log'";

        var indexes = new List<(string Name, bool Partial, bool Valid, string Keys)>();
        await using (var command = new NpgsqlCommand(Sql, connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                indexes.Add((reader.GetString(0), reader.GetBoolean(1), reader.GetBoolean(2), reader.GetString(3)));
            }
        }

        Assert.Contains(indexes, i => i.Name == SsrsExecutionLogTable.FailedIndexName && i.Partial && i.Valid && i.Keys == "server_id,collection_time");
        Assert.Contains(indexes, i => i.Name == SsrsExecutionLogTable.CatalogEndIndexName && !i.Partial && i.Valid && i.Keys == "server_id,database_name,time_end");
    }

    [Fact]
    public async Task TheRead_TakesTheServersFailuresStoredAfterTheMarkAndUpToTheClock_OldestFirst()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the live Report Failure read test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var mark = DarlingMcpTestData.Naive(new DateTime(2026, 7, 1, 12, 0, 0));
        var end = mark.AddHours(1);

        await SeedAsync(connection, ct, ServerId, mark, "/AtTheMark", "rsProcessingAborted");
        await SeedAsync(connection, ct, ServerId, mark.AddMinutes(30), "/Later", "rrRenderingError");
        await SeedAsync(connection, ct, ServerId, mark.AddMinutes(10), "/Sooner", "rsProcessingAborted", "Region=North");
        await SeedAsync(connection, ct, ServerId, mark.AddMinutes(20), "/Fine", SsrsExecutionLogCollector.SuccessStatus);
        await SeedAsync(connection, ct, ServerId, end, "/AtTheClock", "rsProcessingAborted");
        await SeedAsync(connection, ct, ServerId, end.AddSeconds(1), "/AfterTheClock", "rsProcessingAborted");
        await SeedAsync(connection, ct, ServerId + 1, mark.AddMinutes(15), "/OtherServer", "rsProcessingAborted");

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingSelfAlertEvaluator.ReadReportFailuresAsync(dataSource, ServerId, mark, NoMarks, end, ct);

        Assert.Equal(new[] { "/Sooner", "/Later", "/AtTheClock" }, rows.Select(r => r.ItemPath).ToArray());

        var sooner = rows[0];
        Assert.Equal(DateTimeKind.Utc, sooner.CollectedAtUtc.Kind);
        Assert.Equal(mark.AddMinutes(10), DateTime.SpecifyKind(sooner.CollectedAtUtc, DateTimeKind.Unspecified));
        Assert.Equal(Catalog, sooner.DatabaseName);
        Assert.Equal("rsProcessingAborted", sooner.Status);
        Assert.Equal("Region=North", sooner.Parameters);
        Assert.Equal("<AdditionalInfo/>", sooner.AdditionalInfo);
        Assert.Equal(60, sooner.UtcOffsetMinutes);
        Assert.Equal(17L, sooner.RowCount);
        Assert.Equal(3000, sooner.TimeDataRetrievalMs);
        Assert.Equal(mark.AddMinutes(69), sooner.TimeEnd);
        Assert.Equal(mark.AddMinutes(9), sooner.EndUtc);
    }

    /// <summary>
    /// The collector writes each catalog's batch of one collection separately, under the same collection time. A catalog whose mark is at
    /// that collection time has had its batch judged; another catalog's batch at the same collection time is still returned. A server whose
    /// seed is days old reads back one day only.
    /// </summary>
    [Fact]
    public async Task ACatalogsMark_SkipsItsJudgedRows_WhileAnotherCatalogsRowsAtTheSameCollectionTimeAreReturned_AndTheReadGoesBackOneDayAtMost()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the live Report Failure read test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var until = DarlingMcpTestData.Naive(new DateTime(2026, 7, 2, 12, 0, 0));
        var collected = until.AddMinutes(-30);

        await SeedAsync(connection, ct, ServerId, collected, "/First/Judged", "rsProcessingAborted");
        await SeedAsync(connection, ct, ServerId, collected, "/Second/SameCollection", "rsProcessingAborted", database: SecondCatalog);
        await SeedAsync(connection, ct, ServerId, collected.AddMinutes(10), "/First/Later", "rsProcessingAborted");
        await SeedAsync(connection, ct, ServerId, until.AddHours(-23), "/First/YesterdayInsideADay", "rsProcessingAborted");
        await SeedAsync(connection, ct, ServerId, until.AddHours(-30), "/First/OlderThanADay", "rsProcessingAborted");

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* The first catalog's batch at that collection time was judged; the second's was not. */
        var marks = new Dictionary<string, DateTime> { [Catalog] = collected };
        var rows = await DarlingSelfAlertEvaluator.ReadReportFailuresAsync(dataSource, ServerId, until.AddMinutes(-60), marks, until, ct);
        Assert.Equal(new[] { "/Second/SameCollection", "/First/Later" }, rows.Select(r => r.ItemPath).ToArray());
        Assert.Equal(SecondCatalog, rows[0].DatabaseName);

        /* A seed three days old: the read starts a day before the clock. The two rows of one collection time and end tie in the order. */
        var old = await DarlingSelfAlertEvaluator.ReadReportFailuresAsync(dataSource, ServerId, until.AddDays(-3), NoMarks, until, ct);
        Assert.Equal(
            new[] { "/First/Judged", "/First/Later", "/First/YesterdayInsideADay", "/Second/SameCollection" },
            old.Select(r => r.ItemPath).Order(StringComparer.Ordinal).ToArray());
        Assert.Equal("/First/YesterdayInsideADay", old[0].ItemPath);
        Assert.Equal("/First/Later", old[^1].ItemPath);
    }

    /// <summary>
    /// A catalog's mark applies to the catalog name exactly as stored, compared ordinal on both sides, so a name with letters that .NET and the
    /// store's locale fold differently still meets its mark, and a catalog whose name differs only in case keeps the seed.
    /// </summary>
    [Fact]
    public async Task ACatalogWithNonAsciiLettersInItsName_MeetsItsMark_AndOneThatDiffersOnlyInCaseDoesNot()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the live Report Failure read test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* Cyrillic letters and a Turkish dotted capital I, in mixed case. */
        const string Accented = "Отчётыİtems";
        var otherCase = Accented.ToUpperInvariant();
        var until = DarlingMcpTestData.Naive(new DateTime(2026, 7, 2, 12, 0, 0));
        var collected = until.AddMinutes(-30);

        await SeedAsync(connection, ct, ServerId, collected.AddMinutes(-5), "/Accented/BeforeTheMark", "rsProcessingAborted", database: Accented);
        await SeedAsync(connection, ct, ServerId, collected, "/Accented/AtTheMark", "rsProcessingAborted", database: Accented);
        await SeedAsync(connection, ct, ServerId, collected.AddMinutes(5), "/Accented/AfterTheMark", "rsProcessingAborted", database: Accented);
        await SeedAsync(connection, ct, ServerId, collected, "/OtherCase/NoMarkOfItsOwn", "rsProcessingAborted", database: otherCase);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var marks = new Dictionary<string, DateTime> { [Accented] = collected };
        var rows = await DarlingSelfAlertEvaluator.ReadReportFailuresAsync(dataSource, ServerId, until.AddMinutes(-60), marks, until, ct);

        Assert.Equal(new[] { "/OtherCase/NoMarkOfItsOwn", "/Accented/AfterTheMark" }, rows.Select(r => r.ItemPath).ToArray());
        Assert.Equal(new[] { otherCase, Accented }, rows.Select(r => r.DatabaseName).ToArray());
    }
}
