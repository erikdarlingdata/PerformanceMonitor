/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #11583 live pins on the procedure name catalog and its per-server coverage row, driven through the product's write path
/// (<c>WriteBatchAsync</c>, which reaches <c>CopyBatchOnceAsync</c>): a batch leaves one catalog row per (server, database, schema, name),
/// last_seen moves only when it advances by more than an hour, the first batch starts the server's coverage, rows an older build wrote
/// between two batches move covered_from to the next batch, and a batch holding a NULL database_name starts coverage past itself.
/// </summary>
public sealed class ProcedureNameCatalogLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to run the procedure name catalog's live pins (each mints its own scratch database).";

    private const int ServerA = -945411;
    private const int ServerB = -945412;
    private const string NameA = "ProcCatalogA";
    private const string NameB = "ProcCatalogB";

    private static readonly DateTime T0 = new(2026, 3, 2, 10, 0, 0, DateTimeKind.Unspecified);

    private static ProcedureStatsCollector.Row Row(string? database, string? schema, string name) => new(
        database!, schema!, name, "P ", T0, T0, 1, 100, 100, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0, 0, 0,
        "0x" + database + schema + name, "0xP" + database + schema + name, null, null)
    {
        Precomputed = new ProcedureStatsCollector.ReadTimeDeltas(1, 100, 100, 1, 1, 1, 0, 60),
    };

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    /// <summary>The catalog rows of a server as "database|schema|name|first_seen|last_seen", ordered.</summary>
    /* Ordered by the three names in byte order (#11651): the Windows store sorted '|' ahead of letters and the Linux store sorted it after, so ORDER BY on the joined text disagreed between them. */
    private static async Task<List<string>> CatalogAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(
            "SELECT database_name || '|' || schema_name || '|' || object_name || '|' || to_char(first_seen, 'YYYY-MM-DD HH24:MI:SS.US') || '|' || to_char(last_seen, 'YYYY-MM-DD HH24:MI:SS.US') " +
            "FROM collect.procedure_name_catalog WHERE server_id = " + serverId.ToString(CultureInfo.InvariantCulture) + " ORDER BY database_name COLLATE \"C\", schema_name COLLATE \"C\", object_name COLLATE \"C\"", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    /// <summary>The coverage row of a server as "covered_from|covered_through", or null when it has none.</summary>
    private static async Task<string?> CoverageAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT to_char(covered_from, 'YYYY-MM-DD HH24:MI:SS.US') || '|' || to_char(covered_through, 'YYYY-MM-DD HH24:MI:SS.US') " +
            "FROM collect.procedure_name_catalog_coverage WHERE server_id = " + serverId.ToString(CultureInfo.InvariantCulture), connection);
        return (string?)await command.ExecuteScalarAsync(ct);
    }

    /// <summary>A procedure row an older build wrote: straight into raw, with no catalog or coverage write.</summary>
    private static async Task OlderBuildWritesAsync(NpgsqlConnection connection, int serverId, DateTime at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, execution_count, delta_execution_count, sample_interval_seconds) " +
            "VALUES (" + (-serverId).ToString(CultureInfo.InvariantCulture) + "::bigint * 1000000 + extract(epoch from '" + Ts(at) + "'::timestamp)::bigint % 1000000, '" + Ts(at) + "', " +
            serverId.ToString(CultureInfo.InvariantCulture) + ", 'older', 'AppDb', 'dbo', 'OlderBuildProc', 'P', 1, 1, 60)", connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The physical identity of each catalog row of a server as "name|ctid|xmin|xmax": a row version a batch wrote moves ctid and xmin, and a row it only locked sets xmax.</summary>
    private static async Task<List<string>> RowVersionsAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(
            "SELECT object_name || '|' || ctid::text || '|' || xmin::text || '|' || xmax::text FROM collect.procedure_name_catalog WHERE server_id = "
            + serverId.ToString(CultureInfo.InvariantCulture) + " ORDER BY object_name", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    [Fact]
    public async Task ABatchLeavesOneCatalogRowPerServerDatabaseSchemaAndName()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ProcedureStatsHourLedgerLiveTests.Rig.OpenAsync(ct, timescale: false);
        var a = ProcedureStatsHourLedgerLiveTests.Rig.Server(ServerA, NameA);
        var b = ProcedureStatsHourLedgerLiveTests.Rig.Server(ServerB, NameB);

        /* The same name in two databases and two schemas, and a NULL schema, which the catalog keys as the empty string. */
        await rig.WriteAsync(a, T0, new List<ProcedureStatsCollector.Row>
        {
            Row("Db1", "dbo", "Orders"), Row("Db1", "sales", "Orders"), Row("Db2", "dbo", "Orders"), Row("Db1", null, "Billing"),
        }, ct);
        await rig.WriteAsync(b, T0, new List<ProcedureStatsCollector.Row> { Row("Db1", "dbo", "Orders") }, ct);

        var t = Ts(T0);
        Assert.Equal(
            new[] { "Db1||Billing|" + t + "|" + t, "Db1|dbo|Orders|" + t + "|" + t, "Db1|sales|Orders|" + t + "|" + t, "Db2|dbo|Orders|" + t + "|" + t },
            await CatalogAsync(rig.Connection, ServerA, ct));
        Assert.Equal(new[] { "Db1|dbo|Orders|" + t + "|" + t }, await CatalogAsync(rig.Connection, ServerB, ct));
    }

    [Fact]
    public async Task LastSeenMovesOnlyWhenItAdvancesByMoreThanAnHour()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ProcedureStatsHourLedgerLiveTests.Rig.OpenAsync(ct, timescale: false);
        var a = ProcedureStatsHourLedgerLiveTests.Rig.Server(ServerA, NameA);
        var rows = new List<ProcedureStatsCollector.Row> { Row("Db1", "dbo", "Orders") };

        await rig.WriteAsync(a, T0, rows, ct);
        await rig.WriteAsync(a, T0.AddMinutes(59), rows, ct);
        Assert.Equal(new[] { "Db1|dbo|Orders|" + Ts(T0) + "|" + Ts(T0) }, await CatalogAsync(rig.Connection, ServerA, ct));

        await rig.WriteAsync(a, T0.AddMinutes(61), rows, ct);
        Assert.Equal(new[] { "Db1|dbo|Orders|" + Ts(T0) + "|" + Ts(T0.AddMinutes(61)) }, await CatalogAsync(rig.Connection, ServerA, ct));
    }

    [Fact]
    public async Task TheFirstBatchStartsCoverage_AndRowsAnOlderBuildWroteMoveCoveredFromToTheNextBatch()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ProcedureStatsHourLedgerLiveTests.Rig.OpenAsync(ct, timescale: false);
        var a = ProcedureStatsHourLedgerLiveTests.Rig.Server(ServerA, NameA);
        var rows = new List<ProcedureStatsCollector.Row> { Row("Db1", "dbo", "Orders") };

        Assert.Null(await CoverageAsync(rig.Connection, ServerA, ct));
        await rig.WriteAsync(a, T0, rows, ct);
        Assert.Equal(Ts(T0) + "|" + Ts(T0), await CoverageAsync(rig.Connection, ServerA, ct));

        /* No older-build rows between batches: covered_from stays and covered_through follows the batch. */
        await rig.WriteAsync(a, T0.AddMinutes(1), rows, ct);
        Assert.Equal(Ts(T0) + "|" + Ts(T0.AddMinutes(1)), await CoverageAsync(rig.Connection, ServerA, ct));

        /* A row an older build wrote between the old covered_through and the next batch: covered_from moves to that batch. */
        await OlderBuildWritesAsync(rig.Connection, ServerA, T0.AddMinutes(2), ct);
        await rig.WriteAsync(a, T0.AddMinutes(3), rows, ct);
        Assert.Equal(Ts(T0.AddMinutes(3)) + "|" + Ts(T0.AddMinutes(3)), await CoverageAsync(rig.Connection, ServerA, ct));

        /* Another server's older-build rows do not move this server's coverage. */
        await OlderBuildWritesAsync(rig.Connection, ServerB, T0.AddMinutes(4), ct);
        await rig.WriteAsync(a, T0.AddMinutes(5), rows, ct);
        Assert.Equal(Ts(T0.AddMinutes(3)) + "|" + Ts(T0.AddMinutes(5)), await CoverageAsync(rig.Connection, ServerA, ct));
    }

    [Fact]
    public async Task ABatchHoldingANullDatabaseNameMovesCoveredFromPastTheBatch()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ProcedureStatsHourLedgerLiveTests.Rig.OpenAsync(ct, timescale: false);
        var a = ProcedureStatsHourLedgerLiveTests.Rig.Server(ServerA, NameA);
        var good = new List<ProcedureStatsCollector.Row> { Row("Db1", "dbo", "Orders") };

        await rig.WriteAsync(a, T0, good, ct);
        await rig.WriteAsync(a, T0.AddMinutes(1), new List<ProcedureStatsCollector.Row> { Row("Db1", "dbo", "Orders"), Row(null, "dbo", "NoDatabase") }, ct);

        /* Coverage starts one microsecond after the batch that holds the NULL row, so a window holding that batch is not covered. */
        Assert.Equal(Ts(T0.AddMinutes(1).AddTicks(10)) + "|" + Ts(T0.AddMinutes(1)), await CoverageAsync(rig.Connection, ServerA, ct));

        /* The NULL-database row has no catalog row, and the keyable row of its batch has one. */
        Assert.Equal(new[] { "Db1|dbo|Orders|" + Ts(T0) + "|" + Ts(T0) }, await CatalogAsync(rig.Connection, ServerA, ct));

        /* The next clean batch keeps the moved covered_from. */
        await rig.WriteAsync(a, T0.AddMinutes(2), good, ct);
        Assert.Equal(Ts(T0.AddMinutes(1).AddTicks(10)) + "|" + Ts(T0.AddMinutes(2)), await CoverageAsync(rig.Connection, ServerA, ct));

        /* A first batch of a server that holds a NULL row starts an empty range. */
        var b = ProcedureStatsHourLedgerLiveTests.Rig.Server(ServerB, NameB);
        await rig.WriteAsync(b, T0, new List<ProcedureStatsCollector.Row> { Row(null, "dbo", "NoDatabase") }, ct);
        Assert.Equal(Ts(T0.AddTicks(10)) + "|" + Ts(T0), await CoverageAsync(rig.Connection, ServerB, ct));
    }

    [Fact]
    public async Task ABatchThatChangesNothing_WritesNoRowVersionAndLocksNoRow_AndABatchThatNeedsAnUpdateStillUpdates()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ProcedureStatsHourLedgerLiveTests.Rig.OpenAsync(ct, timescale: false);
        var a = ProcedureStatsHourLedgerLiveTests.Rig.Server(ServerA, NameA);
        var rows = new List<ProcedureStatsCollector.Row> { Row("Db1", "dbo", "Orders"), Row("Db1", "dbo", "Billing") };

        await rig.WriteAsync(a, T0, rows, ct);
        var afterFirst = await RowVersionsAsync(rig.Connection, ServerA, ct);

        /* A second batch inside the hour of the same names: the DO UPDATE's WHERE is false, and PostgreSQL still locks a conflicting row (xmax
           set) unless the row is filtered out before the insert reaches it. Neither a new version nor a lock may be written. */
        await rig.WriteAsync(a, T0.AddMinutes(1), rows, ct);
        Assert.Equal(afterFirst, await RowVersionsAsync(rig.Connection, ServerA, ct));
        Assert.Equal(new[] { "Db1|dbo|Billing|" + Ts(T0) + "|" + Ts(T0), "Db1|dbo|Orders|" + Ts(T0) + "|" + Ts(T0) }, await CatalogAsync(rig.Connection, ServerA, ct));

        /* A batch that moves last_seen by more than the hour updates only the names it holds, and a new name is inserted. */
        await rig.WriteAsync(a, T0.AddMinutes(61), new List<ProcedureStatsCollector.Row> { Row("Db1", "dbo", "Orders"), Row("Db1", "dbo", "Brand") }, ct);
        Assert.Equal(
            new[]
            {
                "Db1|dbo|Billing|" + Ts(T0) + "|" + Ts(T0),
                "Db1|dbo|Brand|" + Ts(T0.AddMinutes(61)) + "|" + Ts(T0.AddMinutes(61)),
                "Db1|dbo|Orders|" + Ts(T0) + "|" + Ts(T0.AddMinutes(61)),
            },
            await CatalogAsync(rig.Connection, ServerA, ct));
        var afterThird = await RowVersionsAsync(rig.Connection, ServerA, ct);
        Assert.Equal(afterFirst[0], afterThird[0]);
        Assert.NotEqual(afterFirst[1], afterThird[2]);

        /* An earlier time moves first_seen back, and that is an update too. */
        await rig.WriteAsync(a, T0.AddMinutes(-5), new List<ProcedureStatsCollector.Row> { Row("Db1", "dbo", "Billing") }, ct);
        Assert.Equal("Db1|dbo|Billing|" + Ts(T0.AddMinutes(-5)) + "|" + Ts(T0), (await CatalogAsync(rig.Connection, ServerA, ct))[0]);
    }
}
