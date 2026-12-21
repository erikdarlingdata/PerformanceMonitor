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
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12411: <c>get_pg_database_stats</c> carries a <c>checksum_finding</c> for each row: a distinct reason for each cause of a null counter (a cause
/// for the whole server is the top-level <c>checksum_server_finding</c> instead, #12433), an all-clear for a collected zero, and the count and
/// database for a nonzero count.
/// </summary>
public sealed class DarlingMcpPgChecksumFindingTests
{
    private const string Db = "db1";

    private static DarlingPgDatabaseReader.PgDatabaseRow Database(string? name) => new(
        DatabaseName: name, XactCommit: 100, XactRollback: 1, BlksRead: 10, BlksHit: 990,
        TempFiles: 0, TempBytes: 0, Deadlocks: 0, StatsResetCount: 0, CounterRewindCount: 0,
        StatsReset: null, SampleCount: 2, FirstSampleAt: null, LastSampleAt: null, PeakNumbackends: null);

    private static DarlingPgDatabaseReader.PgDatabasePage Page(params string?[] names) =>
        new([.. names.Select(Database)], WindowDatabaseCount: names.Length, WindowTotalTempFiles: 0, WindowTotalTempBytes: 0,
            WindowTotalDeadlocks: 0, WindowTotalBlksHit: 990, WindowTotalBlksRead: 10, WindowResetCount: 0);

    private static DarlingPgDatabaseReader.PgDatabaseCounterRow Counters(
        string? name, long? checksumFailures, long? tupReturned = 5, bool newestChecksumIsNull = true, int checksumSamples = 0) =>
        new(name, null, checksumFailures, tupReturned, null, null, null, null, null, null, null, null, null, null, null,
            NewestChecksumIsNull: newestChecksumIsNull, ChecksumSamples: checksumSamples);

    private static JsonElement Root(DarlingPgDatabaseReader.PgDatabasePage page, DarlingPgDatabaseReader.PgDatabaseCounterRow[]? counters, int? major, string? kind) =>
        JsonDocument.Parse(DarlingMcpPgDatabaseTools.BuildDatabaseStatsJson(
            "srv", 24, page, limit: 5, counters: counters, postgresMajor: major, engineKind: kind))
            .RootElement.Clone();

    private static JsonElement Rows(DarlingPgDatabaseReader.PgDatabasePage page, DarlingPgDatabaseReader.PgDatabaseCounterRow[]? counters, int? major, string? kind) =>
        Root(page, counters, major, kind).GetProperty("databases");

    private static JsonElement Row(DarlingPgDatabaseReader.PgDatabaseCounterRow? counter, int? major, string? kind) =>
        Rows(Page(Db), counter is null ? null : new[] { counter }, major, kind)[0];

    private static string? Finding(JsonElement row) => row.GetProperty("checksum_finding").GetString();

    /// <summary>The reason a payload names once for the whole server (#12433), or null when it names none.</summary>
    private static string? ServerFinding(JsonElement root) =>
        root.TryGetProperty("checksum_server_finding", out var finding) && finding.ValueKind == JsonValueKind.String ? finding.GetString() : null;

    /// <summary>The reason for a row whose counter is null, wherever the payload puts it: the counter stays null and the reason is present.</summary>
    private static string NullReason(DarlingPgDatabaseReader.PgDatabaseCounterRow? counter, int? major, string? kind)
    {
        var root = Root(Page(Db), counter is null ? null : new[] { counter }, major, kind);
        var row = root.GetProperty("databases")[0];
        Assert.Equal(JsonValueKind.Null, row.GetProperty("checksum_failures").ValueKind);
        var finding = Finding(row) ?? ServerFinding(root);
        Assert.False(string.IsNullOrWhiteSpace(finding));
        return finding!;
    }

    [Fact]
    public void ANullCounterOnAurora_StaysNull_AndTheReasonIsAtTheTopLevel()
    {
        var root = Root(Page(Db, null), [Counters(Db, null), Counters(null, null)], 16, MonitoredEngineKind.AuroraPostgres);

        foreach (var row in root.GetProperty("databases").EnumerateArray())
        {
            Assert.Equal(JsonValueKind.Null, row.GetProperty("checksum_failures").ValueKind);
            Assert.Equal(JsonValueKind.Null, row.GetProperty("checksum_finding").ValueKind);
        }

        Assert.False(string.IsNullOrWhiteSpace(ServerFinding(root)));
    }

    /// <summary>
    /// #12433: a cause that holds for the whole server is written once at the top level, a different one for each kind of server, while a row that
    /// carries a count keeps its count's finding. A known stock server, and a page on which every row carries a count, name no server-wide cause.
    /// </summary>
    [Fact]
    public void AServerWideCause_IsWrittenOnceAtTheTopLevel_AndACountedRowKeepsItsOwnFinding()
    {
        (int? Major, string? Kind)[] servers = [(16, MonitoredEngineKind.AuroraPostgres), (11, MonitoredEngineKind.Postgres), (null, null)];
        var reasons = new List<string>();

        foreach (var (major, kind) in servers)
        {
            var root = Root(Page(Db, "db2", "db3"), [Counters(Db, null), Counters("db2", 7), Counters("db3", null, tupReturned: null)], major, kind);
            var reason = ServerFinding(root);
            Assert.False(string.IsNullOrWhiteSpace(reason));
            reasons.Add(reason!);

            var rows = root.GetProperty("databases");
            Assert.Equal(JsonValueKind.Null, rows[0].GetProperty("checksum_finding").ValueKind);
            Assert.Equal(JsonValueKind.Null, rows[2].GetProperty("checksum_finding").ValueKind);
            Assert.Equal(7, rows[1].GetProperty("checksum_failures").GetInt64());
            Assert.False(string.IsNullOrWhiteSpace(Finding(rows[1])));
        }

        Assert.Equal(servers.Length, reasons.Distinct(StringComparer.Ordinal).Count());

        var stock = Root(Page(Db, "db2"), [Counters(Db, null), Counters("db2", null, tupReturned: null)], 16, MonitoredEngineKind.Postgres);
        Assert.Null(ServerFinding(stock));
        Assert.All(stock.GetProperty("databases").EnumerateArray(), row => Assert.False(string.IsNullOrWhiteSpace(Finding(row))));

        var counted = Root(Page(Db, "db2"), [Counters(Db, 0), Counters("db2", 3)], null, null);
        Assert.Null(ServerFinding(counted));
    }

    [Fact]
    public void ANullCounterOnStockPostgres_WithFilledSamples_SaysChecksumsAreOff()
    {
        var off = NullReason(Counters(Db, null, tupReturned: 5), 16, MonitoredEngineKind.Postgres);
        var thin = NullReason(Counters(Db, null, tupReturned: null), 16, MonitoredEngineKind.Postgres);

        Assert.Contains("data_checksums", off, StringComparison.Ordinal);
        Assert.NotEqual(off, thin);
    }

    /// <summary>
    /// #12433: a newest sample that carries a count, with no difference to take, is a mixed window and never checksums off. It names whether fewer than two
    /// samples carried the counter or two or more did without being consecutive.
    /// </summary>
    [Fact]
    public void AMixedWindow_IsNotChecksumsOff_AndSaysWhetherTheCountedSamplesWereTooFewOrNotConsecutive()
    {
        var off = NullReason(Counters(Db, null), 16, MonitoredEngineKind.Postgres);
        var tooFew = NullReason(Counters(Db, null, newestChecksumIsNull: false, checksumSamples: 1), 16, MonitoredEngineKind.Postgres);
        var notConsecutive = NullReason(Counters(Db, null, newestChecksumIsNull: false, checksumSamples: 2), 16, MonitoredEngineKind.Postgres);

        Assert.Equal(3, new[] { off, tooFew, notConsecutive }.Distinct(StringComparer.Ordinal).Count());
        Assert.Equal(notConsecutive, NullReason(Counters(Db, null, newestChecksumIsNull: false, checksumSamples: 5), 16, MonitoredEngineKind.Postgres));
    }

    [Fact]
    public void ANullCounterOnStockPostgres_WithoutFilledSamples_IsAThinWindow_WithOrWithoutACounterRow()
    {
        var off = NullReason(Counters(Db, null, tupReturned: 5), 16, MonitoredEngineKind.Postgres);
        var noFilledSample = NullReason(Counters(Db, null, tupReturned: null), 16, MonitoredEngineKind.Postgres);
        var noCounterRow = NullReason(null, 16, MonitoredEngineKind.Postgres);

        Assert.Equal(noFilledSample, noCounterRow);
        Assert.NotEqual(off, noCounterRow);
    }

    [Fact]
    public void ANullCounterOnAnUnknownEngine_MakesNoEngineClaim()
    {
        var filled = Counters(Db, null, tupReturned: 5);
        var unknown = NullReason(filled, null, null);
        var unknownNoRow = NullReason(null, null, null);

        Assert.Equal(unknown, NullReason(filled, 16, null));
        Assert.Equal(unknown, NullReason(filled, null, MonitoredEngineKind.Postgres));
        Assert.Equal(unknown, unknownNoRow);
        Assert.NotEqual(unknown, NullReason(filled, 16, MonitoredEngineKind.Postgres));
        Assert.NotEqual(unknown, NullReason(filled, 16, MonitoredEngineKind.AuroraPostgres));
    }

    [Fact]
    public void EveryCause_GetsItsOwnText()
    {
        var filled = Counters(Db, null, tupReturned: 5);
        var texts = new[]
        {
            NullReason(filled, 16, MonitoredEngineKind.AuroraPostgres),
            NullReason(filled, 11, MonitoredEngineKind.Postgres),
            NullReason(filled, null, null),
            NullReason(filled, 16, MonitoredEngineKind.Postgres),
            NullReason(Counters(Db, null, tupReturned: null), 16, MonitoredEngineKind.Postgres),
            Finding(Row(Counters(Db, 0), 16, MonitoredEngineKind.Postgres))!,
            Finding(Row(Counters(Db, 7), 16, MonitoredEngineKind.Postgres))!,
        };

        Assert.All(texts, text => Assert.False(string.IsNullOrWhiteSpace(text)));
        Assert.Equal(texts.Length, texts.Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public void ACollectedZero_IsAFindingNotNull_AndTheCounterReadsZero()
    {
        foreach (var kind in new[] { MonitoredEngineKind.AuroraPostgres, MonitoredEngineKind.Postgres, null })
        {
            var row = Row(Counters(Db, 0), 16, kind);

            Assert.Equal(0, row.GetProperty("checksum_failures").GetInt64());
            Assert.False(string.IsNullOrWhiteSpace(Finding(row)));
        }
    }

    [Fact]
    public void ANonzeroCount_NamesTheCountAndTheDatabase()
    {
        const long count = 4217;
        var rows = Rows(Page(Db, null), [Counters(Db, count), Counters(null, count + 1)], 16, MonitoredEngineKind.Postgres);

        var named = rows[0];
        Assert.Equal(count, named.GetProperty("checksum_failures").GetInt64());
        Assert.Contains(count.ToString(CultureInfo.InvariantCulture), Finding(named)!, StringComparison.Ordinal);
        Assert.Contains(Db, Finding(named)!, StringComparison.Ordinal);

        var shared = rows[1];
        Assert.Equal(count + 1, shared.GetProperty("checksum_failures").GetInt64());
        Assert.Contains((count + 1).ToString(CultureInfo.InvariantCulture), Finding(shared)!, StringComparison.Ordinal);
        Assert.Contains(DarlingPgDatabaseReader.SharedRelationsLabel, Finding(shared)!, StringComparison.Ordinal);
    }
}
