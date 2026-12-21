/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12411: <c>get_pg_database_stats</c> says why <c>checksum_failures</c> is null, and leaves a collected value alone.
/// </summary>
public sealed class DarlingMcpPgChecksumFindingTests
{
    private static DarlingPgDatabaseReader.PgDatabaseRow Database(string? name) => new(
        DatabaseName: name, XactCommit: 100, XactRollback: 1, BlksRead: 10, BlksHit: 990,
        TempFiles: 0, TempBytes: 0, Deadlocks: 0, StatsResetCount: 0, CounterRewindCount: 0,
        StatsReset: null, SampleCount: 2, FirstSampleAt: null, LastSampleAt: null, PeakNumbackends: null);

    private static DarlingPgDatabaseReader.PgDatabasePage Page(params string?[] names) =>
        new([.. names.Select(Database)], WindowDatabaseCount: names.Length, WindowTotalTempFiles: 0, WindowTotalTempBytes: 0,
            WindowTotalDeadlocks: 0, WindowTotalBlksHit: 990, WindowTotalBlksRead: 10, WindowResetCount: 0);

    private static DarlingPgDatabaseReader.PgDatabaseCounterRow Counters(string? name, long? checksumFailures) =>
        new(name, null, checksumFailures, 5, null, null, null, null, null, null, null, null, null, null, null);

    private static JsonElement Row(string json, int index) => JsonDocument.Parse(json).RootElement.GetProperty("databases")[index].Clone();

    [Fact]
    public void ANullCounterOnAurora_CarriesAReason_AndStaysNull()
    {
        var json = DarlingMcpPgDatabaseTools.BuildDatabaseStatsJson("srv", 24, Page("Sales", null), limit: 5,
            counters: [Counters("Sales", null), Counters(null, null)],
            postgresMajor: 16, engineKind: MonitoredEngineKind.AuroraPostgres);

        foreach (var index in new[] { 0, 1 })
        {
            var row = Row(json, index);
            Assert.Equal(JsonValueKind.Null, row.GetProperty("checksum_failures").ValueKind);
            Assert.Equal(JsonValueKind.String, row.GetProperty("checksum_finding").ValueKind);
            Assert.False(string.IsNullOrWhiteSpace(row.GetProperty("checksum_finding").GetString()));
        }
    }

    [Fact]
    public void ANullCounterWithNoCounterRowAtAll_StillCarriesAReason()
    {
        var json = DarlingMcpPgDatabaseTools.BuildDatabaseStatsJson("srv", 24, Page("Sales"), limit: 5,
            postgresMajor: 16, engineKind: MonitoredEngineKind.AuroraPostgres);

        var row = Row(json, 0);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("checksum_failures").ValueKind);
        Assert.False(string.IsNullOrWhiteSpace(row.GetProperty("checksum_finding").GetString()));
    }

    [Fact]
    public void ANullCounterOnStockPostgres_NamesTheSetting_AndDiffersFromAuroraAndFromAnOldServer()
    {
        string Finding(int? major, string? kind) => Row(
            DarlingMcpPgDatabaseTools.BuildDatabaseStatsJson("srv", 24, Page("Sales"), limit: 5,
                counters: [Counters("Sales", null)], postgresMajor: major, engineKind: kind), 0)
            .GetProperty("checksum_finding").GetString()!;

        var stock = Finding(16, MonitoredEngineKind.Postgres);
        var aurora = Finding(16, MonitoredEngineKind.AuroraPostgres);
        var old = Finding(11, MonitoredEngineKind.Postgres);

        Assert.Contains("data_checksums", stock, StringComparison.Ordinal);
        Assert.NotEqual(stock, aurora);
        Assert.NotEqual(stock, old);
        Assert.NotEqual(aurora, old);
        Assert.False(string.IsNullOrWhiteSpace(old));
    }

    [Fact]
    public void ACollectedCounter_IsUnchanged_OnEveryEngine()
    {
        foreach (var kind in new[] { MonitoredEngineKind.AuroraPostgres, MonitoredEngineKind.Postgres, null })
        {
            var json = DarlingMcpPgDatabaseTools.BuildDatabaseStatsJson("srv", 24, Page("Sales", "Inventory"), limit: 5,
                counters: [Counters("Sales", 0), Counters("Inventory", 3)], postgresMajor: 16, engineKind: kind);

            var clean = Row(json, 0);
            Assert.Equal(0, clean.GetProperty("checksum_failures").GetInt64());
            Assert.Equal(JsonValueKind.Null, clean.GetProperty("checksum_finding").ValueKind);

            var failing = Row(json, 1);
            Assert.Equal(3, failing.GetProperty("checksum_failures").GetInt64());
            Assert.StartsWith("CHECKSUM FAILURES", failing.GetProperty("checksum_finding").GetString(), StringComparison.Ordinal);
        }
    }
}
