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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10413: an unchanged recommendation set is stored as one heartbeat row per database, and every Lite reader that shows or acts on
/// recommendations must answer the same as if every run had shipped in full. Each test seeds the same story twice: (a) a full ship
/// at T, T+5, T+10 and T+15 minutes, and (b) a full ship at T plus heartbeats at T+5, T+10 and T+15 that carry T. The readers are
/// run on both and must agree, for a window inside the heartbeats only, a window spanning T, the newest capture, the force-plan
/// target state, and the archive edge (T in Parquet, the heartbeats hot).
/// </summary>
/* The archive-edge test runs the real reset, which takes CollectionResetGate and ArchiveService's process-wide lock. */
[Collection("CollectionResetGate")]
public sealed class PlanCorrectionHeartbeatEquivalenceTests : IDisposable
{
    private const int ServerId = 10413;
    private const string DbA = "Orders";
    private const string DbB = "Billing";

    private readonly List<DuckDbInitializer> _initializers = [];
    private readonly string _tempDir;
    private long _nextId = 1;

    public PlanCorrectionHeartbeatEquivalenceTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_pcheartbeat_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        foreach (var initializer in _initializers)
        {
            initializer.Dispose();
        }

        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    /// <summary>A fresh store: its own file and archive folder, so two stories never share rows.</summary>
    private async Task<Store> NewStoreAsync(string name)
    {
        /* The views read the archive folder beside the database file, so the folder is named by that convention. */
        var storeDir = Path.Combine(_tempDir, name);
        var dbPath = Path.Combine(storeDir, "test.duckdb");
        var archiveDir = Path.Combine(storeDir, "archive");
        Directory.CreateDirectory(archiveDir);
        var initializer = new DuckDbInitializer(dbPath);
        _initializers.Add(initializer);
        await initializer.InitializeFromTemplateAsync();
        return new Store(initializer, dbPath, archiveDir, new LocalDataService(initializer));
    }

    private sealed record Store(DuckDbInitializer DuckDb, string DbPath, string ArchiveDir, LocalDataService Data);

    private async Task ExecAsync(Store store, string sql, params object?[] args)
    {
        using var readLock = store.DuckDb.AcquireReadLock();
        using var connection = store.DuckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var arg in args)
            cmd.Parameters.Add(new DuckDBParameter { Value = arg ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>One stored row. <paramref name="recommendation"/> null is an enablement-only row.</summary>
    private Task InsertAsync(Store store, DateTime at, string database, string actualState, string? recommendation, long? queryId,
        int? score, DateTime? carriedFrom) =>
        ExecAsync(store, @"
INSERT INTO plan_correction
    (collection_id, collection_time, server_id, server_name, database_name,
     force_last_good_plan_desired_state, force_last_good_plan_actual_state, force_last_good_plan_reason,
     create_index_actual_state, drop_index_actual_state,
     recommendation_name, recommendation_state, recommendation_state_reason, recommendation_reason, score, query_id, query_text,
     regressed_plan_id, last_good_plan_id, last_good_plan_forcing_type, last_good_plan_is_forced, estimated_gain_seconds,
     execute_action_initiated_by, implementation_script, carried_from)
VALUES ($1, $2, $3, 'Srv', $4, 'ON', $5, $6, 'ON', 'OFF',
        $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)",
            _nextId++, Naive(at), ServerId, database, actualState, actualState == "ON" ? null : "AUTO_CONFIGURED",
            recommendation,
            recommendation is null ? null : "Active",
            recommendation is null ? null : "Regression",
            recommendation is null ? null : "CPU regressed " + recommendation,
            score, queryId,
            recommendation is null ? null : "SELECT " + queryId,
            recommendation is null ? null : 7L,
            recommendation is null ? null : 90L + queryId % 10,
            recommendation is null ? null : "AUTO",
            recommendation is null ? null : true,
            recommendation is null ? null : (double?)score / 2,
            recommendation is null ? null : "System",
            recommendation is null ? null : "EXEC sp_query_store_force_plan " + queryId,
            carriedFrom is null ? null : Naive(carriedFrom.Value));

    /// <summary>A full ship: one row per recommendation, each carrying the run's enablement columns.</summary>
    private async Task FullShipAsync(Store store, DateTime at, string database, string actualState)
    {
        await InsertAsync(store, at, database, actualState, "PlanRegression_1", 1000, 50, null);
        await InsertAsync(store, at, database, actualState, "PlanRegression_2", 2000, 80, null);
    }

    /// <summary>A heartbeat: one enablement-only row that continues the full ship stored at <paramref name="carriedFrom"/>.</summary>
    private Task HeartbeatAsync(Store store, DateTime at, string database, string actualState, DateTime carriedFrom) =>
        InsertAsync(store, at, database, actualState, null, null, null, carriedFrom);

    /// <summary>An empty set: one enablement-only row, not carried from anything.</summary>
    private Task EmptySetAsync(Store store, DateTime at, string database, string actualState) =>
        InsertAsync(store, at, database, actualState, null, null, null, null);

    /// <summary>
    /// The story, in both storages. The enablement state moves from ON to OFF at T+10, so a heartbeat that kept the full ship's
    /// state would differ. A second database ships an empty set every run, so a heartbeat that matched another database's full
    /// ship, or an empty-set row that was dropped, would differ too.
    /// </summary>
    private async Task SeedStoryAsync(Store store, DateTime t, bool heartbeats)
    {
        string StateAt(int minute) => minute >= 10 ? "OFF" : "ON";
        await FullShipAsync(store, t, DbA, StateAt(0));
        await EmptySetAsync(store, t, DbB, "ON");
        foreach (var minute in new[] { 5, 10, 15 })
        {
            var at = t.AddMinutes(minute);
            if (heartbeats)
                await HeartbeatAsync(store, at, DbA, StateAt(minute), t);
            else
                await FullShipAsync(store, at, DbA, StateAt(minute));
            await EmptySetAsync(store, at, DbB, "ON");
        }
    }

    /// <summary>The expansion over the archive union view, every column but the two that name the stored row, as text.</summary>
    private async Task<List<string>> ExpandedAsync(Store store, DateTime afterUtc, DateTime throughUtc)
    {
        using var readLock = store.DuckDb.AcquireReadLock();
        using var connection = store.DuckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "WITH " + PlanCorrectionExpansion.Cte("pc_expanded", "v_plan_correction", "$1", "$2", "$3") + @"
SELECT * EXCLUDE (collection_id, carried_from)
FROM pc_expanded
ORDER BY collection_time, database_name, recommendation_name NULLS FIRST";
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = Naive(afterUtc) });
        cmd.Parameters.Add(new DuckDBParameter { Value = Naive(throughUtc) });
        var rows = new List<string>();
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount)
                .Select(i => reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        }

        return rows;
    }

    private static readonly DateTime T = new(2026, 10, 1, 9, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task Expansion_EqualsTheEveryRunFullShip_RowForRow_ForAWindowInsideTheHeartbeatsAndOneSpanningT()
    {
        var full = await NewStoreAsync("a-full");
        var carried = await NewStoreAsync("b-carried");
        await SeedStoryAsync(full, T, heartbeats: false);
        await SeedStoryAsync(carried, T, heartbeats: true);

        /* Inside the heartbeats only: T is stored before the window, and the expansion still finds it. */
        var insideFull = await ExpandedAsync(full, T.AddMinutes(2), T.AddMinutes(20));
        var insideCarried = await ExpandedAsync(carried, T.AddMinutes(2), T.AddMinutes(20));
        Assert.Equal(3 * (2 + 1), insideFull.Count);
        Assert.Equal(insideFull, insideCarried);

        /* Spanning T. */
        var spanFull = await ExpandedAsync(full, T.AddMinutes(-1), T.AddMinutes(20));
        var spanCarried = await ExpandedAsync(carried, T.AddMinutes(-1), T.AddMinutes(20));
        Assert.Equal(4 * (2 + 1), spanFull.Count);
        Assert.Equal(spanFull, spanCarried);

        /* The state at T+10 is the run's own, not the full ship's. */
        Assert.Contains(insideCarried, r => r.Contains("|ON|OFF|AUTO_CONFIGURED|", StringComparison.Ordinal) && r.Contains("PlanRegression_2", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Expansion_ReturnsAHeartbeatWhoseFullShipIsGone_AsItself_AndAnEmptySetAsStored()
    {
        var store = await NewStoreAsync("gone");
        /* The heartbeat carries a full ship that was never stored here (purged), and one database ships an empty set. */
        await HeartbeatAsync(store, T.AddMinutes(5), DbA, "OFF", T);
        await EmptySetAsync(store, T.AddMinutes(5), DbB, "ON");

        var rows = await ExpandedAsync(store, T, T.AddMinutes(10));

        Assert.Equal(2, rows.Count);
        Assert.All(rows, r => Assert.Contains("<null>", r, StringComparison.Ordinal));
        Assert.Single(rows, r => r.Contains(DbA, StringComparison.Ordinal) && r.Contains("|ON|OFF|AUTO_CONFIGURED|", StringComparison.Ordinal));
        Assert.Single(rows, r => r.Contains(DbB, StringComparison.Ordinal) && r.Contains("|ON|ON|<null>|", StringComparison.Ordinal));

        /* The grid lists recommendations only, so neither enablement-only row is a grid row. */
        Assert.Empty(await store.Data.GetPlanCorrectionsAsync(ServerId, fromDate: Naive(T), toDate: Naive(T.AddMinutes(10))));
        /* The newest capture still answers from the enablement row. */
        var tuning = await store.Data.GetLatestAutomaticTuningAsync(ServerId, asOfUtc: Naive(T.AddMinutes(10)));
        Assert.Equal(2, tuning.Count);
    }

    [Fact]
    public async Task Grid_GivesTheSameRows_OnAHeartbeatOnlyWindow_AndOnAWindowSpanningT()
    {
        var full = await NewStoreAsync("grid-a");
        var carried = await NewStoreAsync("grid-b");
        await SeedStoryAsync(full, T, heartbeats: false);
        await SeedStoryAsync(carried, T, heartbeats: true);

        foreach (var (from, to, expectedRuns) in new[] { (T.AddMinutes(2), T.AddMinutes(20), 3), (T.AddMinutes(-1), T.AddMinutes(20), 4) })
        {
            var expected = await full.Data.GetPlanCorrectionsAsync(ServerId, fromDate: Naive(from), toDate: Naive(to));
            var actual = await carried.Data.GetPlanCorrectionsAsync(ServerId, fromDate: Naive(from), toDate: Naive(to));

            Assert.Equal(expectedRuns * 2, expected.Count);
            Assert.Equal(JsonSerializer.Serialize(expected), JsonSerializer.Serialize(actual));
            /* Newest capture first, the higher score first inside a capture. */
            Assert.Equal(T.AddMinutes(15), actual[0].CollectionTime);
            Assert.Equal("PlanRegression_2", actual[0].RecommendationReason.Replace("CPU regressed ", ""));
        }

        /* A row cap and a database filter act on the expanded rows too. */
        var capped = await carried.Data.GetPlanCorrectionsAsync(ServerId, fromDate: Naive(T.AddMinutes(2)), toDate: Naive(T.AddMinutes(20)), limit: 3);
        Assert.Equal(3, capped.Count);
        Assert.Empty(await carried.Data.GetPlanCorrectionsAsync(ServerId, fromDate: Naive(T.AddMinutes(2)), toDate: Naive(T.AddMinutes(20)), databaseNames: [DbB]));
    }

    [Fact]
    public async Task NewestCapture_IsTheSame_WhetherTheRunShippedInFullOrAsAHeartbeat()
    {
        var full = await NewStoreAsync("newest-a");
        var carried = await NewStoreAsync("newest-b");
        await SeedStoryAsync(full, T, heartbeats: false);
        await SeedStoryAsync(carried, T, heartbeats: true);

        var expected = await full.Data.GetLatestAutomaticTuningAsync(ServerId, asOfUtc: Naive(T.AddMinutes(20)));
        var actual = await carried.Data.GetLatestAutomaticTuningAsync(ServerId, asOfUtc: Naive(T.AddMinutes(20)));

        Assert.Equal(2, expected.Count);
        Assert.Equal(JsonSerializer.Serialize(expected), JsonSerializer.Serialize(actual));
        Assert.Equal("OFF", actual.Single(r => r.DatabaseName == DbA).ActualState);
        Assert.Equal(T.AddMinutes(15), actual[0].CollectionTime);
    }

    private static async Task<IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>> TargetStatesAsync(Store store)
    {
        var targets = new List<ForcePlanTarget> { new(DbA, 1000, 7), new(DbA, 2000, 7), new(DbA, 3000, 7) };
        var finding = new AnalysisFinding { Remediation = new RemediationAction("PLAN_REGRESSION", "force", targets) };
        var (states, reason) = await new PerformanceMonitorLite.Analysis.AnalysisService(store.DuckDb).TryGetForcePlanTargetStatesAsync(ServerId, [finding]);
        Assert.Null(reason);
        return states!;
    }

    private static void AssertStatesAgree(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState> expected, IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState> actual)
    {
        Assert.Equal(3, expected.Count);
        Assert.Equal(expected.Count, actual.Count);
        foreach (var (key, state) in expected)
        {
            /* Property by property, so a difference names the field. */
            foreach (var property in typeof(ForcePlanTargetState).GetProperties())
                Assert.True(
                    Equals(property.GetValue(state), property.GetValue(actual[key])),
                    $"{key} {property.Name}: full ships {property.GetValue(state) ?? "<null>"}, heartbeats {property.GetValue(actual[key]) ?? "<null>"}");
        }

        /* The recommendation is seen, not gone: the two real recommendations carry their state, and a target with none carries none. */
        var seen = actual[new ForcePlanTargetKey(DbA, 1000, 7)];
        Assert.Equal("Active", seen.ApcState);
        Assert.Equal("OFF", seen.ForceLastGoodPlanActualState);
        Assert.Null(actual[new ForcePlanTargetKey(DbA, 3000, 7)].ApcState);
    }

    [Fact]
    public async Task ForcePlanTargetState_SeesTheRecommendation_WhenTheNewestRunsAreHeartbeats()
    {
        /* The story ends a few minutes ago, so every run is inside the 24 hour lookback. */
        var t = DateTime.UtcNow.AddMinutes(-40);
        var full = await NewStoreAsync("target-a");
        var carried = await NewStoreAsync("target-b");
        await SeedStoryAsync(full, t, heartbeats: false);
        await SeedStoryAsync(carried, t, heartbeats: true);

        AssertStatesAgree(await TargetStatesAsync(full), await TargetStatesAsync(carried));
    }

    [Fact]
    public async Task ForcePlanTargetState_FindsAnArchivedFullShip_ForAHotHeartbeat()
    {
        /* The full ship sits 20 minutes before the lookback starts, so it is archived past it, and the heartbeats sit inside the lookback
           and are hot. A read that plans the archive over the lookback alone sees an archive with nothing in it, reads the hot table,
           and loses the full ship, so the recommendation would look gone. The plan widens the table's window by the carry reach instead. */
        var t = DateTime.UtcNow.AddHours(-24).AddMinutes(-20);
        var full = await NewStoreAsync("edge-a");
        await FullShipAsync(full, t, DbA, "ON");
        await FullShipAsync(full, t.AddMinutes(30), DbA, "OFF");
        await FullShipAsync(full, t.AddMinutes(35), DbA, "OFF");

        var carried = await NewStoreAsync("edge-b");
        await FullShipAsync(carried, t, DbA, "ON");
        await new ArchiveService(carried.DuckDb, carried.ArchiveDir).ArchiveAllAndResetAsync();
        using (var connection = carried.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var hot = connection.CreateCommand();
            hot.CommandText = "SELECT COUNT(*) FROM plan_correction";
            Assert.Equal(0L, Convert.ToInt64(await hot.ExecuteScalarAsync(TestContext.Current.CancellationToken)));
            /* The two rows of the full ship are in the archive, read through the union view. */
            using var archived = connection.CreateCommand();
            archived.CommandText = "SELECT COUNT(*) FROM v_plan_correction";
            Assert.Equal(2L, Convert.ToInt64(await archived.ExecuteScalarAsync(TestContext.Current.CancellationToken)));
        }

        await HeartbeatAsync(carried, t.AddMinutes(30), DbA, "OFF", t);
        await HeartbeatAsync(carried, t.AddMinutes(35), DbA, "OFF", t);

        /* The union view holds the full ship in Parquet, so the expansion finds it for both heartbeats. */
        var expanded = await ExpandedAsync(carried, t.AddMinutes(20), t.AddMinutes(40));
        Assert.Equal(2 * 2, expanded.Count(r => r.Contains("PlanRegression_", StringComparison.Ordinal)));

        AssertStatesAgree(await TargetStatesAsync(full), await TargetStatesAsync(carried));
    }
}
