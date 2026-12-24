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
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4247: every remaining <c>CREATE INDEX</c> in <see cref="PgTableTuning.Statements"/> is paired with a named,
/// real reader constant that actually references the index's LEADING key column — so an index added here
/// without a reader that could use it fails the build, the same discipline the #4247 measurement pass applied
/// retroactively to the five that got dropped for having none. This checks the access PATH (a real reader
/// touches the column that makes the index selective), not the full column set — a covering index's INCLUDE
/// list is pinned against its own read elsewhere (e.g. <see cref="ForcePlanFailuresAccessPathTests"/>).
/// </summary>
public sealed class TuningIndexReaderPairingTests
{
    /// <summary>index name -> (leading key column, the real reader SQL constant that must reference it).
    /// <see cref="DarlingStoreMetricsReader.StoreMetricsLatestSql"/> is a skip-scan (no bound value for
    /// object_kind — it walks every distinct one via a recursive CTE), so the check below is column
    /// PRESENCE, not an equality predicate; the other three bind the column with a plain <c>= $n</c>.</summary>
    private static readonly IReadOnlyDictionary<string, (string LeadingColumn, string ReaderSql)> ReaderByIndex =
        new Dictionary<string, (string, string)>
        {
            ["idx_query_stats_server_hash_time"] = ("server_id", DarlingStoredPlanReader.QueryStatsPlanXmlByHashSql),
            ["idx_query_store_stats_server_db_query_plan_time"] = ("server_id", DarlingStoredPlanReader.QueryStorePlanCandidatesSql),
            ["idx_query_store_stats_server_time_forcing"] = ("server_id", DarlingAlertReadAdapter.ForcePlanFailuresSql),
            [PgTableTuning.LegacyRowIndexName] = ("server_id", QueryStoreIntervalWide.HasLegacyRowSql),
            [PgTableTuning.QueryStatsServerRestartRowIndexName] = ("server_id", DailySummarySql.RangeSqlPlainStore),
            [PgTableTuning.ProcedureStatsServerRestartRowIndexName] = ("server_id", ViewerDataService.BuildRankedWinnersSql("collect.procedure_stats_io_hourly")),
            [ProcedureStatsNameIndex.IndexName] = ("server_id", DarlingTrendReader.ProcedureDurationTrendOneProcedureByNameSql),
            ["idx_store_metrics_kind_name_time"] = ("object_kind", DarlingStoreMetricsReader.StoreMetricsLatestSql),
            [PgTableTuning.StoreMetricsNotEstimatedIndexName] = ("object_kind", DarlingStoreMetricsReader.StoreMetricsDailyForKindByDaySql),
            [PgTableTuning.WaitStatsDailyCoverIndexName] = ("server_id", DailySummarySql.RangeSql),
            [PgTableTuning.DatabaseStatesNameCoverIndexName] = ("server_id", QueryStoreBackfillState.LastSeenPerDatabaseSql),
            [PgTableTuning.CpuWindowCoverIndexName] = ("collection_time", DarlingFinOpsInventoryReader.ServerMetricsSql),
            [PgTableTuning.QueryStoreServerHashIndexName] = ("server_id", DarlingMcpQueryFleetSummaryTools.BuildQueryStoreSql(useRollup: true, byServerIndex: true)),
            [PgTableTuning.CollectionLogHourlyCoverIndexName] = ("server_id", DailySummarySql.RangeSql),
            [PgTableTuning.QueryStoreTopDailyServerDayIndexName] = ("server_id", DarlingDataReader.WithDayArms(DarlingDataReader.QueryStoreTopDailyTableSql, 3)),
            [PgTableTuning.QueryStoreTextLookupIndexName] = ("server_id", DarlingDataReader.QueryStoreTopSql),
            [PgTableTuning.QueryStoreFailingRowIndexName] = ("server_id", DarlingQueryStoreAbortsReader.RawSql),
            [PgTableTuning.WaitStatsQdsIndexName] = ("server_id", DarlingQueryStoreClutterReader.QdsWaitsSql),
        };

    /// <summary>Every <c>CREATE INDEX IF NOT EXISTS &lt;name&gt; ON ... (&lt;leading&gt;, ...)</c> statement
    /// still in the list, with its name and leading (first key) column extracted from the statement itself —
    /// so a future addition is picked up automatically rather than needing a second hand-maintained list.</summary>
    private static IEnumerable<(string IndexName, string LeadingColumn)> CreatedIndexes()
    {
        var pattern = new Regex(
            @"CREATE INDEX IF NOT EXISTS (?<name>\w+) ON collect\.\w+ \((?<leading>\w+)",
            RegexOptions.Compiled);

        foreach (var statement in PgTableTuning.Statements)
        {
            var match = pattern.Match(statement);
            if (match.Success)
            {
                yield return (match.Groups["name"].Value, match.Groups["leading"].Value);
            }
        }
    }

    /// <summary>The index is partial, so the read must carry the same predicate or the planner cannot use it.</summary>
    [Fact]
    public void TheLegacyRowRead_CarriesThePartialIndexPredicate_BesideItsServerAndTimeBounds()
    {
        var sql = QueryStoreIntervalWide.HasLegacyRowSql;
        Assert.Contains("interval_start_time_utc IS NULL", sql, StringComparison.Ordinal);
        Assert.Contains("server_id = $1", sql, StringComparison.Ordinal);
        Assert.Contains("collection_time >= $2", sql, StringComparison.Ordinal);
        Assert.Contains("collection_time <= $3", sql, StringComparison.Ordinal);
    }

    /// <summary>Both restart-row indexes are partial, so each reader must carry the predicate and the half-open time bounds.</summary>
    [Fact]
    public void TheRestartRowReads_CarryThePartialIndexPredicate_BesideTheirTimeBounds()
    {
        foreach (var sql in new[] { IntervalRollupRestartRows.QueryStatsRestartRowsSql, IntervalRollupRestartRows.ProcedureStatsRestartRowsSql })
        {
            Assert.Contains("sample_interval_seconds = 0", sql, StringComparison.Ordinal);
            Assert.Contains("collection_time >= $1", sql, StringComparison.Ordinal);
            Assert.Contains("collection_time < $2", sql, StringComparison.Ordinal);
        }

        Assert.Contains("FROM collect.query_stats", IntervalRollupRestartRows.QueryStatsRestartRowsSql, StringComparison.Ordinal);
        Assert.Contains("FROM collect.procedure_stats", IntervalRollupRestartRows.ProcedureStatsRestartRowsSql, StringComparison.Ordinal);
    }

    [Fact]
    public void EveryCreatedIndex_HasANamedReader_ThatReferencesItsLeadingColumn()
    {
        var created = CreatedIndexes().ToList();

        /* Derived from the start list, never pinned to a total (#10197): the list must yield something, no index
           is created twice, and every pairing names an index the list still creates. */
        Assert.NotEmpty(created);

        /* CreatedIndexes() skips what its regex cannot read, so a UNIQUE index, another schema or odd spacing would
           escape the pairing rule with no failure (#10197). Count the create statements loosely and compare. */
        var loosePattern = new Regex(@"\bCREATE\s+(UNIQUE\s+)?INDEX\b", RegexOptions.IgnoreCase | RegexOptions.Compiled);
        var looseCreates = PgTableTuning.Statements.Where(s => loosePattern.IsMatch(s)).ToList();
        var unread = looseCreates
            .Where(s => !created.Any(c => s.Contains(" " + c.IndexName + " ", StringComparison.Ordinal)))
            .Select(s => s.Length <= 120 ? s : s.Substring(0, 120))
            .ToList();
        Assert.True(looseCreates.Count == created.Count,
            $"{looseCreates.Count} start-list statements create an index but CreatedIndexes() read {created.Count}. Not read: {string.Join(" | ", unread)}. Widen CreatedIndexes() or pair the index.");

        var duplicates = created.GroupBy(c => c.IndexName).Where(g => g.Count() > 1).Select(g => g.Key).ToList();
        Assert.True(duplicates.Count == 0, $"the start list creates {string.Join(", ", duplicates)} more than once.");

        var createdNames = created.Select(c => c.IndexName).ToHashSet();
        foreach (var pairedName in ReaderByIndex.Keys)
        {
            Assert.True(createdNames.Contains(pairedName),
                $"{pairedName} is paired in {nameof(ReaderByIndex)} but the start list no longer creates it. Remove the stale pairing.");
        }

        foreach (var (indexName, leadingColumn) in created)
        {
            Assert.True(ReaderByIndex.TryGetValue(indexName, out var reader),
                $"{indexName} has no paired reader in {nameof(ReaderByIndex)} — an index with no reader must fail this test (#4247).");

            Assert.Equal(leadingColumn, reader.LeadingColumn);

            var referencesColumn = new Regex($@"\b{Regex.Escape(leadingColumn)}\b", RegexOptions.IgnoreCase);
            Assert.True(referencesColumn.IsMatch(reader.ReaderSql),
                $"{indexName}'s paired reader never references its leading column '{leadingColumn}':\n{reader.ReaderSql}");
        }
    }
}
