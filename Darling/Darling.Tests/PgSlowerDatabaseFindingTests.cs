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
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12050: <c>PG_SLOWER_DATABASE</c>, the analysis result for a database that runs one statement much slower than the fleet's other databases do.
/// The collector reads it through the reader behind <c>get_query_fleet_summary</c>, so it fires exactly where the tool's <c>slower_than_median_x</c> is set:
/// at 2 times the median mean with 50 calls on each side, and it is quiet below 2 times, under 50 calls, and for a statement that ran in one database only.
/// The card is an advisory root whose advice names the plans, the bloat and the statistics to compare.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgSlowerDatabaseFindingTests
{
    private static readonly DateTime H = new(2026, 11, 18, 3, 0, 0, DateTimeKind.Unspecified);
    private const string Shared = "SELECT a FROM t WHERE id = $1";

    private static string Sha256(string text) => Fingerprints.Uuid(text);

    private static long _collectionId;

    /// <summary>One server and database entry: the calls and total execution time the statement had there in the hour.</summary>
    private sealed record Entry(int ServerId, string Database, long Calls, long TotalMs, string Text = Shared);

    [Fact]
    public void TheCardRootsPastTheOrdinaryLine_AsAPgKeyNotASetting_AndItsAdviceNamesWhatToCompare()
    {
        var fact = new Fact
        {
            Key = PgTargetFactKeys.SlowerDatabase, Value = 3, Source = PgTargetSources.QueriesSource,
            ObjectName = "01234567-89ab-cdef-0123-456789abcdef", DatabaseName = "tenant_c",
        };
        fact.Metadata[SlowerDatabaseFinding.StatementsKey] = 1;
        fact.Metadata[SlowerDatabaseFinding.DatabasesKey] = 1;
        fact.Metadata[SlowerDatabaseFinding.MeanExecMsKey] = 30;
        fact.Metadata[SlowerDatabaseFinding.MedianMeanExecMsKey] = 10;
        fact.Metadata[SlowerDatabaseFinding.CallsKey] = 100;
        fact.Metadata[SlowerDatabaseFinding.ComparedEntriesKey] = 5;
        fact.Metadata[SlowerDatabaseFinding.MinCallsKey] = 50;
        fact.Metadata[SlowerDatabaseFinding.MinRatioKey] = 2;

        /* A measured symptom is not a settings fact: the engine reads the source, so the source decides the category, the advisory walk and the recurrence label. */
        Assert.False(FactKinds.IsSettingsSource(fact.Source));
        Assert.False(FactKinds.IsStandingStateSource(fact.Source));
        new FactScorer().ScoreAll([fact]);
        Assert.Equal(PgTargetScorer.SlowerDatabaseSeverity, fact.Severity);
        var story = Assert.Single(new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories([fact]));
        Assert.Equal(PgTargetFactKeys.SlowerDatabase, story.RootFactKey);
        Assert.Equal(PgTargetSources.QueriesSource, story.Category);
        Assert.NotEqual(PgTargetSources.ConfigSource, story.Category);
        Assert.Equal("PostgreSQL queries", FindingCategoryNames.DisplayName(story.Category));

        Assert.Equal(PgTargetScorer.SlowerDatabaseSeverity, PgTargetScorer.ScoreBase(fact));
        Assert.True(PgTargetScorer.SlowerDatabaseSeverity > 0.5);
        Assert.False(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.SlowerDatabase));
        Assert.False(PgTargetFactKeys.SlowerDatabase.StartsWith(PgTargetFactKeys.ConfigPrefix, StringComparison.Ordinal));

        var block = PgTargetAdvice.Compose(PgTargetFactKeys.SlowerDatabase, new Dictionary<string, Fact> { [fact.Key] = fact });
        Assert.NotNull(block);
        Assert.Equal("tenant_c runs one statement 3 times slower than the median database", block!.Headline);
        Assert.Contains("fingerprint 01234567-89ab-cdef-0123-456789abcdef averaged 30 ms a call over 100 calls in tenant_c", block.Investigation);
        Assert.Contains("a median of 10 ms across 5 server and database entries", block.Investigation);
        Assert.Contains("`get_pg_plans`", block.Remediation);
        Assert.Contains("`get_pg_table_bloat`", block.Remediation);
        Assert.Contains("`get_pg_autovacuum_health`", block.Remediation);
        Assert.Null(block.RemediationTsql);
    }

    [Fact]
    public async Task Collector_FiresAtTwiceTheMedianWith50Calls_AndTheToolFlagsTheSameEntry()
    {
        var (facts, json, _) = await RunAsync(
            [new(1, "tenant_a", 100, 1_000), new(1, "tenant_b", 100, 1_000), new(1, "tenant_c", 50, 1_000)], fleetTool: true);

        var fact = Assert.Single(facts[1]);
        Assert.Equal(2, fact.Value);
        Assert.Equal("tenant_c", fact.DatabaseName);
        Assert.Equal(PgTargetSources.QueriesSource, fact.Source);
        Assert.Equal(Sha256(Shared), fact.ObjectName);
        Assert.Equal(1, fact.Metadata[SlowerDatabaseFinding.StatementsKey]);
        Assert.Equal(1, fact.Metadata[SlowerDatabaseFinding.DatabasesKey]);
        Assert.Equal(20, fact.Metadata[SlowerDatabaseFinding.MeanExecMsKey]);
        Assert.Equal(10, fact.Metadata[SlowerDatabaseFinding.MedianMeanExecMsKey]);
        Assert.Empty(facts[2]);

        /* The tool and the fact are one decision: the entry the fact names is the entry the tool flags, at the same multiple. */
        var flagged = JsonDocument.Parse(json!).RootElement.GetProperty("servers").EnumerateArray()
            .Where(e => e.GetProperty("slower_than_median_x").ValueKind != JsonValueKind.Null).ToList();
        var entry = Assert.Single(flagged);
        Assert.Equal("tenant_c", entry.GetProperty("database_name").GetString());
        Assert.Equal(fact.Value, entry.GetProperty("slower_than_median_x").GetDouble());
    }

    [Fact]
    public async Task Collector_IsQuietJustBelowTwiceTheMedian()
    {
        var (facts, _, _) = await RunAsync(
            [new(1, "tenant_a", 100, 1_000), new(1, "tenant_b", 100, 1_000), new(1, "tenant_c", 100, 1_990)]);

        Assert.All(facts.Values, list => Assert.Empty(list));
    }

    [Fact]
    public async Task Collector_IsQuietWhenTheSlowDatabaseHasUnder50Calls_AndWhenTheFewCallEntriesWouldHaveSetTheMedian()
    {
        /* 49 calls at 1000 ms a call is slow, but too few calls for the slow side. */
        var (few, _, _) = await RunAsync(
            [new(1, "tenant_a", 100, 1_000), new(1, "tenant_b", 100, 1_000), new(1, "tenant_c", 49, 49_000)]);
        Assert.All(few.Values, list => Assert.Empty(list));

        /* Two entries with 49 calls (5 ms a call) do not count towards the median, so the two with enough calls (10 and 25 ms) have a median of
           17.5 and neither reaches twice it. Counted, the median would be 7.5 and the 25 ms entry would be flagged. */
        var (median, _, _) = await RunAsync(
            [new(1, "tenant_a", 100, 1_000), new(1, "tenant_b", 100, 2_500), new(1, "tenant_c", 49, 245), new(1, "tenant_d", 49, 245)]);
        Assert.All(median.Values, list => Assert.Empty(list));
    }

    [Fact]
    public async Task Collector_IsQuietForAStatementThatRanInOneDatabaseOnly_AndForTwoDatabases()
    {
        var (one, _, _) = await RunAsync([new(1, "tenant_a", 100, 900_000)]);
        Assert.All(one.Values, list => Assert.Empty(list));

        /* The median of two entries is their average, which neither reaches twice. */
        var (two, _, _) = await RunAsync([new(1, "tenant_a", 100, 1_000), new(1, "tenant_b", 100, 90_000)]);
        Assert.All(two.Values, list => Assert.Empty(list));
    }

    [Fact]
    public async Task Collector_FiresOnTheServerOfTheSlowDatabase_AgainstTheMedianOfTheWholeFleet()
    {
        /* The two fast databases are on server 1 and the slow one is on server 2: only server 2 gets the fact. */
        var (facts, _, _) = await RunAsync(
            [new(1, "tenant_a", 100, 1_000), new(1, "tenant_b", 100, 1_000), new(2, "tenant_c", 100, 3_000)]);

        Assert.Empty(facts[1]);
        var fact = Assert.Single(facts[2]);
        Assert.Equal(3, fact.Value);
        Assert.Equal("tenant_c", fact.DatabaseName);
    }

    /// <summary>
    /// #12050: transaction control and session housekeeping group across the fleet like any statement, but a server that is slower at COMMIT has slow
    /// WAL flushes and not a statistics or index problem, so none of them is a slower-database candidate. The fleet listing keeps them.
    /// </summary>
    [Theory]
    [InlineData("COMMIT", "COMMIT")]
    [InlineData("/* app='x' */ ROLLBACK  -- tag", "ROLLBACK")]
    [InlineData("SELECT $1", "SELECT $1")]
    [InlineData("SET search_path = $1", "SET search_path = $1")]
    public async Task Collector_IsQuietForTransactionControl_ThoughTheFleetListingFlagsIt(string text, string normalized)
    {
        var (facts, json, _) = await RunAsync(
            [new(1, "tenant_a", 100, 1_000, text), new(1, "tenant_b", 100, 1_000, text), new(2, "tenant_c", 100, 3_000, text)], fleetTool: true, fleetText: normalized);

        Assert.All(facts.Values, list => Assert.Empty(list));
        var flagged = JsonDocument.Parse(json!).RootElement.GetProperty("servers").EnumerateArray()
            .Where(e => e.GetProperty("slower_than_median_x").ValueKind != JsonValueKind.Null).ToList();
        Assert.Equal("tenant_c", Assert.Single(flagged).GetProperty("database_name").GetString());
    }

    [Fact]
    public async Task Collector_ReadsTheCandidatesAndEveryEntryInOneRollupReadPerServer()
    {
        /* Three statements, each with a slow database on server 1. One read per server, two servers. A read per candidate would make it five. */
        var entries = new List<Entry>();
        foreach (var text in new[] { "SELECT a FROM t1 WHERE id = $1", "SELECT a FROM t2 WHERE id = $1", "SELECT a FROM t3 WHERE id = $1" })
        {
            entries.Add(new(1, "tenant_a", 100, 1_000, text));
            entries.Add(new(1, "tenant_b", 100, 1_000, text));
            entries.Add(new(1, "tenant_c", 100, 3_000, text));
        }

        var (facts, _, reads) = await RunAsync(entries.ToArray());

        Assert.Equal(3, Assert.Single(facts[1]).Metadata[SlowerDatabaseFinding.StatementsKey]);
        Assert.Equal(2, reads);
    }

    /// <summary>
    /// Seeds the statement's entries on the two servers (one queryid per entry, one hour of samples, the hourly rollup built) and returns the facts
    /// the collector emits for each server, and the fleet tool's answer for the statement when asked.
    /// </summary>
    private static async Task<(Dictionary<int, List<Fact>> Facts, string? Json, long RollupReads)> RunAsync(Entry[] entries, bool fleetTool = false, string? fleetText = null)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to run the live slower-database fact pins.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        foreach (var serverId in new[] { 1, 2 })
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(store, serverId, $"pg-{serverId}", MonitoredEngineKind.Postgres, 17, ct);
        }

        var next = 0;
        foreach (var entry in entries)
        {
            var queryId = entry.ServerId * 1000 + next++;
            await PgStatementText.WriteFetchAsync(postgres, entry.ServerId, [queryId], [entry.Text], new string?[1], new string?[1], H, 120, ct);
            await ExecAsync(store, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
VALUES ({Interlocked.Increment(ref _collectionId)}, '{H.AddMinutes(10 + next):yyyy-MM-dd HH:mm:ss}', {entry.ServerId}, 'pg-{entry.ServerId}', {queryId}, {5 + next}, 10, TRUE,
        {entry.Calls}, {entry.TotalMs}, {entry.Calls}, {entry.Calls}, {entry.TotalMs}, {entry.Calls}, '{entry.Database}')"), ct);
        }

        foreach (var serverId in new[] { 1, 2 })
        {
            await PgStatementFingerprintHourlyBuilder.BuildHoursAsync(store, serverId, [H], H, H.AddHours(1), ct);
        }

        var windowStart = DateTime.SpecifyKind(H, DateTimeKind.Utc);
        var windowEnd = windowStart.AddMinutes(90);
        var collector = new PgTargetFactCollector(postgres);
        var facts = new Dictionary<int, List<Fact>>();
        /* The reads of the rollup the collector makes (#12050): the read behind the fact is one statement per server, whatever number of candidate statements there are. */
        using var rollupReads = new NpgsqlCommandCounter(scratch.DatabaseName, "collect.pg_statement_fingerprint_hourly AS r");
        foreach (var serverId in new[] { 1, 2 })
        {
            var context = new AnalysisContext
            {
                ServerId = serverId, ServerName = $"pg-{serverId}", TimeRangeStart = windowStart, TimeRangeEnd = windowEnd, ServerUtcOffset = TimeSpan.Zero,
            };
            facts[serverId] = (await collector.CollectFactsAsync(context)).Where(f => f.Key == PgTargetFactKeys.SlowerDatabase).ToList();
        }

        var json = fleetTool
            ? await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, Sha256(fleetText ?? entries[0].Text), 24, "2026-11-18T04:30:00Z", 50, null, ct)
            : null;
        return (facts, json, rollupReads.Count);
    }
}
