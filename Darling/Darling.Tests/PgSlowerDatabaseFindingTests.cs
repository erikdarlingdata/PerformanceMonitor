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

    /// <summary>The analysis window of the live tests, in hours: the collector reads the window it is given.</summary>
    private const double WindowHours = 1.5;

    /// <summary>
    /// The tests of the ratio and call bars seed totals in units where a database that passes those bars also has extra time over the floor: each total
    /// is scaled by this. The tests of the floor itself seed exact milliseconds (<c>timeScale: 1</c>).
    /// </summary>
    private const long DefaultTimeScale = 1_000;

    /// <summary>An entry at the median: the calls and a mean of <paramref name="meanMs"/> milliseconds a call, in server 1.</summary>
    private static Entry AtTheMedian(string database, string text = Shared, long calls = 100, long meanMs = 10) => new(1, database, calls, calls * meanMs, text);

    /// <summary>
    /// A flagged entry in server 1 whose extra statement time over a median of 10 ms a call is <paramref name="timesFloor"/> times the floor in the live
    /// tests' window: the calls at the median plus that extra.
    /// </summary>
    private static Entry OverTheMedian(string database, long calls, double timesFloor, string text = Shared) =>
        new(1, database, calls, calls * 10 + (long)Math.Round(ExtraMsAt(timesFloor)), text);

    private static double ExtraMsAt(double timesFloor) => timesFloor * PgTargetScorer.SlowerDatabaseFloorSecondsPerHour * WindowHours * 1_000;

    /// <summary>
    /// A fact as the collector makes it, with the extra statement time per hour the grade reads (#12213). A null figure leaves out the whole time
    /// metadata, as a fact stored before the time bar has it.
    /// </summary>
    private static Fact FactWith(double? extraSecondsPerHour, double windowHours = 4)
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
        if (extraSecondsPerHour is double extra)
        {
            fact.Metadata[SlowerDatabaseFinding.ExtraSecondsPerHourKey] = extra;
            fact.Metadata[SlowerDatabaseFinding.ExtraMsKey] = extra * 1_000 * windowHours;
            fact.Metadata[SlowerDatabaseFinding.WindowHoursKey] = windowHours;
            fact.Metadata[SlowerDatabaseFinding.LeftOutByFloorKey] = 0;
        }

        return fact;
    }

    private static double ScoreOf(double? extraSecondsPerHour)
    {
        var fact = FactWith(extraSecondsPerHour);
        new FactScorer().ScoreAll([fact]);
        return fact.Severity;
    }

    [Fact]
    public void TheCardRootsPastTheOrdinaryLine_AsAPgKeyNotASetting_AndItsAdviceNamesWhatToCompare()
    {
        var fact = FactWith(PgTargetScorer.SlowerDatabaseFloorSecondsPerHour * 4);

        /* A measured symptom is not a settings fact: the engine reads the source, so the source decides the category, the advisory walk and the recurrence label. */
        Assert.False(FactKinds.IsSettingsSource(fact.Source));
        Assert.False(FactKinds.IsStandingStateSource(fact.Source));
        new FactScorer().ScoreAll([fact]);
        Assert.True(fact.Severity > 0.5);
        var story = Assert.Single(new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories([fact]));
        Assert.Equal(PgTargetFactKeys.SlowerDatabase, story.RootFactKey);
        Assert.Equal(PgTargetSources.QueriesSource, story.Category);
        Assert.NotEqual(PgTargetSources.ConfigSource, story.Category);
        Assert.Equal("PostgreSQL queries", FindingCategoryNames.DisplayName(story.Category));

        Assert.Equal(fact.Severity, PgTargetScorer.ScoreBase(fact));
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

    /// <summary>#12213: the grade is the extra statement time per hour. Under the floor, or without the figure, a fact scores 0 and roots no story.</summary>
    [Fact]
    public void Severity_RisesWithTheExtraTime_AndIsZeroUnderTheFloorOrWithoutTheFigure()
    {
        var floor = PgTargetScorer.SlowerDatabaseFloorSecondsPerHour;
        var ceiling = PgTargetScorer.SlowerDatabaseCeilingSecondsPerHour;

        var atFloor = ScoreOf(floor);
        var larger = ScoreOf(floor * 4);
        var largest = ScoreOf(ceiling * 2);

        Assert.True(atFloor > 0);
        Assert.True(larger > atFloor);
        Assert.True(largest > larger);
        Assert.Equal(0, ScoreOf(floor / 2));
        Assert.Equal(0, ScoreOf(null));

        var engine = new InferenceEngine(new PgTargetRelationshipGraph());
        foreach (var (extra, rooted) in new (double? Extra, bool Rooted)[] { (floor, true), (floor * 4, true), (floor / 2, false), (null, false) })
        {
            var fact = FactWith(extra);
            new FactScorer().ScoreAll([fact]);
            var stories = engine.BuildStories([fact]);
            Assert.Single(stories);
            Assert.Equal(rooted, !stories[0].IsAbsolution);
        }
    }

    /// <summary>The flag says which kind of bar decided: the measured floor zeroed the fact, or the chosen ceiling and bars graded it.</summary>
    [Fact]
    public void TheLineageFlag_SaysTheMeasuredFloorDecided_OnlyWhenTheFloorZeroedTheFact()
    {
        var under = FactWith(PgTargetScorer.SlowerDatabaseFloorSecondsPerHour / 2);
        var over = FactWith(PgTargetScorer.SlowerDatabaseFloorSecondsPerHour * 2);
        var scorer = new FactScorer();
        scorer.ScoreAll([under]);
        scorer.ScoreAll([over]);

        Assert.Equal(1, under.Metadata["threshold_lineage"]);
        Assert.Equal(0, over.Metadata["threshold_lineage"]);
    }

    /// <summary>
    /// #12213: the advice states the extra statement time beside the two means, and says how many flagged databases the floor left out. The
    /// figures are computed here from the inputs, and the assertion is that they reach the text, not a sentence.
    /// </summary>
    [Fact]
    public void TheAdviceStatesTheExtraTime_AndHowManyDatabasesTheFloorLeftOut()
    {
        const double meanMs = 30_000, medianMs = 10_000, calls = 370, hours = 4;
        var extraMs = (meanMs - medianMs) * calls;
        var fact = FactWith(extraMs / 1_000 / hours, hours);
        fact.Metadata[SlowerDatabaseFinding.MeanExecMsKey] = meanMs;
        fact.Metadata[SlowerDatabaseFinding.MedianMeanExecMsKey] = medianMs;
        fact.Metadata[SlowerDatabaseFinding.CallsKey] = calls;

        var inWindow = (extraMs / 60_000).ToString("#,0.#", CultureInfo.InvariantCulture);
        var perHour = (extraMs / hours / 60_000).ToString("#,0.#", CultureInfo.InvariantCulture);

        var without = PgTargetAdvice.Compose(PgTargetFactKeys.SlowerDatabase, new Dictionary<string, Fact> { [fact.Key] = fact })!.Investigation;
        Assert.Contains(inWindow, without, StringComparison.Ordinal);
        Assert.Contains(perHour, without, StringComparison.Ordinal);

        /* A count no other figure of the text can equal. */
        const int leftOut = 987_654;
        fact.Metadata[SlowerDatabaseFinding.LeftOutByFloorKey] = leftOut;
        var with = PgTargetAdvice.Compose(PgTargetFactKeys.SlowerDatabase, new Dictionary<string, Fact> { [fact.Key] = fact })!.Investigation;
        Assert.NotEqual(without, with);
        Assert.True(with.Length > without.Length);
        Assert.Contains(leftOut.ToString("#,0", CultureInfo.InvariantCulture), with, StringComparison.Ordinal);
        Assert.Contains(inWindow, with, StringComparison.Ordinal);
    }

    private static AdviceBlock AdviceOf(Fact fact) =>
        PgTargetAdvice.Compose(PgTargetFactKeys.SlowerDatabase, new Dictionary<string, Fact> { [fact.Key] = fact })!;

    /// <summary>
    /// #12213: a fact stored before the time bar carries no extra time figures. Its advice does not state them as zeros, which is what a fact that
    /// carries zeros gets, and it still has the investigation and the remediation.
    /// </summary>
    [Fact]
    public void TheAdviceForAFactWithoutTheTimeFigures_DoesNotStateThemAsZeros_AndStillGuides()
    {
        var older = FactWith(null);
        var zeros = FactWith(null);
        zeros.Metadata[SlowerDatabaseFinding.ExtraMsKey] = 0;
        zeros.Metadata[SlowerDatabaseFinding.ExtraSecondsPerHourKey] = 0;
        zeros.Metadata[SlowerDatabaseFinding.WindowHoursKey] = 0;
        var stated = FactWith(PgTargetScorer.SlowerDatabaseFloorSecondsPerHour * 4);

        var block = AdviceOf(older);

        Assert.NotEqual(AdviceOf(zeros).Investigation, block.Investigation);
        Assert.NotEqual(AdviceOf(stated).Investigation, block.Investigation);
        Assert.Contains(older.ObjectName!, block.Investigation, StringComparison.Ordinal);
        Assert.False(string.IsNullOrWhiteSpace(block.Remediation));
        Assert.Contains("`get_pg_plans`", block.Remediation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #12213: a fact stored without the time figures was picked by the ratio alone, so its advice claims neither the time bar nor that the named database has the
    /// most extra time. The floor and the counts of the entries over every bar are the figures of those claims: the same fact states them once it carries the time.
    /// </summary>
    [Fact]
    public void TheAdviceForAFactWithoutTheTimeFigures_StatesNeitherTheTimeBarNorTheCountsOverIt_AndStillGuides()
    {
        /* Counts no other figure of the text can equal, and above 1 so the clause that ranks the entries applies. */
        const int statements = 8_765, databases = 4_321;
        var older = FactWith(null);
        var stated = FactWith(PgTargetScorer.SlowerDatabaseFloorSecondsPerHour * 4);
        foreach (var fact in new[] { older, stated })
        {
            fact.Metadata[SlowerDatabaseFinding.StatementsKey] = statements;
            fact.Metadata[SlowerDatabaseFinding.DatabasesKey] = databases;
        }

        var floor = PgTargetScorer.SlowerDatabaseFloorSecondsPerHour.ToString("#,##0.#", CultureInfo.InvariantCulture) + " s";
        var statementCount = statements.ToString("#,0", CultureInfo.InvariantCulture);
        var databaseCount = databases.ToString("#,0", CultureInfo.InvariantCulture);
        var withTime = AdviceOf(stated);
        var withoutTime = AdviceOf(older);

        Assert.Contains(floor, withTime.Investigation, StringComparison.Ordinal);
        Assert.Contains(statementCount, withTime.Investigation, StringComparison.Ordinal);
        Assert.Contains(databaseCount, withTime.Investigation, StringComparison.Ordinal);

        Assert.NotEqual(withTime.Investigation, withoutTime.Investigation);
        Assert.DoesNotContain(floor, withoutTime.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain(statementCount, withoutTime.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain(databaseCount, withoutTime.Investigation, StringComparison.Ordinal);
        Assert.Contains(older.ObjectName!, withoutTime.Investigation, StringComparison.Ordinal);
        Assert.False(string.IsNullOrWhiteSpace(withoutTime.Remediation));
        Assert.Contains("`get_pg_plans`", withoutTime.Remediation, StringComparison.Ordinal);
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
        Assert.Equal(20 * DefaultTimeScale, fact.Metadata[SlowerDatabaseFinding.MeanExecMsKey]);
        Assert.Equal(10 * DefaultTimeScale, fact.Metadata[SlowerDatabaseFinding.MedianMeanExecMsKey]);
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

    /// <summary>#12213: a database over the ratio and call bars whose extra time is under the floor gives no fact, though the tool still flags it.</summary>
    [Fact]
    public async Task Collector_IsQuietForAFlaggedDatabaseWhoseExtraTimeIsUnderTheFloor_ThoughTheToolStillFlagsIt()
    {
        var (facts, json, _) = await RunAsync(
            [AtTheMedian("tenant_a"), AtTheMedian("tenant_b"), OverTheMedian("tenant_c", 100, 0.5)], fleetTool: true, timeScale: 1);

        Assert.All(facts.Values, list => Assert.Empty(list));
        var flagged = JsonDocument.Parse(json!).RootElement.GetProperty("servers").EnumerateArray()
            .Where(e => e.GetProperty("slower_than_median_x").ValueKind != JsonValueKind.Null).ToList();
        Assert.Equal("tenant_c", Assert.Single(flagged).GetProperty("database_name").GetString());
    }

    /// <summary>#12213: the same database with enough calls to put its extra time over the floor gives the fact, and the fact carries the time.</summary>
    [Fact]
    public async Task Collector_FiresForTheSameDatabaseOnceItsCallsPutItsExtraTimeOverTheFloor_AndCarriesTheTime()
    {
        /* The quiet case's database at the same mean, with three times the calls and so three times the extra time. */
        const long calls = 300;
        var extraMs = ExtraMsAt(1.5);
        var (facts, _, _) = await RunAsync(
            [AtTheMedian("tenant_a"), AtTheMedian("tenant_b"), OverTheMedian("tenant_c", calls, 1.5)], timeScale: 1);

        var fact = Assert.Single(facts[1]);
        Assert.Equal("tenant_c", fact.DatabaseName);
        /* The multiple is rounded to one decimal by the signal. */
        Assert.Equal((10.0 * calls + extraMs) / calls / 10, fact.Value, 0.06);
        Assert.Equal(extraMs, fact.Metadata[SlowerDatabaseFinding.ExtraMsKey], 1.0);
        Assert.Equal(extraMs / 1_000 / WindowHours, fact.Metadata[SlowerDatabaseFinding.ExtraSecondsPerHourKey], 1e-6);
        Assert.Equal(WindowHours, fact.Metadata[SlowerDatabaseFinding.WindowHoursKey]);
        Assert.Equal(0, fact.Metadata[SlowerDatabaseFinding.LeftOutByFloorKey]);
        Assert.True(fact.Metadata[SlowerDatabaseFinding.ExtraSecondsPerHourKey] >= PgTargetScorer.SlowerDatabaseFloorSecondsPerHour);

        new FactScorer().ScoreAll([fact]);
        var story = Assert.Single(new InferenceEngine(new PgTargetRelationshipGraph()).BuildStories([fact]));
        Assert.Equal(PgTargetFactKeys.SlowerDatabase, story.RootFactKey);
    }

    /// <summary>#12213: of two flagged databases the fact names the one with more extra time, though the other has the higher multiple of the median.</summary>
    [Fact]
    public async Task Collector_NamesTheDatabaseWithTheMostExtraTime_NotTheHighestMultiple()
    {
        var steep = OverTheMedian("tenant_d", 60, 1.2);
        var costly = OverTheMedian("tenant_e", 4_000, 3);
        var steepMultiple = (double)steep.TotalMs / steep.Calls / 10;
        var costlyMultiple = (double)costly.TotalMs / costly.Calls / 10;
        Assert.True(steepMultiple > costlyMultiple);
        Assert.True(steepMultiple >= PgFingerprintSignal.MinRatio && costlyMultiple >= PgFingerprintSignal.MinRatio);

        var (facts, _, _) = await RunAsync(
            [AtTheMedian("tenant_a"), AtTheMedian("tenant_b"), AtTheMedian("tenant_c"), steep, costly], timeScale: 1);

        var fact = Assert.Single(facts[1]);
        Assert.Equal("tenant_e", fact.DatabaseName);
        Assert.Equal(costlyMultiple, fact.Value, 0.06);
        Assert.Equal(ExtraMsAt(3), fact.Metadata[SlowerDatabaseFinding.ExtraMsKey], 1.0);
        Assert.Equal(2, fact.Metadata[SlowerDatabaseFinding.DatabasesKey]);
        Assert.Equal(0, fact.Metadata[SlowerDatabaseFinding.LeftOutByFloorKey]);
    }

    /// <summary>#12213: the statement and database counts cover the kept databases only, and the databases the floor left out are counted beside them.</summary>
    [Fact]
    public async Task Collector_CountsOnlyTheKeptDatabases_AndTheDatabasesTheFloorLeftOut()
    {
        const string second = "SELECT b FROM t2 WHERE id = $1";
        const string third = "SELECT c FROM t3 WHERE id = $1";
        var (facts, _, _) = await RunAsync(
            [
                AtTheMedian("tenant_a"), AtTheMedian("tenant_b"), OverTheMedian("tenant_c", 100, 3),
                AtTheMedian("tenant_a", second), AtTheMedian("tenant_b", second), OverTheMedian("tenant_d", 100, 1.2, second),
                AtTheMedian("tenant_a", third), AtTheMedian("tenant_b", third), OverTheMedian("tenant_e", 100, 0.5, third),
            ],
            timeScale: 1);

        var fact = Assert.Single(facts[1]);
        Assert.Equal("tenant_c", fact.DatabaseName);
        Assert.Equal(2, fact.Metadata[SlowerDatabaseFinding.StatementsKey]);
        Assert.Equal(2, fact.Metadata[SlowerDatabaseFinding.DatabasesKey]);
        Assert.Equal(1, fact.Metadata[SlowerDatabaseFinding.LeftOutByFloorKey]);
    }

    /// <summary>
    /// #12213: the read takes the hour the window starts in whole, so the rate divides by the hours read and not by the window's own length. A window that
    /// starts 45 minutes into the seeded hour reads 1.5 hours but spans 0.75 (raised to 1 by the minimum): a database over the floor per window hour is
    /// under it per hour read.
    /// </summary>
    [Fact]
    public async Task Collector_DividesTheExtraTimeByTheHoursRead_WhenTheWindowStartsOffTheHour()
    {
        const int startMinutes = 45;
        var (quiet, _, _) = await RunAsync(
            [AtTheMedian("tenant_a"), AtTheMedian("tenant_b"), OverTheMedian("tenant_c", 100, 0.7)], timeScale: 1, windowStartMinutes: startMinutes);
        Assert.All(quiet.Values, list => Assert.Empty(list));

        var extraMs = ExtraMsAt(1.2);
        var (facts, _, _) = await RunAsync(
            [AtTheMedian("tenant_a"), AtTheMedian("tenant_b"), OverTheMedian("tenant_c", 100, 1.2)], timeScale: 1, windowStartMinutes: startMinutes);
        var fact = Assert.Single(facts[1]);
        Assert.Equal("tenant_c", fact.DatabaseName);
        Assert.Equal(WindowHours, fact.Metadata[SlowerDatabaseFinding.WindowHoursKey]);
        Assert.Equal(extraMs, fact.Metadata[SlowerDatabaseFinding.ExtraMsKey], 1.0);
        Assert.Equal(extraMs / 1_000 / WindowHours, fact.Metadata[SlowerDatabaseFinding.ExtraSecondsPerHourKey], 1e-6);
    }

    /// <summary>
    /// #12213: the rate divides by the hours the read holds for the server, not the hours asked for. The server's rows all sit in the last 1.5 hours of a window
    /// that starts three hours earlier and has none before them: its extra time is over the floor per hour read and under it per hour asked for.
    /// </summary>
    [Fact]
    public async Task Collector_DividesTheExtraTimeByTheHoursTheServerHasRowsFor_WhenItsRowsStartAfterTheWindowDoes()
    {
        const int hoursBeforeTheRows = 3;
        const double askedForHours = hoursBeforeTheRows + WindowHours;
        var extraMs = ExtraMsAt(1.5);
        Assert.True(extraMs / 1_000 / askedForHours < PgTargetScorer.SlowerDatabaseFloorSecondsPerHour);

        var (facts, _, _) = await RunAsync(
            [AtTheMedian("tenant_a"), AtTheMedian("tenant_b"), OverTheMedian("tenant_c", 100, 1.5)], timeScale: 1, windowStartMinutes: -hoursBeforeTheRows * 60);

        var fact = Assert.Single(facts[1]);
        Assert.Equal("tenant_c", fact.DatabaseName);
        Assert.Equal(WindowHours, fact.Metadata[SlowerDatabaseFinding.WindowHoursKey]);
        Assert.Equal(extraMs, fact.Metadata[SlowerDatabaseFinding.ExtraMsKey], 1.0);
        Assert.Equal(extraMs / 1_000 / WindowHours, fact.Metadata[SlowerDatabaseFinding.ExtraSecondsPerHourKey], 1e-6);
        Assert.True(fact.Metadata[SlowerDatabaseFinding.ExtraSecondsPerHourKey] >= PgTargetScorer.SlowerDatabaseFloorSecondsPerHour);
        Assert.Empty(facts[2]);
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
    private static async Task<(Dictionary<int, List<Fact>> Facts, string? Json, long RollupReads)> RunAsync(
        Entry[] entries, bool fleetTool = false, string? fleetText = null, long timeScale = DefaultTimeScale, int windowStartMinutes = 0)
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
        {entry.Calls}, {entry.TotalMs * timeScale}, {entry.Calls}, {entry.Calls}, {entry.TotalMs * timeScale}, {entry.Calls}, '{entry.Database}')"), ct);
        }

        foreach (var serverId in new[] { 1, 2 })
        {
            await PgStatementFingerprintHourlyBuilder.BuildHoursAsync(store, serverId, [H], H, H.AddHours(1), ct);
        }

        /* The window ends WindowHours after the seeded hour starts and begins windowStartMinutes into it (before it when negative): the reader takes the hour the window starts in whole. */
        var hourStart = DateTime.SpecifyKind(H, DateTimeKind.Utc);
        var windowStart = hourStart.AddMinutes(windowStartMinutes);
        var windowEnd = hourStart.AddHours(WindowHours);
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
