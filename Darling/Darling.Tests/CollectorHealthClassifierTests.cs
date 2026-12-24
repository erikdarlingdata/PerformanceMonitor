/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Decision-table pins for the shared <see cref="CollectorHealthClassifier"/> (#1573) - the one banding
/// the Lite grid, this viewer's grid + Overview "collectors failing" count, and the service's
/// get_collection_health / web fleet reader all delegate to. This SAME table is pinned identically in
/// Lite.Tests so the two SKUs' collector-health banding cannot drift.
///
/// <para>
/// The load-bearing case is the motivating bug: index_object_stats is a DAILY collector
/// (<see cref="CollectorScheduleDefaults"/> cadence 1440 min) that succeeds every run, yet the old flat
/// 4h-STALE / 24h-FAILING thresholds flagged it STALE past 4h and FAILING past 24h. The thresholds are
/// now relative to each collector's cadence (FAILING = max(24, 2 x freqHours); STALE = max(4, 1.5 x
/// freqHours)), with floors that keep every FREQUENT collector byte-for-byte identical.
/// </para>
/// </summary>
public sealed class CollectorHealthClassifierTests
{
    private const int OneMinute = 1;      // wait_stats, cpu_utilization, etc. - the fastest cadence.
    private const int Hourly = 60;        // database_size_stats - still floor-bound (1.5h/2h < 4h/24h).
    private const int Daily = 1440;       // index_object_stats - the collector that relaxes.
    private const int OnLoadFreq = 0;     // config snapshots' raw catalog cadence (#4000: Classify no longer special-cases it; a real caller resolves it to Daily via EffectiveRecurringIntervalMinutes before Classify ever sees it - see the CollectorHealthRow facts below).

    [Theory]
    /* NEVER_RUN wins first, whatever the resolved cadence value is (0 included). */
    [InlineData(0, 0, 0, 0, 0, 0, 999, 999, OneMinute, CollectorHealthClassifier.NeverRun)]
    [InlineData(0, 0, 0, 0, 0, 0, 0, 0, OnLoadFreq, CollectorHealthClassifier.NeverRun)]

    /* NO_PERMISSIONS (only permission denials) is checked before STOPPED - a collector whose every run
       this window was a denied grant is still actively RUNNING (hoursSinceLastRun is small), so this is
       not a STOPPED case, but the precedence is worth pinning regardless of cadence. */
    [InlineData(5, 0, 0, 5, 0, 0, 999, 2, OneMinute, CollectorHealthClassifier.NoPermissions)]
    [InlineData(5, 0, 0, 5, 0, 0, 999, 2, OnLoadFreq, CollectorHealthClassifier.NoPermissions)]

    /* ---- #3240: EXTENSION_MISSING — a PostgreSQL extension the collector declares is absent. -------
       Same shape as NO_PERMISSIONS (every attempt a named skip, the collector still actively invoked)
       and checked BEFORE it: a window straddling the upgrade that split this status out of PERMISSIONS
       holds the same absent-extension fault under both names, and the newer name must win for the seven
       days the old rows take to age out — NO_PERMISSIONS there keeps the wrong pg_monitor hint alive on
       exactly the deployments the split is for. Any success or error makes the window's story bigger
       than the skip, and the row falls through to the ordinary ladder. */
    [InlineData(5, 0, 0, 0, 5, 0, 999, 2, OneMinute, CollectorHealthClassifier.ExtensionMissing)]
    [InlineData(5, 0, 0, 0, 5, 0, 999, 2, OnLoadFreq, CollectorHealthClassifier.ExtensionMissing)]
    /* The upgrade-transition window: old PERMISSIONS rows beside new EXTENSION_MISSING rows describe ONE
       condition recorded under two vocabularies — the newer one wins. */
    [InlineData(10, 0, 0, 5, 5, 0, 999, 2, OneMinute, CollectorHealthClassifier.ExtensionMissing)]
    /* Installed mid-window: successes land and the ordinary ladder takes over — the old skips must not
       keep banding a now-working collector. */
    [InlineData(10, 5, 0, 0, 5, 0, 0.1, 0.1, OneMinute, CollectorHealthClassifier.Healthy)]
    /* An ERROR beside the skips is a second, different problem, and it stays loud. */
    [InlineData(10, 0, 5, 0, 5, 0, 999, 2, OneMinute, CollectorHealthClassifier.Failing)]

    /* #4000: on-load collectors are NO LONGER staleness-exempt inside Classify - that branch is gone, so a
       frequencyMinutes=0 row now falls through to the SAME ladder as any other collector, at the floor
       thresholds (24h/4h) a 0 cadence yields. A real on-load collector never actually reaches Classify
       with a raw 0 any more (its caller resolves FrequencyMinutes through EffectiveRecurringIntervalMinutes
       to 1440 first - proven end to end, catalog resolution included, by the CollectorHealthRow facts
       below); what these two rows against the floor still pin is that 500h with nothing attempted of ANY
       kind reads STOPPED before the failure rate is even asked, whatever the cadence. */
    [InlineData(10, 10, 0, 0, 0, 0, 500, 500, OnLoadFreq, CollectorHealthClassifier.Stopped)]
    [InlineData(10, 7, 3, 0, 0, 0, 500, 500, OnLoadFreq, CollectorHealthClassifier.Stopped)]

    /* Frequent (1-min) collector - the floors mean these are IDENTICAL to the old flat thresholds for the
       cases where hoursSinceLastRun stays recent. */
    [InlineData(10, 10, 0, 0, 0, 0, 2, 2, OneMinute, CollectorHealthClassifier.Healthy)]    // < 4h
    [InlineData(10, 7, 3, 0, 0, 0, 2, 2, OneMinute, CollectorHealthClassifier.Warning)]     // recent, 30% fail
    [InlineData(10, 10, 0, 0, 0, 0, 5, 5, OneMinute, CollectorHealthClassifier.Stale)]      // > 4h, < 24h

    /* STOPPED vs FAILING is the whole point of this pair: same hoursSinceLastSuccess (30h, past the 24h
       cutoff), but one collector is STILL BEING INVOKED (a recent failed attempt, hoursSinceLastRun=2) and
       the other has gone completely dark (hoursSinceLastRun=30, nothing attempted since that old success). */
    [InlineData(20, 15, 5, 0, 0, 0, 30, 2, OneMinute, CollectorHealthClassifier.Failing)]   // recent failure -> still trying
    [InlineData(10, 10, 0, 0, 0, 0, 25, 25, OneMinute, CollectorHealthClassifier.Stopped)]  // nothing since -> gone dark

    /* Ran, never a success (999 sentinel on hoursSinceLastSuccess) - but the collector is still being
       invoked (hoursSinceLastRun=1), so this correctly stays FAILING rather than reading STOPPED. This is
       the exact interaction #1573's original 999-sentinel comment described, now proven against STOPPED too. */
    [InlineData(5, 0, 5, 0, 0, 0, 999, 1, OneMinute, CollectorHealthClassifier.Failing)]

    /* Hourly (60-min) collector - 1.5h/2h are both under the 4h/24h floors, so still floor-bound. */
    [InlineData(10, 10, 0, 0, 0, 0, 5, 5, Hourly, CollectorHealthClassifier.Stale)]         // > 4h floor
    [InlineData(10, 10, 0, 0, 0, 0, 25, 25, Hourly, CollectorHealthClassifier.Stopped)]     // > 24h floor, dark since

    /* Daily (1440-min) collector - the FIX. STALE line 36h, FAILING/STOPPED line 48h. Also the effective
       cadence #4000 now resolves every on-load collector to, so this section doubles as their coverage. */
    [InlineData(30, 30, 0, 0, 0, 0, 27, 27, Daily, CollectorHealthClassifier.Healthy)]      // THE #1573 BUG: was FAILING, now HEALTHY
    [InlineData(30, 30, 0, 0, 0, 0, 35, 35, Daily, CollectorHealthClassifier.Healthy)]      // still under the 36h stale line
    [InlineData(30, 30, 0, 0, 0, 0, 37, 37, Daily, CollectorHealthClassifier.Stale)]        // > 36h, < 48h
    [InlineData(30, 30, 0, 0, 0, 0, 47, 47, Daily, CollectorHealthClassifier.Stale)]        // still stale, not failing
    [InlineData(30, 30, 0, 0, 0, 0, 49, 49, Daily, CollectorHealthClassifier.Stopped)]      // > 48h, dark since (was FAILING)
    [InlineData(10, 7, 3, 0, 0, 0, 1, 1, Daily, CollectorHealthClassifier.Warning)]         // recent, 30% fail -> WARNING not STALE

    /* ---- #2804: ABANDONED cycles. ------------------------------------------------------------------
       An abandoned run is the #2673 whole-server wall-clock budget giving up: it stores nothing and
       advances no watermark. Before this it incremented total_runs and NOTHING else, so it grew the
       failure-rate DENOMINATOR while contributing nothing to the numerator, and never touched the success
       clock. TOTAL abandonment still reaches FAILING through staleness, because no success lands at all;
       the gap these rows close is the PARTIAL case, where the collector keeps succeeding often enough to
       stay fresh and so reads HEALTHY forever while losing cycles.

       The threshold (0.5%) is positioned by the fleet, not by taste: over 24h across 1,639
       (server, collector) pairs and 520,455 runs, only FOUR pairs abandoned anything at all and the
       per-pair rate distribution is p50 = p75 = p90 = p95 = p99 = 0.000% with a max of 2.157%. 0.5 sits
       below that observed floor (0.60%) and above the 99th percentile. */

    /* THE BUG, at the exact shape measured in production: 24 abandoned of 1,226 runs (1.96%), zero
       errors, and a success recent enough that neither STALE nor FAILING can fire. Read HEALTHY before
       this change. The sibling row is the same server's query_stats at 14 of 1,226 (1.14%). */
    [InlineData(1226, 1202, 0, 0, 0, 24, 1, 1, OneMinute, CollectorHealthClassifier.Warning)]
    [InlineData(1226, 1212, 0, 0, 0, 14, 1, 1, OneMinute, CollectorHealthClassifier.Warning)]

    /* The boundary, either side of 0.5% of 1,226 runs (= 6.13 runs). Six abandoned is 0.489% and stays
       quiet; seven is 0.571% and bands. This is what keeps a single isolated abandonment from flapping a
       collector in any window under ~400 runs - "one in a thousand is noise, twenty-four is a finding". */
    [InlineData(1226, 1220, 0, 0, 0, 6, 1, 1, OneMinute, CollectorHealthClassifier.Healthy)]
    [InlineData(1226, 1219, 0, 0, 0, 7, 1, 1, OneMinute, CollectorHealthClassifier.Warning)]

    /* One abandonment in a small window stays HEALTHY (1 of 500 = 0.2%), and the fleet's own resting
       state - zero abandoned - is untouched. */
    [InlineData(500, 499, 0, 0, 0, 1, 1, 1, OneMinute, CollectorHealthClassifier.Healthy)]
    [InlineData(1226, 1226, 0, 0, 0, 0, 1, 1, OneMinute, CollectorHealthClassifier.Healthy)]

    /* At the floor cadence too (#4000: no longer distinguished as "on-load" inside Classify), a fresh
       collector (1h since its last run either way) never reaches the staleness checks, so abandonment is
       still the only thing that can band it - proven here at frequencyMinutes=0 same as OneMinute above. */
    [InlineData(1000, 980, 0, 0, 0, 20, 1, 1, OnLoadFreq, CollectorHealthClassifier.Warning)]
    [InlineData(1000, 998, 0, 0, 0, 2, 1, 1, OnLoadFreq, CollectorHealthClassifier.Healthy)]

    /* Precedence: abandonment sits at the WARNING tier, so the louder facts still win. A collector that
       has not succeeded in 30h is FAILING whatever its abandon rate, and one that has gone dark entirely
       is STOPPED - abandonment never downgrades either, and NEVER_RUN's outright win is already the
       table's first row (an abandoned cycle increments total_runs, so no distinct NEVER_RUN-with-
       abandonment shape exists). */
    [InlineData(1226, 1000, 0, 0, 0, 226, 30, 2, OneMinute, CollectorHealthClassifier.Failing)]
    [InlineData(1226, 1000, 0, 0, 0, 226, 30, 30, OneMinute, CollectorHealthClassifier.Stopped)]
    [InlineData(1226, 1200, 0, 0, 0, 26, 5, 5, OneMinute, CollectorHealthClassifier.Stale)]

    /* A collector abandoning EVERY cycle already had a band - it lands no successes, so the success clock
       runs out and staleness carries it to FAILING. Pinned so the new rate cannot be mistaken for the only
       thing standing between total abandonment and a green row. */
    [InlineData(100, 0, 0, 0, 0, 100, 999, 1, OneMinute, CollectorHealthClassifier.Failing)]
    public void Classify_BandsTheDecisionTable(
        long totalRuns, long successCount, long errorCount, long permissionDeniedCount, long extensionMissingCount,
        long abandonedCount, double hoursSinceLastSuccess, double hoursSinceLastRun, int frequencyMinutes,
        string expected)
    {
        Assert.Equal(expected, CollectorHealthClassifier.Classify(
            totalRuns, successCount, errorCount, permissionDeniedCount, extensionMissingCount, abandonedCount,
            hoursSinceLastSuccess, hoursSinceLastRun, frequencyMinutes,
            latestRunNote: null, trailingSuccessRuns: 0)); // 0: the table's rows are counts only, no run history
    }

    /// <summary>
    /// The field shape this band exists for: a collector whose gate flipped off for a target (agent_status
    /// and running_jobs on an RDS SQL Server instance where SQL Agent job data is not reachable) simply
    /// stops being invoked. Its last historical success sits well inside the health window and ages past
    /// the FAILING cutoff exactly like a genuinely broken collector would - the field symptom this whole
    /// band exists to stop misreporting.
    /// </summary>
    [Fact]
    public void Classify_LongDormantCollector_WithNoRecentActivityOfAnyKind_IsStoppedNotFailing()
    {
        Assert.Equal(CollectorHealthClassifier.Stopped, CollectorHealthClassifier.Classify(
            totalRuns: 882, successCount: 882, errorCount: 0, permissionDeniedCount: 0, extensionMissingCount: 0,
            abandonedCount: 0, hoursSinceLastSuccess: 120, hoursSinceLastRun: 120, frequencyMinutes: 5,
            latestRunNote: null, trailingSuccessRuns: 0)); // 0: a count-only fixture, no run history
    }


    /// <summary>
    /// #2804's invariant, not its instance. Every read that builds a banding row and then asks it for
    /// <c>HealthStatus</c> must feed the classifier the SAME inputs, or one surface silently disagrees
    /// with the others — and it disagrees while COMPILING, because an unset count defaults to 0.
    ///
    /// <para>That is exactly what happened here: the fleet rollup constructs its own
    /// <c>CollectorHealth</c> from <c>FleetCollectionHealthSql</c> and would have kept calling a
    /// partially-abandoning collector HEALTHY while the per-server grid called it WARNING. Nothing failed
    /// to build. It is the #2779/#2784 shape — one surface fixed, its sibling quietly left behind — so
    /// this asserts over ALL FOUR banding reads by name rather than over the one that was broken.</para>
    /// </summary>
    [Theory]
    [InlineData("DarlingDataReader.CollectionHealthSql")]
    [InlineData("ViewerDataService.CollectionHealthSql")]
    public void EveryBandingRead_SelectsTheAbandonedCount_SoNoSurfaceBandsOnADefaultedZero(string which)
    {
        var sql = which switch
        {
            "DarlingDataReader.CollectionHealthSql" => DarlingDataReader.CollectionHealthSql,
            "DarlingFleetReader.FleetCollectionHealthSql" => DarlingFleetReader.FleetCollectionHealthSql,
            "ViewerDataService.CollectionHealthSql" => ViewerDataService.CollectionHealthSql,
            "ViewerDataService.FleetCollectionHealthByServerSql" => ViewerDataService.FleetCollectionHealthByServerSql,
            _ => throw new ArgumentOutOfRangeException(nameof(which), which, "unmapped banding read"),
        };

        Assert.Contains("status = 'ABANDONED'", sql, StringComparison.Ordinal);
        Assert.Contains("AS abandoned_count", sql, StringComparison.Ordinal);

        /* #2926, and why the status alone is not the key: collection_log is append-only, so a window can
           still hold cycles abandoned BEFORE #2803 gave abandonment its own status - SUCCESS on disk,
           nothing stored, the budget note. Counted by status alone this read 0 for them AND counted them
           as successes, so the collector banded HEALTHY while losing cycles. The five reads INTERPOLATE
           the shared constant, so a retyped copy cannot drift - but nothing in the compiler says a read
           has to USE it, and a surface left behind reports the window clean while its siblings report
           WARNING. Asserted over all four Darling reads by name; Lite.Tests holds the fifth. */
        Assert.Contains(EnumeratedCollectorDriver.AbandonedRunPredicateSql, sql, StringComparison.Ordinal);
        Assert.Contains("AND NOT " + EnumeratedCollectorDriver.AbandonedByNotePredicateSql, sql, StringComparison.Ordinal);

        /* The status-only form is GONE, not merely joined by an OR somewhere else in the string. The
           assertion below it is the POSITIVE CONTROL for this negative: the identical Contains form over
           the sibling bucket every one of these reads demonstrably carries, so a DoesNotContain that
           passed by matching nothing at all cannot hide here. */
        Assert.DoesNotContain("SUM(CASE WHEN status = 'ABANDONED' THEN 1 ELSE 0 END)", sql, StringComparison.Ordinal);
        Assert.Contains("SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END)", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// #3240's instance of the same #2804 invariant: every read that builds a banding row must select
    /// the extension-missing count, because an unselected count defaults to 0, COMPILES, and the surface
    /// left behind bands an all-extension-missing collector FAILING (no success, staleness path) while
    /// its siblings say EXTENSION_MISSING. Asserted over all four Darling banding reads by name;
    /// Lite.Tests holds the fifth.
    /// </summary>
    [Theory]
    [InlineData("DarlingDataReader.CollectionHealthSql")]
    [InlineData("ViewerDataService.CollectionHealthSql")]
    public void EveryBandingRead_SelectsTheExtensionMissingCount_SoNoSurfaceBandsOnADefaultedZero(string which)
    {
        var sql = which switch
        {
            "DarlingDataReader.CollectionHealthSql" => DarlingDataReader.CollectionHealthSql,
            "DarlingFleetReader.FleetCollectionHealthSql" => DarlingFleetReader.FleetCollectionHealthSql,
            "ViewerDataService.CollectionHealthSql" => ViewerDataService.CollectionHealthSql,
            "ViewerDataService.FleetCollectionHealthByServerSql" => ViewerDataService.FleetCollectionHealthByServerSql,
            _ => throw new ArgumentOutOfRangeException(nameof(which), which, "unmapped banding read"),
        };

        Assert.Contains("SUM(CASE WHEN status = 'EXTENSION_MISSING' THEN 1 ELSE 0 END)", sql, StringComparison.Ordinal);
        Assert.Contains("AS extension_missing_count", sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(OneMinute, 24.0)]     // floor
    [InlineData(Hourly, 24.0)]        // 2 x 1h = 2h < 24h floor
    [InlineData(720, 24.0)]           // 2 x 12h = 24h, exactly the floor
    [InlineData(Daily, 48.0)]         // 2 x 24h = 48h relaxes past the floor
    public void FailingThresholdHours_IsMaxOfFloorAndTwiceCadence(int frequencyMinutes, double expected) =>
        Assert.Equal(expected, CollectorHealthClassifier.FailingThresholdHours(frequencyMinutes), 3);

    [Theory]
    [InlineData(OneMinute, 4.0)]      // floor
    [InlineData(Hourly, 4.0)]         // 1.5 x 1h = 1.5h < 4h floor
    [InlineData(Daily, 36.0)]         // 1.5 x 24h = 36h relaxes past the floor
    public void StaleThresholdHours_IsMaxOfFloorAndOnePointFiveCadence(int frequencyMinutes, double expected) =>
        Assert.Equal(expected, CollectorHealthClassifier.StaleThresholdHours(frequencyMinutes), 3);

    [Theory]
    [InlineData("database_config", true)]
    [InlineData("database_scoped_config", true)]
    [InlineData("trace_flags", true)]
    [InlineData("server_properties", true)]
    [InlineData("DATABASE_CONFIG", true)]        // case-insensitive
    [InlineData("wait_stats", false)]
    [InlineData("index_object_stats", false)]
    public void IsOnLoadCollector_MatchesTheFreqZeroSet(string collectorName, bool expected) =>
        Assert.Equal(expected, CollectorHealthClassifier.IsOnLoadCollector(collectorName));

    /// <summary>The on-load set is exactly the FrequencyMinutes == 0 entries in the shared schedule table -
    /// the invariant that lets a caller resolve cadence and on-load-ness from the same source.</summary>
    [Fact]
    public void OnLoadSet_EqualsTheFreqZeroScheduleEntries()
    {
        foreach (var (name, entry) in CollectorScheduleDefaults.All)
        {
            Assert.Equal(entry.FrequencyMinutes == 0, CollectorHealthClassifier.IsOnLoadCollector(name));
        }
    }

    /* --- The bug, reproduced through the viewer's real CollectorHealthRow (it resolves the cadence from
       CollectorScheduleDefaults by name). --- */

    [Fact]
    public void IndexObjectStats_DefaultCadence_IsDaily()
    {
        // Pins the exact input that produced the field false-positive: a 1440-min (daily) collector.
        Assert.Equal(1440, CollectorScheduleDefaults.All["index_object_stats"].FrequencyMinutes);
    }

    [Fact]
    public void CollectorHealthRow_IndexObjectStats_At27Hours_IsHealthyNotFailing()
    {
        /* The motivating bug: index_object_stats succeeds daily; 27h since last success is well within a
           daily cadence. Under the old flat 24h-FAILING threshold this read FAILING (and inflated the
           Overview "collectors failing" count); it now reads HEALTHY. */
        var row = new CollectorHealthRow
        {
            CollectorName = "index_object_stats",
            TotalRuns = 7,
            SuccessCount = 7,
            LastSuccessTime = DateTime.UtcNow.AddHours(-27),
        };
        Assert.Equal("HEALTHY", row.HealthStatus);
    }

    [Fact]
    public void CollectorHealthRow_IndexObjectStats_At37Hours_IsStale()
    {
        var row = new CollectorHealthRow
        {
            CollectorName = "index_object_stats",
            TotalRuns = 7,
            SuccessCount = 7,
            LastSuccessTime = DateTime.UtcNow.AddHours(-37),
        };
        Assert.Equal("STALE", row.HealthStatus);
    }

    [Fact]
    public void CollectorHealthRow_IndexObjectStats_At49Hours_IsStoppedNotFailing()
    {
        /* This row never sets LastRunTime, so HoursSinceLastRun falls back to HoursSinceLastSuccess (49h) -
           a 100%-success collector whose last success was 49h ago has, by definition, attempted NOTHING
           since (no later success, no failure either), which is the STOPPED signature, not FAILING's
           "still running and erroring". Reclassified from FAILING now that the two clocks are distinguished. */
        var row = new CollectorHealthRow
        {
            CollectorName = "index_object_stats",
            TotalRuns = 7,
            SuccessCount = 7,
            LastSuccessTime = DateTime.UtcNow.AddHours(-49),
        };
        Assert.Equal("STOPPED", row.HealthStatus);
    }

    /// <summary>
    /// #3240, proven through the rows the surfaces actually construct rather than the classifier alone:
    /// the extension-missing count reaches <c>HealthStatus</c> on both the viewer's row and the service's
    /// (the input an unwired surface silently defaults to 0 — the #2804 failure shape). The field case is
    /// the issue's own: a stock PostgreSQL target without optional extensions, five collectors skipping
    /// every cycle, previously banded NO_PERMISSIONS under a pg_monitor hint.
    /// </summary>
    [Fact]
    public void AnAllExtensionMissingCollector_BandsExtensionMissing_OnBothRowTypes()
    {
        var viewerRow = new CollectorHealthRow
        {
            CollectorName = "pg_buffer_usage",
            TotalRuns = 57,
            ExtensionMissingCount = 57,
            LastRunTime = DateTime.UtcNow.AddMinutes(-1),
        };
        Assert.Equal("EXTENSION_MISSING", viewerRow.HealthStatus);

        var serviceRow = new CollectorHealth
        {
            CollectorName = "pg_buffer_usage",
            TotalRuns = 57,
            ExtensionMissingCount = 57,
            LastRunTime = DateTime.UtcNow.AddMinutes(-1),
        };
        Assert.Equal("EXTENSION_MISSING", serviceRow.HealthStatus);

        /* And the MCP row's zero-output finding stays silent for it: both of that formatter's readings
           ("being refused NOW" / "read and found nothing") are false of a window that skipped every
           attempt, and the band plus last_error already carry the story with the extension named. */
        Assert.Null(serviceRow.OutputFinding);
    }

    [Fact]
    public void CollectorHealthRow_FrequentCollector_GoneDarkFor30Hours_IsStoppedNotFailing()
    {
        /* A 1-min collector unaffected by the relative thresholds (the floors dominate): 30h past its last
           (and, since 100% success, its ONLY recent) activity now reads STOPPED - it has gone completely
           dark, which is a different fact from "it keeps running and erroring" (FAILING, proven by the
           direct decision-table cases above). Reclassified from FAILING for the same reason as the
           index_object_stats case: no LastRunTime set, so it falls back to HoursSinceLastSuccess. */
        var row = new CollectorHealthRow
        {
            CollectorName = "wait_stats",
            TotalRuns = 100,
            SuccessCount = 100,
            LastSuccessTime = DateTime.UtcNow.AddHours(-30),
        };
        Assert.Equal("STOPPED", row.HealthStatus);
    }

    /* --- #4000: on-load collectors are no longer staleness-exempt, proven through the real
       CollectorHealthRow (it resolves FrequencyMinutes from CollectorScheduleDefaults by name, same as the
       index_object_stats facts above) rather than a synthetic frequencyMinutes argument - this exercises
       the catalog-to-1440 resolution and the ladder together. server_config is on-load (FrequencyMinutes 0
       in the catalog); EffectiveRecurringIntervalMinutes gives it the SAME 1440-minute cadence as
       index_object_stats, so the boundaries land on the identical hours. */

    [Fact]
    public void DatabaseConfigOnLoadCollector_EffectiveCadence_IsDaily()
    {
        // Pins the resolution #4000 depends on: an on-load collector's raw 0 becomes the daily recapture interval.
        Assert.Equal(0, CollectorScheduleDefaults.All["database_config"].FrequencyMinutes);
        Assert.Equal(1440, CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(0));
    }

    [Fact]
    public void CollectorHealthRow_OnLoadCollector_At27Hours_IsHealthy()
    {
        var row = new CollectorHealthRow
        {
            CollectorName = "database_config",
            TotalRuns = 7,
            SuccessCount = 7,
            LastSuccessTime = DateTime.UtcNow.AddHours(-27),
        };
        Assert.Equal("HEALTHY", row.HealthStatus);
    }

    [Fact]
    public void CollectorHealthRow_OnLoadCollector_At37Hours_IsStale()
    {
        /* Before #4000 this read HEALTHY forever - the exemption this issue removes. A daily config
           capture that has not succeeded in 37h is now STALE, same boundary as index_object_stats. */
        var row = new CollectorHealthRow
        {
            CollectorName = "database_config",
            TotalRuns = 7,
            SuccessCount = 7,
            LastSuccessTime = DateTime.UtcNow.AddHours(-37),
        };
        Assert.Equal("STALE", row.HealthStatus);
    }

    [Fact]
    public void OnLoadCollector_At49Hours_IsStopped_OnBothRowTypes()
    {
        /* The blind spot #4000 closes, checked on BOTH shared surfaces (#2779/#2784 discipline): a daily
           reschedule that silently breaks (a bug in the NextDue seeding, an exception swallowed before the
           run) used to keep reading HEALTHY forever on the viewer's grid AND the MCP service, because
           on-load collectors were exempt from every staleness band on both. Both now read STOPPED past
           48h, exactly like any other collector gone dark this long. */
        var viewerRow = new CollectorHealthRow
        {
            CollectorName = "database_config",
            TotalRuns = 7,
            SuccessCount = 7,
            LastSuccessTime = DateTime.UtcNow.AddHours(-49),
        };
        Assert.Equal("STOPPED", viewerRow.HealthStatus);

        var serviceRow = new CollectorHealth
        {
            CollectorName = "database_config",
            TotalRuns = 7,
            SuccessCount = 7,
            LastSuccessTime = DateTime.UtcNow.AddHours(-49),
        };
        Assert.Equal("STOPPED", serviceRow.HealthStatus);
    }

    /* -- #4748: a collector that lost half or more of its databases bands Warning -- */

    private static string PartialNote(int failed, int total) =>
        string.Format(System.Globalization.CultureInfo.InvariantCulture, PartialDatabaseFailureNote.Format, failed, total, "db_a, db_b", "login failed");

    private static string ClassifyWithNote(string? note, double hoursSinceLastSuccess = 0.1, double hoursSinceLastRun = 0.1) =>
        CollectorHealthClassifier.Classify(
            totalRuns: 100, successCount: 100, errorCount: 0, permissionDeniedCount: 0, extensionMissingCount: 0,
            abandonedCount: 0, hoursSinceLastSuccess: hoursSinceLastSuccess, hoursSinceLastRun: hoursSinceLastRun,
            frequencyMinutes: 5, latestRunNote: note,
            trailingSuccessRuns: 0); // 0: the note is the input under test, not the newest runs

    /// <summary>The run still records SUCCESS, so the counts read clean; the newest run's note is the only
    /// record of the loss. Half or more of the attempted databases failing bands Warning, fewer stays Healthy.</summary>
    [Fact]
    public void Classify_BandsWarning_WhenTheNewestRunLostHalfOrMoreOfItsDatabases()
    {
        Assert.Equal(CollectorHealthClassifier.Warning, ClassifyWithNote(PartialNote(9, 10)));
        Assert.Equal(CollectorHealthClassifier.Warning, ClassifyWithNote(PartialNote(5, 10)));
        Assert.Equal(CollectorHealthClassifier.Healthy, ClassifyWithNote(PartialNote(1, 10)));
        Assert.Equal(CollectorHealthClassifier.Healthy, ClassifyWithNote(PartialNote(4, 10)));
    }

    [Fact]
    public void Classify_StaysHealthy_WithNoNoteOrANoteThatIsNotAPartialFailure()
    {
        Assert.Equal(CollectorHealthClassifier.Healthy, ClassifyWithNote(null));
        Assert.Equal(CollectorHealthClassifier.Healthy, ClassifyWithNote(""));
        Assert.Equal(CollectorHealthClassifier.Healthy, ClassifyWithNote("enumeration returned 0 item(s)"));
    }

    /// <summary>The note is read only where the ladder would otherwise say Healthy: a louder band keeps its word.</summary>
    [Fact]
    public void Classify_ANoteDoesNotChangeAFailingOrStaleBand()
    {
        var stale = (CollectorHealthClassifier.StaleThresholdHours(5) + CollectorHealthClassifier.FailingThresholdHours(5)) / 2;
        Assert.Equal(CollectorHealthClassifier.Stale, ClassifyWithNote(null, hoursSinceLastSuccess: stale));
        Assert.Equal(CollectorHealthClassifier.Stale, ClassifyWithNote(PartialNote(9, 10), hoursSinceLastSuccess: stale));

        Assert.Equal(CollectorHealthClassifier.Failing, ClassifyWithNote(null, hoursSinceLastSuccess: 500));
        Assert.Equal(CollectorHealthClassifier.Failing, ClassifyWithNote(PartialNote(9, 10), hoursSinceLastSuccess: 500));
    }

    /// <summary>The reader finds what the writer writes - through the driver's own composer, on its own and
    /// merged into a longer note - and refuses text that is not the sentence.</summary>
    [Fact]
    public void PartialDatabaseFailureNote_TryParse_ReadsWhatTheWriterWrites()
    {
        Assert.True(PartialDatabaseFailureNote.TryParse(PartialNote(9, 10), out var failed, out var total));
        Assert.Equal((9, 10), (failed, total));

        var composed = EnumeratedCollectorDriver.BuildPartialFailureNote(3, 7, new[] { "a", "b", "c" }, "boom");
        Assert.NotNull(composed);
        Assert.True(PartialDatabaseFailureNote.TryParse(composed, out failed, out total));
        Assert.Equal((3, 7), (failed, total));

        var merged = EnumeratedCollectorDriver.MergeNotes("probe failed for 2 database(s)", composed);
        Assert.True(PartialDatabaseFailureNote.TryParse(merged, out failed, out total));
        Assert.Equal((3, 7), (failed, total));

        Assert.False(PartialDatabaseFailureNote.TryParse(null, out _, out _));
        Assert.False(PartialDatabaseFailureNote.TryParse("", out _, out _));
        Assert.False(PartialDatabaseFailureNote.TryParse($" of 10 {PartialDatabaseFailureNote.Marker}", out _, out _));
        Assert.False(PartialDatabaseFailureNote.TryParse($"9 of {PartialDatabaseFailureNote.Marker}", out _, out _));
        Assert.False(PartialDatabaseFailureNote.TryParse(PartialDatabaseFailureNote.Marker, out _, out _));
        Assert.False(PartialDatabaseFailureNote.TryParse($"9 of 10{PartialDatabaseFailureNote.Marker}", out _, out _));
        Assert.Equal(EnumeratedCollectorDriver.PartialDatabaseFailureNoteFormat, PartialDatabaseFailureNote.Format);
    }

    /// <summary>
    /// Through each banding row, the way the tests above do: the newest run's partial-failure note bands
    /// Warning, and an older run's note (still shown as the last note) does not once the newest run is clean.
    /// </summary>
    [Fact]
    public void EveryBandingRow_BandsWarning_OnTheNewestRunsNote_AndNotOnAnOlderOne()
    {
        var note = PartialNote(9, 10);
        var recent = DateTime.UtcNow.AddMinutes(-2);

        var viewerLost = new CollectorHealthRow { CollectorName = "wait_stats", TotalRuns = 12, SuccessCount = 12, LastSuccessTime = recent, LastRunTime = recent, LastNote = note, NoteCount = 1, LatestRunNote = note };
        var viewerClean = new CollectorHealthRow { CollectorName = "wait_stats", TotalRuns = 12, SuccessCount = 12, LastSuccessTime = recent, LastRunTime = recent, LastNote = note, NoteCount = 1, LatestRunNote = null };
        Assert.Equal("WARNING", viewerLost.HealthStatus);
        Assert.Equal("HEALTHY", viewerClean.HealthStatus);

        var serviceLost = new CollectorHealth { CollectorName = "wait_stats", TotalRuns = 12, SuccessCount = 12, LastSuccessTime = recent, LastRunTime = recent, LastNote = note, NoteCount = 1, LatestRunNote = note };
        var serviceClean = new CollectorHealth { CollectorName = "wait_stats", TotalRuns = 12, SuccessCount = 12, LastSuccessTime = recent, LastRunTime = recent, LastNote = note, NoteCount = 1, LatestRunNote = null };
        Assert.Equal("WARNING", serviceLost.HealthStatus);
        Assert.Equal("HEALTHY", serviceClean.HealthStatus);
    }

    /// <summary>Every read that builds a banding row selects the newest run's note, at the ordinal its mapper
    /// reads (the per-server reads from the newest-run lookup, #4955, the status gate on the row it returns);
    /// the viewer's fleet read gets it from plain aggregates (no window function), and the sentence its
    /// LIKE looks for is the one the writer writes.</summary>
    [Fact]
    public void EveryDarlingHealthRead_ProjectsTheNewestRunsNote()
    {
        Assert.Contains("CASE WHEN newest.status = 'SUCCESS' THEN newest.error_message END AS latest_run_note", DarlingDataReader.CollectionHealthSql, StringComparison.Ordinal);
        Assert.Contains("CASE WHEN newest.status = 'SUCCESS' THEN newest.error_message END AS latest_run_note", ViewerDataService.CollectionHealthSql, StringComparison.Ordinal);
        Assert.Contains($"'%{PartialDatabaseFailureNote.Marker}%'", CollectionHealthRollupSupport.PartialFailureNoteMatchSql, StringComparison.Ordinal);
        Assert.Contains(PartialDatabaseFailureNote.Marker, PartialDatabaseFailureNote.Format, StringComparison.Ordinal);
    }

    /// <summary>#12153: a zero-row collector whose runs all left notes gets its own finding when the newest run never asked its source,
    /// and the flag changes nothing on a row that stored rows, was refused or faulted.</summary>
    [Fact]
    public void TheNewestRunDidNotLookFlagChangesOnlyTheNotedZeroFinding()
    {
        var noted = CollectorHealthClassifier.FormatOutputFinding(0, 12, false, 12, 0, true);
        var notedDidNotLook = CollectorHealthClassifier.FormatOutputFinding(0, 12, false, 12, 0, true, newestRunDidNotLook: true);
        Assert.NotEmpty(notedDidNotLook);
        Assert.NotEqual(noted, notedDidNotLook);

        Assert.Equal(
            CollectorHealthClassifier.FormatOutputFinding(0, 12, true, 12, 0, true),
            CollectorHealthClassifier.FormatOutputFinding(0, 12, true, 12, 0, true, newestRunDidNotLook: true));
        Assert.Equal(
            CollectorHealthClassifier.FormatOutputFinding(0, 12, false, 12, 3, true),
            CollectorHealthClassifier.FormatOutputFinding(0, 12, false, 12, 3, true, newestRunDidNotLook: true));
        Assert.Equal(
            CollectorHealthClassifier.FormatOutputFinding(0, 12, false, 12, 0, true, bandedNoPermissions: true),
            CollectorHealthClassifier.FormatOutputFinding(0, 12, false, 12, 0, true, bandedNoPermissions: true, newestRunDidNotLook: true));
        Assert.Equal(string.Empty, CollectorHealthClassifier.FormatOutputFinding(5, 12, false, 12, 0, true, newestRunDidNotLook: true));
    }
}
