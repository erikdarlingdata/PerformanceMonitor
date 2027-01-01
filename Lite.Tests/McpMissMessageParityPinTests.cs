/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The miss SENTENCES the two SKUs share, pinned against both source trees.
///
/// <para>#2485 had two halves. One was reads that could not say which kind of nothing they had found; the
/// other was three tools that answered the same question differently depending on which SKU the client was
/// pointed at. The first half is fixable in one place per tool. The second is not: every shared sentence
/// lives twice, once per SKU, and nothing stops one copy being reworded on its own — which is how the
/// divergence this issue exists to close got there in the first place.</para>
///
/// <para>So the sentences are pinned as SOURCE, in both trees at once. A fragment listed here must appear in
/// <c>Lite/Mcp</c> AND in <c>Darling/PerformanceMonitor.Darling.Service/Mcp</c>; reword one copy and this
/// fails naming the tree that no longer has it. Fragments are chosen to sit BETWEEN interpolation holes, so
/// they are the literal bytes both SKUs emit rather than an approximation of them.</para>
///
/// <para>This is a per-change pin, not a survey: it holds the sentences this repo has deliberately made
/// shared, and each change that adds one is expected to add it here. It does not claim to enumerate every
/// message either server can produce, and a naive extension that tried to would pass vacuously the day
/// somebody added an unshared one.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class McpMissMessageParityPinTests
{
    private const string LiteMcpDir = "Lite/Mcp";
    private const string DarlingMcpDir = "Darling/PerformanceMonitor.Darling.Service/Mcp";

    /// <summary>
    /// Sentence fragments that must read identically on both SKUs. Each sits between interpolation holes, so
    /// what is compared is the literal text a caller receives.
    /// </summary>
    public static TheoryData<string> SharedMissFragments() => new()
    {
        /* get_wait_types */
        "This server has collected wait stats before, so this window was quiet: widen hours_back to find the most recent samples.",
        "Delta wait stats need a SECOND collection cycle before the first row exists, so on a newly added server this clears itself; otherwise check that collection is running and that the server is enabled.",

        /* #4966: the covered-window variants of the quiet and all-clear CLAIMS, byte-identical on both SKUs. Each sits after
           the message's own factual first sentence, which is kept on a cut window too. The cut-window claims are two
           constants in Common (McpHelpers.CutWindowNothingMessage and CutWindowNothingReadMessage), pinned below. */
        "The blocking collectors have run successfully for this server, so there was no blocking or deadlock in this window.",
        "this is the all-clear for this read.",
        "A server that is up and idle looks exactly like this, and so does a database_name filter matching nothing collected.",
        "This says nothing about the window as a whole: the filters were applied, so unfiltered runs may well exist.",

        /* get_memory_clerks */
        "This read returns the LATEST snapshot rather than a window, so an empty result is never a quiet period: a live SQL Server always has memory clerks.",

        /* get_mute_rules */
        "No mute rules are configured for this store, so no mute rule holds back an alert. An alert type can still be switched off, which also leaves the alert history quiet: see get_alert_settings.",
        "disabled or expired, so no mute rule holds back an alert now. An alert type can still be switched off: see get_alert_settings. Pass enabled_only=false to list them: this is a lapsed mute, not an absent one.",

        /* compare_analysis */
        "in EITHER window, so there is nothing to compare: this is NOT a report that nothing changed.",
        "The BASELINE window produced no facts at all, so every fact below counts as a new issue only because there was nothing to compare it against.",
        "The COMPARISON window produced no facts at all, so every fact below counts as a resolved issue only because there is nothing in the recent window to compare against.",

        /* The analysis family's coverage caveats (#3538 A2). The NUMBERS in them come from
           WindowCoverage.Describe(), shared by construction; what lives twice is the sentence each tool
           body wraps around them, and that is what would drift — one SKU telling a caller its rates are
           per observed time while the other said nothing. analyze_server (findings and the scoped
           all-clear), get_analysis_facts (the partial caveat and the unobserved miss), compare_analysis
           (either side partly collected, and the closing warning). */
        "Rates and fractions below are per observed time, so they are not deflated by the gap, but the unobserved stretch could have held anything, and nothing here speaks for it. Check get_collection_health for why collection stopped.",
        "of this window the collector observed: a PARTIAL reading, not a full all-clear. ",
        ". The unobserved stretch could have held anything, and nothing here speaks for it; check get_collection_health for why collection stopped.",
        "Every fraction-of-period and per-hour value below is per OBSERVED time (period_duration_ms × coverage_fraction, or observed_hours), not per nominal window; the COLLECTION_GAP fact carries the hole.",
        ", so no windowed fact (wait fractions, blocking or deadlock rates) exists to show.",
        "{CountText.Plural(facts.Count, \"point-in-time fact\")} (configuration and current state) could still be read; audit_config reports those.",
        "The BASELINE window was only partly collected: ",
        "The COMPARISON window was only partly collected: ",
        ". Its rates are per observed time, and its windowed facts are absent where nothing was observed.",
        "A side that was not fully observed cannot be read as the whole period: a wait that is absent because the collector was down is not a wait that resolved. Confirm coverage (get_collection_log, get_collection_health) before reading worse/better/new_issues/resolved_issues as change.",

        /* The analysis family's collection caveats (#3691). The SENTENCE comes from CollectionCaveats.Describe(),
           shared by construction; what lives twice is the label each tool body puts in front of it and the
           description sentence that promises the field — analyze_server (three envelopes) and
           get_analysis_facts (three envelopes), both SKUs. */
        " COLLECTION CAVEAT: ",
        "the payload carries collection_caveats (families_failed, families_total, entries[{family, read, outcome, message}]) and the status prose says so; the field is absent on a clean pass, and an empty result over unread families is not an all-clear. The empty envelope also states fact_count (facts the scorer saw) and facts_scored (those graded above zero), so scored-but-nothing-fired is told apart from no-fact-emitted.",
        "the payload carries collection_caveats (families_failed, families_total, entries[{family, read, outcome, message}]) and the caveat says so; the field is absent on a clean read, and a fact set missing those families is not evidence that they were quiet.",

        /* compare_analysis's verdict reading (#3538 A3). The band RULES live once, in the shared
           ComparisonBanding, and cannot drift; what lives twice is the sentence each tool body puts on the
           payload about what a verdict is, and the description that promises it. */
        "Each row is banded by how far its VALUE moved on this server's own scale (band_source says which rule; band_rules states them), not by the severity formula's slope. One window against one window cannot show that a change caused anything: a same-hour-yesterday comparison at N=1 vs N=1 is a difference, not an experiment. Count families, not rows, to count causes.",
        "What \\\"worse\\\" does NOT mean: this is one window against one window, same-hour-yesterday at N=1 vs N=1 cannot show that a change CAUSED anything (DB time on an unchanged server routinely varies severalfold day to day), and a partly collected side flags every verdict with coverage_caveat.",

        /* get_query_heatmap (#2484) — the three empty branches, one of which (a collected but IDLE
           window) no other read has. */
        "so this is NOT a report of a quiet server: there is nothing to draw. query_stats is a PERIODIC table rather than an edge table: the collector writes rows every cycle for whatever is in the plan cache, so an empty history means nobody looked. Check get_collection_health for this server.",
        "{McpHelpers.InTheLast(CountText.Plural(hours_back, \"hour\"))}, so the grid has no columns rather than no hot cells. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
        "{McpHelpers.InTheLast(CountText.Plural(hours_back, \"hour\"))}, but no capture recorded an execution: every row carried a zero execution delta, so nothing lands on the grid",
        " Delta-based collection also needs a SECOND cycle before the first non-zero row exists.",

        /* get_lock_wait_trend (#2484). The all-clear sentence is get_wait_types' own, reused deliberately:
           both reads are looking at the same PERIODIC table and the advice is identical, so two spellings
           of it would be a divergence for nothing. Only the never-collected half needs its own words,
           because "no lock contention" is the wrong thing to hear about a server nothing was stored for. */
        "No lock waits recorded for ",
        ", so this is NOT a report of a server without lock contention: nothing has been stored for it at all. ",

        /* get_daily_summary_range (#2484) — the two empty branches. The first is the one that is easy to
           get wrong: a day with ANY collection appears even when quiet, so no days at all cannot mean a
           quiet stretch. */
        ". A day with ANY collection appears here even when every signal was quiet, so this range is outside what the store holds for this server rather than a stretch of quiet days: widen days_back, or move as_of.",
        ", so the calendar is empty because nothing has been collected, not because those days were quiet. Check that the service is running and that the server is enabled for collection.",

        /* The server instructions teach each status word once per app (#2511, #14474), so both apps must say the same. */
        "- `empty`: no rows. An all-clear unless the answer names a gap.",
        "- `unavailable`: no data now, or nothing watched the range. Check collection health.",
        "- `not_collected`: not collected here. When the reason is the engine, that is permanent: nothing to enable or fix.",
        "- `precondition`: the one to act on. A setup step on the monitored server is missing, and the message gives the fix.",
        "- `error`: the read failed. Retry or report it, never read it as an all-clear.",
        "- `invalid`: the request was refused. Fix what the message names, then resend.",

        /* The confidence DEFINITION (#3538 A6). The confidence_basis STRING itself is built by the shared
           StoryConfidence.DescribeBasis and is byte-identical by construction, so it does not belong here;
           what lives twice is the tool-description sentence teaching a caller what the number is — and
           that is exactly the text that would drift into one SKU saying "evidence score" while the other
           still implied a probability. analyze_server, get_analysis_findings (the legacy-row warning) and
           get_analysis_facts (the baseline_confidence disambiguation). */
        "confidence is an EVIDENCE score, not a probability: 0.20 for the fired symptom alone, plus up to 0.48 for the share of the root fact's amplifier checks (its expected companions) that matched and up to 0.32 for the depth of the evidence chain",
        "Rank by severity for impact and by confidence for how much of the engine's own corroboration showed up; do not multiply them.",
        "Rows persisted before this definition carried a PATH-LENGTH statistic under the same name, with a lone symptom at 1.0: confidence_basis labels those rows path-shape and they must not be read as corroborated.",
        "For ANOMALY_* facts the metadata carries baseline_confidence: the baseline's own trustworthiness (tier x sample density), which the scorer multiplies into that fact's severity; it is a different quantity from a finding's confidence in analyze_server.",

        /* #3691: the facts read runs the anomaly detector on both SKUs, and the sentence teaching a caller
           that ANOMALY_* facts are on this read — with which metadata and at what cost — lives twice in the
           get_analysis_facts description. A SKU whose description dropped it would send its callers back to
           analyze_server for gate metadata the facts read now carries. */
        "The anomaly detector runs on this read too, so the ANOMALY_* facts the full pass would score are here with the gate metadata the pass scored them on (deviation_sigma against fire_threshold, baseline_samples, baseline_tier, baseline_low_quality), including the ones that fired but stayed under the finding floor; the cost is the detector's baseline reads on top of the collector's.",

        /* #3541 A9 / A13. The purged-day refusal (get_daily_summary), the filtered-miss sentences
           (get_top_queries_by_cpu under parallel_only / min_dop; get_active_queries under database_name /
           blocking_only) and the negative-span refusal all live twice; each is a sentence whose whole job is
           to say WHICH kind of nothing came back, and a SKU that reworded one alone would send its callers to
           a different next step. The negative-span refusal is built by McpHelpers.ValidateUncappedWindow and
           is shared by construction; what lives twice is the call, pinned by McpPageContractTests. */
        ". The filter was applied in SQL over the whole window, so this is the window's answer rather than a page artefact: drop parallel_only / min_dop to see the unfiltered ranking", // #7522: Lite's closing step differs (Lite keeps no plans), so only the shared part is pinned
        ". The filters were applied in SQL over the whole window, so unfiltered snapshots may well exist: drop them to see what the window holds.",

        /* #3541 A12 — the health-parser family's four-rung empty ladder, now one EmptyAsync per SKU that all
           nine reads climb. The rung sentences sit between interpolation holes (server, hours, event type,
           stamp), so what is compared is the literal text a caller receives. The dead rung keeps the
           "system_health session is started" sentence EngineCapabilityMissTests pins on both SKUs. */
        ". Events ARE being captured, so this is the healthy answer for this read rather than missing data.",
        ", so nothing happened in this window: widen hours_back to reach the most recent events.",
        ", so for this category the absence is a measurement: the engine did not record one in this window. Not a blind spot.",
        "No system_health events of ANY type have EVER been captured for ",
        ", so this is NOT an all-clear: there is nothing here to be clear about. This read is served from the collected system_health ring buffer: check that collection is running for this server and that its system_health session is started before concluding nothing happened.",

        /* #3541 A12 — get_query_store_regressions' per-percent reason (a 0 baseline has no ratio), the
           trend trio's unrated-point note, get_pvs_stats' three share reasons, and get_table_index_sizes'
           history note. Each is emitted by a helper or envelope builder that lives once per SKU. */
        " is null: no_baseline, ",
        " is 0, so the ratio has no denominator; this is NOT 0% change. Compare ",
        "{CountText.Plural(unratedCollections, \"collection\")} had no knowable rate: a rate is a collection's work divided by the seconds it accrued over, and that denominator is unknowable two ways, the collection's STORED sample interval is 0 (a restart or counter reset: the collector could not difference its two snapshots, so the zeros beside it were never measured), or the collection is rated against the PREVIOUS one and has none inside the window (the window's first collection where no interval was stored, or one landing in the same second as its predecessor). Unknowable is not 0: such a collection is left out of its point's rates rather than counted as zero, and a point that held nothing else carries null rates (",
        "pvs_size_mb was not reported by sys.dm_tran_persistent_version_store_stats in this capture, so the share is unknown, not zero.",
        "database_data_size_mb was not captured for this database, so there is no denominator: the share is unknown, not zero.",
        "database_data_size_mb is 0, so the share has no denominator: the share is unknown, not zero.",
        " rather than re-measured over a shorter span under the same name. Read growth_over_available_history_*: it spans exactly growth_window_days.",
        "the store holds a single day of snapshots for this server, so no growth is knowable yet: every growth figure is null, not 0",
    };

    [Theory]
    [MemberData(nameof(SharedMissFragments))]
    public void EverySharedMissSentence_ReadsIdenticallyOnBothSkus(string fragment)
    {
        Assert.True(
            AppearsIn(LiteMcpDir, fragment),
            $"Lite/Mcp no longer contains the shared sentence: \"{fragment}\"");

        Assert.True(
            AppearsIn(DarlingMcpDir, fragment),
            $"Darling's MCP tools no longer contain the shared sentence: \"{fragment}\"");
    }

    private static bool AppearsIn(string relativeDir, string fragment) =>
        ParitySource.EnumerateCsFiles(relativeDir)
            .Any(f => File.ReadAllText(f).Contains(fragment, StringComparison.Ordinal));
}
