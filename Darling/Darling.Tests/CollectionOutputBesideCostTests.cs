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
using System.Reflection;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3017 item 3: <c>get_collection_health</c> reported what a collector SPENT and never what it BOUGHT.
///
/// <para><b>Every statistic on a collector row described cost</b> — <c>total_runs</c>,
/// <c>avg_duration_ms</c>, <c>p95_duration_ms</c>, <c>max_duration_ms</c>, and the sweep-pressure roll-up
/// built from them. The rows figure lived on <c>get_collector_cost</c> instead, a different tool over a
/// different series, so correlating spend against output was a join a reader had to know to make.</para>
///
/// <para><b>Measured.</b> <c>pg_deadlocks</c> was the single most expensive collector on a managed store —
/// 49,258,335 ms over 79,333 runs in seven days, about 13.7 h/week — and stored zero rows.</para>
///
/// <para><b>And that zero was CORRECT, which is the whole difficulty.</b> The reader was working on all 50
/// targets and there were no deadlocks to find. Zero rows is the correct resting state for a collector that
/// stores a row only when an event occurs, so a verdict keyed on cost-plus-zero-rows fires on the healthy
/// quiet install rather than the blind one — the cry-wolf failure <c>target_has_user_databases</c> (#1852)
/// exists to prevent. Telling the two apart needs a third term, and #3010's
/// <see cref="CollectorHealth.DeniedSinceLastSuccess"/> is it: zero output WITH a current denial is a
/// collector that could not read, where zero output alone is one that read and found nothing.</para>
///
/// <para>So what shipped is a fact beside the cost and not a band, on the shape #3027's
/// <c>deadlock_coverage</c> established one level up: numbers, a denominator, a named cause, and a sentence
/// that names both windows and disclaims the one it did not measure.</para>
/// </summary>
public sealed class CollectionOutputBesideCostTests
{
    /* The measured pg_deadlocks counts, so every row below is the shape this issue was filed on rather
       than a convenient invention. Runs and cost from #3017; the success/denial split from #3010's own
       fixture, which is the same collector over the same window. */
    private const long MeasuredRuns = 79_333;
    private const long MeasuredSuccesses = 63_448;
    private const long MeasuredDenials = 15_885;

    private static CollectorHealth Row(
        long rowsStored,
        long runsWithRows,
        bool denialIsNewest,
        long noteCount = 0) => new()
    {
        CollectorName = "pg_deadlocks",
        TotalRuns = MeasuredRuns,
        SuccessCount = MeasuredSuccesses,
        ErrorCount = 0,
        PermissionDeniedCount = MeasuredDenials,
        RowsStored = rowsStored,
        RunsWithRows = runsWithRows,
        /* The ONLY thing that differs between the "could not read" and "read and found nothing" rows: which
           side of the last success the newest denial falls on. Same counts, same cost, same band. */
        LastDeniedTime = denialIsNewest ? DateTime.UtcNow.AddMinutes(-1) : DateTime.UtcNow.AddDays(-6),
        LastSuccessTime = denialIsNewest ? DateTime.UtcNow.AddMinutes(-30) : DateTime.UtcNow.AddMinutes(-1),
        LastRunTime = DateTime.UtcNow.AddMinutes(-1),
        AvgDurationMs = 620.9,
        P95DurationMs = 1_400,
        MaxDurationMs = 9_100,
        /* note_count is COUNT(error_message) over SUCCESS runs and last_note is the newest of
           them, ordered notes-first, so a positive count always has a note to point at. Kept
           consistent here rather than set independently, because a row with a count and no note
           is a state the read cannot produce.

           The bound below is the TOTAL run count, not the success count, because note_count above
           success_count is producible: success_count also excludes legacy abandoned-by-note rows
           (AbandonedByNotePredicateSql), which carry a non-null error_message on a SUCCESS status
           and so are counted by note_count. That those rows have aged out of retention makes the
           tighter bound true of today's data, not structurally true - and a fixture guard that
           encodes a retention artefact rejects a row production can emit. note_count <= total_runs
           is the invariant FormatOutputFinding actually rests on: both come from one GROUP BY. */
        NoteCount = noteCount <= MeasuredRuns
            ? noteCount
            : throw new ArgumentOutOfRangeException(
                nameof(noteCount),
                noteCount,
                $"note_count cannot exceed the {MeasuredRuns} runs in the window."),
        LastNote = noteCount > 0 ? "enumeration yielded 0 items - nothing to collect this cycle" : null,
    };

    /// <summary>
    /// THE REQUIREMENT: all three readings must be separable from ONE row, without a second tool call.
    /// Expensive and productive, expensive and correctly empty, expensive and blind.
    /// </summary>
    [Fact]
    public void TheThreeReadings_AreSeparableFromOneRow()
    {
        var productive = Row(rowsStored: 41_622, runsWithRows: 19_004, denialIsNewest: false);
        var correctlyEmpty = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: false);
        var blind = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: true);

        /* Expensive and PRODUCTIVE: the numbers say it and no sentence fires. A note on the healthy case is
           how a signal teaches people to ignore it. */
        Assert.Null(productive.OutputFinding);
        Assert.True(productive.ProductiveRunPercent > 0);

        /* Expensive and CORRECTLY EMPTY: read, found nothing, needs no action - and says so, rather than
           implying a fault. It must NOT send anyone after a grant. */
        Assert.NotNull(correctlyEmpty.OutputFinding);
        Assert.Contains("read and found nothing", correctlyEmpty.OutputFinding, StringComparison.Ordinal);
        Assert.Contains("correct resting state", correctlyEmpty.OutputFinding, StringComparison.Ordinal);
        Assert.DoesNotContain("grant", correctlyEmpty.OutputFinding, StringComparison.Ordinal);

        /* Expensive and BLIND: the spend bought nothing because nothing could be read. This one IS a grant,
           and the assertion above is its positive control - the same DoesNotContain form over the same
           token on the row that demonstrably carries it, so a check passing by matching nothing cannot
           hide in the pair. */
        Assert.NotNull(blind.OutputFinding);
        Assert.Contains("grant", blind.OutputFinding, StringComparison.Ordinal);
        Assert.Contains("refused NOW", blind.OutputFinding, StringComparison.Ordinal);
        Assert.DoesNotContain("read and found nothing", blind.OutputFinding, StringComparison.Ordinal);

        /* And the two zero rows really are the SAME spend with the SAME output. Only the third term differs,
           which is the entire point of having waited for #3010. */
        Assert.Equal(correctlyEmpty.RowsStored, blind.RowsStored);
        Assert.Equal(correctlyEmpty.TotalRuns, blind.TotalRuns);
        Assert.NotEqual(correctlyEmpty.DeniedSinceLastSuccess, blind.DeniedSinceLastSuccess);
    }

    /// <summary>
    /// A DELIBERATE zero and a BROKEN zero must be distinguishable, and the fourth term is what does it
    /// (#3160). Both rows here are the same collector with the same spend and the same zero output; the ONLY
    /// input that differs is how many runs recorded a note about what they found.
    ///
    /// <para><b>Same collector on both rows on purpose.</b> The note mechanism is keyed on the row's counts
    /// and never on the collector's NAME, and driving both readings out of one name is the assertion that
    /// the note branch consults no list. #3754 did add a name set beside it — the closed set of EVENT
    /// collectors the resting-state sentence is offered to — but with the opposite polarity from the list
    /// #2511 refuses: that one named the periodic collectors to withhold the sentence from and went stale
    /// in the direction that makes it pass; this one names the collectors to offer it to, so an omission
    /// fails loud (the non-reassuring sentence) rather than silent. <c>pg_deadlocks</c> is on it, which is
    /// why the unnoted row below still keeps the category reading; <c>SwallowedItemFailureTests</c> pins
    /// the set against the catalog and the snapshot branch for a collector that is not on it.</para>
    ///
    /// <para>The measured subject was <c>query_store</c>, which is not an event collector and stored zero
    /// rows on 11,728 consecutive runs on a read-replica fleet, every one carrying an empty-enumeration
    /// note. It got the event-collector sentence anyway — the right conclusion from a rationale that does
    /// not hold, and the same sentence a <c>query_store</c> that had genuinely stopped would have got.</para>
    /// </summary>
    [Fact]
    public void TheNotedZero_DefersToTheNote_AndTheUnnotedZeroKeepsTheCategoryReading()
    {
        var noted = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: false, noteCount: MeasuredSuccesses);
        var unnoted = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: false, noteCount: 0);

        Assert.NotNull(noted.OutputFinding);
        Assert.NotNull(unnoted.OutputFinding);

        /* The NOTED row must not assert the category. Both halves are named, because "needs no action" is
           the clause that reads as reassurance over a collector that has actually stopped. */
        Assert.DoesNotContain("correct resting state", noted.OutputFinding, StringComparison.Ordinal);
        Assert.DoesNotContain("needs no action", noted.OutputFinding, StringComparison.Ordinal);

        /* It defers instead: how many runs said something, and where to read what they said. */
        Assert.Contains("last_note", noted.OutputFinding, StringComparison.Ordinal);
        Assert.Contains("note_count", noted.OutputFinding, StringComparison.Ordinal);

        /* The UNNOTED row is the positive control for the two DoesNotContain assertions above - the same
           tokens over a row that demonstrably carries them, so a check passing by matching nothing cannot
           hide in the pair. */
        Assert.Contains("correct resting state", unnoted.OutputFinding, StringComparison.Ordinal);
        Assert.Contains("needs no action", unnoted.OutputFinding, StringComparison.Ordinal);

        /* And that reading now states the precondition it rests on instead of asserting a category. */
        Assert.Contains("No run recorded a note", unnoted.OutputFinding, StringComparison.Ordinal);

        /* Neither is the denial reading, and both still report the spend and the zero. */
        foreach (var finding in new[] { noted.OutputFinding, unnoted.OutputFinding })
        {
            Assert.DoesNotContain("grant", finding, StringComparison.Ordinal);
            Assert.Contains("Stored 0 rows", finding, StringComparison.Ordinal);
        }

        /* Same spend, same output, one differing term - the shape this suite already uses for the third. */
        Assert.Equal(noted.RowsStored, unnoted.RowsStored);
        Assert.Equal(noted.TotalRuns, unnoted.TotalRuns);
        Assert.NotEqual(noted.NoteCount, unnoted.NoteCount);
    }

    /// <summary>
    /// The finding's signature read off the TYPE rather than asserted over a hand-written list, so a
    /// NINTH parameter reports itself here instead of passing unnoticed — the discipline
    /// <see cref="TheBandingSignature_TakesNoOutputAndNoDenialCurrency"/> applies to the band, one method
    /// over. Six since #3754: the faulted-run count (a RUN-CLASS count, like the note count beside it) and
    /// the event-collector bool, which is computed by the caller from the name on
    /// <see cref="CollectorHealthClassifier.IsEventCollector"/>'s own name-list pattern precisely so that
    /// this method still takes no string.
    ///
    /// <para><b>The load-bearing half is that none of it is a string.</b> The note's prose has exactly one
    /// home, <see cref="CollectorHealthClassifier.FormatCollectionNote"/>. A finding that took the note TEXT
    /// would be a second copy of a sentence whose whole value is being accurate about one server's answer,
    /// and the copy that drifts is never the one being read. Taking the COUNT and pointing at the field is
    /// what keeps that single copy, so the absence of a string parameter is the property, not an
    /// accident.</para>
    /// </summary>
    [Fact]
    public void TheFindingSignature_TakesTheNoteCount_AndNoNoteText()
    {
        var parameters = typeof(CollectorHealthClassifier)
            .GetMethod(
                nameof(CollectorHealthClassifier.FormatOutputFinding),
                BindingFlags.Public | BindingFlags.Static)!
            .GetParameters();

        /* The precondition, named so a signature change reports itself rather than turning the assertions
           below into a vacuous pass over a list that no longer means what this test thinks. */
        /* #5644: the zero-is-normal bool joined the event bool, computed from a name list the same way. */
        /* #6177: the NO_PERMISSIONS-band bool joined them. The caller reduces the band word to a bool, so it is
           a run-class fact like the others: no string, no note text, nothing that changes from run to run. */
        /* #12153: the newest-run-did-not-look bool joined them, reduced from the newest run's note by the caller, so
           it is a bool too and the method still takes no note text. */
        Assert.Equal(9, parameters.Length);

        Assert.Equal(
            new[] { "rowsStored", "totalRuns", "deniedSinceLastSuccess", "noteCount", "faultedRuns", "isEventCollector", "isZeroNormal", "bandedNoPermissions", "newestRunDidNotLook" },
            parameters.Select(p => p.Name!).ToArray());

        Assert.DoesNotContain(parameters, p => p.ParameterType == typeof(string));
    }

    /// <summary>
    /// NOT A BAND, asserted in both directions the issue was explicit about.
    ///
    /// <para>Output cannot move the band: the productive row, the correctly-empty row and the blind row all
    /// carry the same verdict. That is the #1852 discipline — a legitimately empty collector stays HEALTHY —
    /// and it is what stops this instrument firing on the quiet install.</para>
    /// </summary>
    [Fact]
    public void TheBandIsIdentical_AcrossAllThreeReadings()
    {
        var productive = Row(rowsStored: 41_622, runsWithRows: 19_004, denialIsNewest: false);
        var correctlyEmpty = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: false);
        var blind = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: true);

        Assert.Equal(CollectorHealthClassifier.Healthy, productive.HealthStatus);
        Assert.Equal(CollectorHealthClassifier.Healthy, correctlyEmpty.HealthStatus);
        Assert.Equal(CollectorHealthClassifier.Healthy, blind.HealthStatus);

        /* The counterfactual, so the three above are not merely three copies of a row that can only ever
           band HEALTHY: the SAME output figures with a stale success clock still band on the clock. */
        var stale = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: false);
        stale.LastSuccessTime = DateTime.UtcNow.AddDays(-5);
        stale.LastRunTime = DateTime.UtcNow.AddDays(-5);
        Assert.NotEqual(CollectorHealthClassifier.Healthy, stale.HealthStatus);
    }

    /// <summary>
    /// And the direction the equality above cannot reach on its own: <c>denied_since_last_success</c> must
    /// not have become a BAND input on the way to being read here.
    ///
    /// <para><see cref="CollectorHealthClassifier.DeniedSinceLastSuccess"/>'s own doc comment is explicit
    /// that it reports and does not band, and <c>LastErrorCurrencyTests</c> pins that the band does not read
    /// the predicate. #3017 consumes the predicate for the first time, so the risk it introduces is exactly
    /// that consumption leaking into the banding chain. This reads
    /// <see cref="CollectorHealthClassifier.Classify"/>'s parameter list off the TYPE rather than asserting
    /// over a hand-written list of what it takes today, so a NINTH parameter — an output count, a denial
    /// flag, anything — fails here instead of passing unnoticed.</para>
    /// </summary>
    [Fact]
    public void TheBandingSignature_TakesNoOutputAndNoDenialCurrency()
    {
        var parameters = typeof(CollectorHealthClassifier)
            .GetMethod(nameof(CollectorHealthClassifier.Classify), BindingFlags.Public | BindingFlags.Static)!
            .GetParameters()
            .Select(p => p.Name!)
            .ToArray();

        /* The precondition, named so a signature change reports itself instead of turning the assertions
           below into a vacuous pass over a list that no longer means what this test thinks. 10 after #3240
           added extensionMissingCount (a RUN-CLASS count like the two beside it, not an output or
           denial-currency term, which is what this pin refuses); #4000 then removed isOnLoad, netting 9 -
           an on-load collector is no longer a distinct input to the ladder, only a distinct CADENCE the
           caller resolves (to CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes) before calling
           in, so the ladder itself needs one fewer parameter to describe it. #4748 then appended latestRunNote - the newest run's own partial-failure
           note, a text input that is neither an output count nor denial currency - netting 10; #5646 then appended trailingSuccessRuns - how many of the newest runs in a row
           succeeded, a run outcome like the counts beside it - netting 11. */
        Assert.Equal(11, parameters.Length);

        Assert.Equal(
            new[]
            {
                "totalRuns", "successCount", "errorCount", "permissionDeniedCount", "extensionMissingCount",
                "abandonedCount", "hoursSinceLastSuccess", "hoursSinceLastRun", "frequencyMinutes", "latestRunNote", "trailingSuccessRuns",
            },
            parameters);

        /* And the same statement by shape rather than by the exact list, so a RENAME that smuggles one in
           still fails: nothing the band takes may be about rows, output, or denial currency. */
        Assert.DoesNotContain(parameters, p => p.Contains("rows", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(parameters, p => p.Contains("output", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(parameters, p => p.Contains("denied", StringComparison.OrdinalIgnoreCase)
                                            && p.Contains("since", StringComparison.OrdinalIgnoreCase));
    }


    /// <summary>
    /// The read has to project both columns, or <see cref="CollectorHealth.RowsStored"/> defaults to 0 and
    /// the whole instrument silently becomes "every collector stored nothing" — alarming, wrong, compiling.
    /// </summary>
    [Fact]
    public void TheHealthRead_ProjectsBothOutputColumns_OverItsOwnWindow()
    {
        var sql = DarlingDataReader.CollectionHealthSql;

        Assert.Contains("AS rows_stored", sql, StringComparison.Ordinal);
        Assert.Contains("AS runs_with_rows", sql, StringComparison.Ordinal);

        /* COALESCE, so a zero is unambiguous at the STORE. Without it a collector whose every rows_collected
           is NULL returns NULL, which a reader has to guess between "not measured" and "stored nothing" -
           and the whole point of the column is that the second becomes a fact rather than an absence. */
        Assert.Contains("COALESCE(SUM(rows_collected), 0) AS rows_stored", sql, StringComparison.Ordinal);

        /* The denominator's partner, off the same rows_collected > 0 test get_pg_blocking already reports
           captures_with_blocking from. */
        Assert.Contains(
            "SUM(CASE WHEN rows_collected > 0 THEN 1 ELSE 0 END) AS runs_with_rows",
            sql,
            StringComparison.Ordinal);

        /* Both come from THIS query's window, not a second parameter: the read is bounded by $2 alone, so
           cost and output on a row cannot describe different runs. The sibling assertion is the positive
           control - the same Contains form over the bound this read demonstrably carries. */
        Assert.Contains("collection_time >= $2", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("$3", sql, StringComparison.Ordinal);
    }









}
