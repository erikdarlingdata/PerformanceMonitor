/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Lite's half of #3017 item 3. The defect was measured on a Darling fleet, but the SHAPE is Lite's too:
/// the same <c>get_collection_health</c> tool name, the same per-collector row whose every statistic
/// described what the collector SPENT, and the same rows figure absent from it.
///
/// <para><b>Parity matters here for a specific reason rather than as a habit.</b> Both SKUs' health reads
/// are consumed POSITIONALLY, and #3017 appends two columns to that result set — so a column landing on one
/// side alone does not merely omit a field, it re-maps every column after it on the side that was not
/// edited. #3006 had to land its three fields on both SKUs with a suite per side for exactly this reason,
/// and this repo's recurring failure is the parity change that arrives on one surface.</para>
///
/// <para>The cross-SKU ordinal comparison itself lives in <c>Darling.Tests</c>, which is the side that can
/// reference one SQL const directly and read the other's source: <c>Lite.Tests</c> has no reference to any
/// Darling project. What lives here is Lite's own behaviour and Lite's own wiring.</para>
/// </summary>
public sealed class CollectionOutputBesideCostTests
{
    /* Named to mirror the Darling twin, which these fixtures are meant to match line-for-line. */
    private const long MeasuredRuns = 79_333;
    private const long MeasuredSuccesses = 63_448;
    private const long MeasuredDenials = 15_885;

    /* #3010's own Lite fixture counts, so this row is the same shape its sibling suite already pins. */
    private static CollectorHealthRow Row(
        long rowsStored,
        long runsWithRows,
        bool denialIsNewest,
        long noteCount = 0) => new()
    {
        CollectorName = "deadlocks",
        TotalRuns = MeasuredRuns,
        SuccessCount = MeasuredSuccesses,
        ErrorCount = 0,
        PermissionDeniedCount = MeasuredDenials,
        RowsStored = rowsStored,
        RunsWithRows = runsWithRows,
        /* The ONLY difference between "could not read" and "read and found nothing": which side of the last
           success the newest denial falls on. Same counts, same cost, same band. */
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
    /// The three readings, separable from ONE row: expensive and productive, expensive and correctly empty,
    /// expensive and blind. Zero rows is the correct resting state for <c>deadlocks</c> on a well-behaved
    /// SQL Server, which is why the empty row must read as needing no action.
    /// </summary>
    [Fact]
    public void TheThreeReadings_AreSeparableFromOneRow()
    {
        var productive = Row(rowsStored: 41_622, runsWithRows: 19_004, denialIsNewest: false);
        var correctlyEmpty = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: false);
        var blind = Row(rowsStored: 0, runsWithRows: 0, denialIsNewest: true);

        Assert.Null(productive.OutputFinding);
        Assert.True(productive.ProductiveRunPercent > 0);

        Assert.NotNull(correctlyEmpty.OutputFinding);
        Assert.Contains("read and found nothing", correctlyEmpty.OutputFinding, StringComparison.Ordinal);
        Assert.Contains("correct resting state", correctlyEmpty.OutputFinding, StringComparison.Ordinal);
        /* Must NOT send anyone after a grant. The Contains below is this negative's positive control: the
           same token, the same comparison, on the row that demonstrably carries it. */
        Assert.DoesNotContain("grant", correctlyEmpty.OutputFinding, StringComparison.Ordinal);

        Assert.NotNull(blind.OutputFinding);
        Assert.Contains("grant", blind.OutputFinding, StringComparison.Ordinal);
        Assert.Contains("refused NOW", blind.OutputFinding, StringComparison.Ordinal);

        /* Same spend, same output, opposite readings - the third term is the entire difference. */
        Assert.Equal(correctlyEmpty.RowsStored, blind.RowsStored);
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
    /// fails loud (the non-reassuring sentence) rather than silent. <c>deadlocks</c> is on it, which is why
    /// the unnoted row below still keeps the category reading; <c>SwallowedItemFailureTests</c> pins the
    /// set against the catalog and the snapshot branch for a collector that is not on it.</para>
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
    /// NOT A BAND. All three readings carry one verdict, and the staleness counterfactual proves that is a
    /// statement about the output figures rather than a row which could only ever band HEALTHY.
    /// </summary>
    [Fact]
    public void TheBandIsIdentical_AcrossAllThreeReadings()
    {
        Assert.Equal(CollectorHealthClassifier.Healthy, Row(41_622, 19_004, false).HealthStatus);
        Assert.Equal(CollectorHealthClassifier.Healthy, Row(0, 0, false).HealthStatus);
        Assert.Equal(CollectorHealthClassifier.Healthy, Row(0, 0, true).HealthStatus);

        var stale = Row(0, 0, false);
        stale.LastSuccessTime = DateTime.UtcNow.AddDays(-5);
        stale.LastRunTime = DateTime.UtcNow.AddDays(-5);
        Assert.NotEqual(CollectorHealthClassifier.Healthy, stale.HealthStatus);
    }



}
