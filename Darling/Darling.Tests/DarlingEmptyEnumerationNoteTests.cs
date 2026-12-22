/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #1837 (minimal core), Darling half: an enumerated collector whose enumeration query returns NO items
/// recorded a bare SUCCESS/0-rows row, indistinguishable from a healthy collector whose databases were
/// simply quiet. The status deliberately STAYS SUCCESS; the fix is a fixed, greppable message on the
/// collection_log row, carried out of the runner on <see cref="CollectorRunResult.Note"/> — the Darling
/// twin of Lite's per-run telemetry slot. Lite.Tests (<c>EmptyEnumerationNoteTests</c>) pins
/// the same contract on the same shared constant; parity is the point.
///
/// The zero-items branch needs a live SQL Server, so its wiring is pinned at source (the #1805
/// DarlingLockTimeoutYieldTests idiom). The record's carrying behavior is pinned for real.
/// </summary>
public sealed class DarlingEmptyEnumerationNoteTests
{
    [Fact]
    public void The_Message_Is_Fixed_And_Shared_With_Lite()
    {
        /* The identical literal Lite.Tests pins, asserted independently here: if either app's copy of
           this expectation is edited alone, one suite fails. The value lives once, on the shared
           EnumeratedCollectorDriver, so the runners cannot drift on what an operator greps for. */
        Assert.Equal(
            "enumeration yielded 0 items - nothing to collect this cycle",
            EnumeratedCollectorDriver.EmptyEnumerationMessage);
    }

    [Fact]
    public void An_Ordinary_Run_Result_Carries_No_Note()
    {
        /* The default keeps every other collector's row exactly as it was — message column null. */
        Assert.Null(new CollectorRunResult(12, 34, 56, CollectorContext.NoMeasurements).Note);
    }

    [Fact]
    public void A_Run_Result_Round_Trips_The_Note()
    {
        var result = new CollectorRunResult(0, 5, 0, CollectorContext.NoMeasurements, EnumeratedCollectorDriver.EmptyEnumerationMessage);

        Assert.Equal(EnumeratedCollectorDriver.EmptyEnumerationMessage, result.Note);
        Assert.Equal(0, result.Rows);
    }

    /* ── #1837 health visibility: the note gets its own column, and it is NOT an error ── */

    [Fact]
    public void The_Per_Server_Health_Read_Projects_The_Columns_Its_Mapper_Reads_And_The_Fleet_Read_Projects_No_Message()
    {
        /* The per-server read is the one statement that feeds the viewer's mapper (MapHealthRow), ordinal for ordinal: a column
           added to the mapper alone would make the read throw on the new ordinal at runtime, a defect no per-SQL test would
           catch, because each SQL string is individually valid. The fleet-cumulative statement that once shared the mapper was
           removed (#4999); the status bar and the Overview cards read the by-server fleet statement through a mapper of their own. */
        var source = ReadRepoFile(Path.Combine("Darling", "PerformanceMonitor.Darling.Viewer", "ViewerDataService.CollectionHealth.cs"));

        var perServer = ViewerDataService.CollectionHealthSql;
        var fleet = ViewerDataService.FleetCollectionHealthByServerSql;
        foreach (var column in new[] { "AS last_note", "AS note_count", "AS has_user_databases" })
        {
            Assert.Contains(column, perServer);
        }

        Assert.Contains("LastNote = reader.IsDBNull(11)", source);
        Assert.Contains("NoteCount = reader.IsDBNull(12)", source);
        Assert.Contains("TargetHasUserDatabases = !reader.IsDBNull(13)", source);
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(source, @"\bMapHealthRow\(reader\)"));

        /* #1855: the fleet read carries band INPUTS and not exemplar TEXT. No surface renders a fleet row's message, and ranking
           them turns a parallel hash aggregate into a serial sort of the whole window (measured 0.84s -> 13.9s over 200 servers /
           4M rows on PG 18.4). Pinned so a future edit that "completes the parity" has to meet the cost first. The per-server read
           owns the exemplars outright: real text, never a NULL placeholder, and the note_count aggregate (order-independent and
           cheap) is real there. */
        Assert.DoesNotContain("last_error", fleet);
        Assert.DoesNotContain("AS last_note", fleet);
        Assert.DoesNotContain("ROW_NUMBER()", fleet);
        Assert.Contains("COUNT(CASE WHEN status = 'SUCCESS' THEN error_message END) AS note_count", perServer);
        Assert.DoesNotContain("CAST(NULL AS text)", perServer);

        /* #1852 holds the same line for the same reasons plus one of its own: the fleet read groups server_id INTO the result,
           so there is no single server to probe an inventory for, and a truthful fleet version would be a cross-collector join
           across every server on a query the status bar re-runs on every refresh. The per-server read owns the subquery. */
        Assert.Contains("FROM v_database_size_stats", perServer);
        Assert.DoesNotContain("v_database_size_stats", fleet);
    }

    [Fact]
    public void The_Note_Never_Reaches_The_Banding()
    {
        /* Constraint (a)/(b) of #1837's design: the band order and its inputs are untouched, so a target
           that is legitimately empty — no user databases, no AGs, nothing matching a filter — keeps
           reading HEALTHY. Two collectors identical except for the note must band identically. */
        var quiet = new CollectorHealthRow
        {
            CollectorName = "query_store",
            TotalRuns = 96,
            SuccessCount = 96,
            LastSuccessTime = System.DateTime.UtcNow.AddMinutes(-5),
            LastRunTime = System.DateTime.UtcNow.AddMinutes(-5),
        };
        var annotated = new CollectorHealthRow
        {
            CollectorName = "query_store",
            TotalRuns = 96,
            SuccessCount = 96,
            LastSuccessTime = quiet.LastSuccessTime,
            LastRunTime = quiet.LastRunTime,
            LastNote = EnumeratedCollectorDriver.EmptyEnumerationMessage,
            NoteCount = 96,
        };

        Assert.Equal(CollectorHealthClassifier.Healthy, quiet.HealthStatus);
        Assert.Equal(quiet.HealthStatus, annotated.HealthStatus);
    }

    [Theory]
    /* Nothing to say — the overwhelmingly common row — stays blank rather than shouting "OK". */
    [InlineData(null, 0L, 96L, "")]
    [InlineData("", 0L, 96L, "")]
    /* A note counted zero times is incoherent input; blank beats a "(0 of N)" that reads like a defect. */
    [InlineData("note", 0L, 96L, "")]
    /* The distinction the issue asks for: sometimes-empty is normal, always-empty is the signal. */
    [InlineData("note", 3L, 96L, "note (3 of 96 runs)")]
    [InlineData("note", 96L, 96L, "note (all 96 runs)")]
    public void Note_Qualifier_Says_How_Much_Of_The_Window_Was_Empty(string? note, long noteCount, long totalRuns, string expected)
    {
        /* The identical expectations Lite.Tests pins, asserted independently here against the identical
           shared helper — Erik's parity rule in test form. */
        Assert.Equal(expected, CollectorHealthClassifier.FormatCollectionNote(note, noteCount, totalRuns));
    }

    [Fact]
    public void Note_Qualifier_Is_The_Shared_One_Both_Apps_Render()
    {
        var row = new CollectorHealthRow
        {
            CollectorName = "query_store",
            TotalRuns = 96,
            LastNote = EnumeratedCollectorDriver.EmptyEnumerationMessage,
            NoteCount = 96,
        };

        Assert.Equal(
            CollectorHealthClassifier.FormatCollectionNote(row.LastNote, row.NoteCount, row.TotalRuns),
            row.NoteFormatted);
        Assert.Contains("(all 96 runs)", row.NoteFormatted);

        /* #1852 gave the formatter two more inputs, so "the property delegates" is only still a real
           claim if the property passes them. Asserted on a row where they CHANGE the answer: with the
           inventory flag set, the three-argument rendering and the property must now DIFFER. */
        row.TargetHasUserDatabases = true;

        Assert.Equal(
            CollectorHealthClassifier.FormatCollectionNote(
                row.LastNote, row.NoteCount, row.TotalRuns, row.CollectorName, row.TargetHasUserDatabases),
            row.NoteFormatted);
        Assert.NotEqual(
            CollectorHealthClassifier.FormatCollectionNote(row.LastNote, row.NoteCount, row.TotalRuns),
            row.NoteFormatted);
    }
}
