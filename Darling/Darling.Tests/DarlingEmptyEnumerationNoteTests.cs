/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live test mints its own scratch database through ScratchPostgres and touches nothing on the
   shared one. */

/// <summary>
/// #1837 (minimal core), Darling half: an enumerated collector whose enumeration query returns NO items
/// recorded a bare SUCCESS/0-rows row, indistinguishable from a healthy collector whose databases were
/// simply quiet. The status deliberately STAYS SUCCESS; the fix is a fixed, greppable message on the
/// collection_log row, carried out of the runner on <see cref="CollectorRunResult.Note"/> — the Darling
/// twin of Lite's per-run telemetry slot. Lite.Tests (<c>EmptyEnumerationNoteTests</c>) pins
/// the same contract on the same shared constant; parity is the point.
///
/// The zero-items branch needs a live SQL Server. The record's carrying behavior and the read that shows the note are
/// tested for real.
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

    /// <summary>The viewer's per-server read maps the note, its count and the inventory flag by ordinal, so a collector
    /// that reads nothing shows its note and not a plain healthy row. The fleet read carries no message text: ranking
    /// messages across the fleet turns its aggregate into a sort of the whole window (#1855).</summary>
    [Fact]
    public async Task The_Viewers_Health_Read_Carries_The_Note_Of_A_Collector_That_Read_Nothing()
    {
        var connectionString = System.Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(connectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using (var store = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString))
        {
            await store.OpenAsync(ct);
            await PgMigrations.MigrateAsync(store, ct);
            await using var seed = new NpgsqlCommand(
                """
                INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
                VALUES (1, 1837, 'example-sql-01', 'query_store', (now() AT TIME ZONE 'UTC') - INTERVAL '10 minutes', 5, 'SUCCESS', $1, 0),
                       (2, 1837, 'example-sql-01', 'query_store', (now() AT TIME ZONE 'UTC') - INTERVAL '5 minutes', 5, 'SUCCESS', $1, 0);
                """, store);
            seed.Parameters.AddWithValue(EnumeratedCollectorDriver.EmptyEnumerationMessage);
            await seed.ExecuteNonQueryAsync(ct);
            await using var inventory = new NpgsqlCommand(
                """
                INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id)
                VALUES (1, (now() AT TIME ZONE 'UTC') - INTERVAL '5 minutes', 1837, 'example-sql-01', 'example_db', 5);
                """, store);
            await inventory.ExecuteNonQueryAsync(ct);
        }

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var row = Assert.Single(await viewer.GetCollectionHealthAsync(1837, ct));

        Assert.Equal(EnumeratedCollectorDriver.EmptyEnumerationMessage, row.LastNote);
        Assert.Equal(2, row.NoteCount);
        Assert.True(row.TargetHasUserDatabases);

        var fleetRow = Assert.Single((await viewer.GetFleetCollectionHealthByServerAsync(ct))[1837]);
        Assert.Null(fleetRow.LastNote);
        Assert.Null(fleetRow.LastError);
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
