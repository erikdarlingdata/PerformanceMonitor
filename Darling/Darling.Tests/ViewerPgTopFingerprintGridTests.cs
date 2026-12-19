/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12050: the Viewer's "By statement" grid rows and its empty-state note, built from the grouped read's rows without a store.</summary>
public sealed class ViewerPgTopFingerprintGridTests
{
    private const string Fingerprint = "01234567-89ab-cdef-0123-456789abcdef";

    private static DarlingPgStatementReader.PgFingerprintGroupRow Row(
        long calls, long totalMs, int databases, double? fastest, double? slowest, string? text = "SELECT 1", bool service = false) =>
        new(Fingerprint, databases, calls, totalMs, 7, 12.34, service, fastest, slowest, text);

    private static DarlingPgStatementReader.PgFingerprintGroupPage Page(long windowTotalMs, params DarlingPgStatementReader.PgFingerprintGroupRow[] rows) =>
        new(rows.ToList(), windowTotalMs, 0);

    [Fact]
    public void AGroupedRow_ShowsItsShareAndTheSpreadBetweenDatabases_AndBlanksTheSpreadWithoutAComparison()
    {
        var rows = PgDisplay.StatementFingerprints(Page(
            4_000,
            Row(270, 1_000, 4, 10.0, 60.0),
            Row(10, 50, 1, null, null)));

        Assert.Equal(Fingerprint, rows[0].Fingerprint);
        Assert.Equal("25.0%", rows[0].PctOfTime.Replace(',', '.'));
        Assert.Equal("6.0x", rows[0].SlowestToFastest.Replace(',', '.'));
        Assert.Equal(6.0, rows[0].SlowestToFastestSort);

        /* Fewer than two databases with enough calls: blank, not 0 and not 1x. */
        Assert.Equal("", rows[1].FastestDatabaseAvg);
        Assert.Equal("", rows[1].SlowestDatabaseAvg);
        Assert.Equal("", rows[1].SlowestToFastest);
        Assert.Null(rows[1].SlowestToFastestSort);
    }

    [Fact]
    public void AStatementWhoseTextIsNotStored_SaysSo_AndTheMonitorsOwnStatementIsNamed()
    {
        var rows = PgDisplay.StatementFingerprints(Page(100, Row(5, 10, 1, null, null, text: null), Row(5, 10, 1, null, null, service: true)));

        Assert.Equal("(statement text not captured yet)", rows[0].QueryText);
        Assert.StartsWith("[Performance Monitor's own statement] ", rows[1].QueryText, System.StringComparison.Ordinal);
    }

    [Fact]
    public void TheEmptyGroupedGrid_SaysWhyWhenPerQueryRowsExist_AndSaysNothingWhenItHasRowsOrTheWindowIsEmpty()
    {
        var empty = Page(500);

        /* Per-query rows exist and none has a fingerprint: the note names the cause and the way back. */
        var note = PgDisplay.StatementFingerprintEmptyNote(empty, perQueryRowCount: 3);
        Assert.NotNull(note);
        Assert.Contains("fingerprint", note, System.StringComparison.Ordinal);
        Assert.Contains("By statement", note, System.StringComparison.Ordinal);

        /* A window with no statement at all keeps the panel's own capability or healthy-empty note. */
        Assert.Null(PgDisplay.StatementFingerprintEmptyNote(empty, perQueryRowCount: 0));
        Assert.Null(PgDisplay.StatementFingerprintEmptyNote(Page(500, Row(1, 1, 1, null, null)), perQueryRowCount: 3));
    }

    [Fact]
    public void ThePerQueryGrid_CarriesTheFingerprint_AndBlanksItWhereTheTextIsWithheldOrNotStored()
    {
        PgDisplay.StatementRow With(string? fingerprint) => PgDisplay.Statement(new DarlingPgStatementReader.PgStatementRow(
            QueryId: 1, DatabaseId: 2, Calls: 3, TotalExecTimeMs: 4, RowsReturned: 5, MaxExecTimeMs: 6,
            SharedBlocksHit: 0, SharedBlocksRead: 0, StorageBlocksRead: null, OrcacheBlocksHit: null,
            TempBlocksRead: 0, TempBlocksWritten: 0, WalBytes: null, MaxPeakMemBytes: null,
            StatementFingerprint: fingerprint));

        Assert.Equal(Fingerprint, With(Fingerprint).StatementFingerprint);
        Assert.Equal("", With(null).StatementFingerprint);
    }
}
