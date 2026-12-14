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
using System.Numerics;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One identity column of the Identity Capacity tab, in the web page's columns and words. <paramref name="Excluded"/> is the reason of the
/// Identity Capacity exclusion that covers the column (#10154), empty when none does; <paramref name="Band"/> then says <c>Excluded</c>.</summary>
public sealed record ViewerIdentityColumnRow(
    string Database, string Table, string Column, string Type, string PercentUsed, string ValuesRemaining,
    string RatePerDay, string DaysToExhaustion, string Band, string Excluded = "");

/// <summary>One database of the Identity Capacity tab: whether it was scanned, and when.</summary>
public sealed record ViewerIdentityScanRow(string Database, string State, string LastScanned);

/// <summary>
/// The words of the Identity Capacity tab (#6875), as functions of <see cref="ViewerIdentityCapacityRead"/>. They match the Identity
/// Capacity panels on the web Configuration tab: the same column words, the same scan states, a dash for an unknown. The figures come
/// from <see cref="IdentityColumnFact"/> (the reader and <see cref="IdentityCapacityMath"/>), so no number is judged here. Values are
/// drawn from the exact <see cref="BigInteger"/>, never through a double, so a decimal(38,0) column keeps every digit.
/// </summary>
public static class ViewerIdentityCapacityText
{
    /// <summary>What the scan list says when no database has a marker in the window and the read gave no sentence of its own.</summary>
    public const string NoScan = "No database has been scanned yet.";

    /// <summary>What the column list says when databases were scanned and none has a column above 10 percent.</summary>
    public const string NoColumns = "No identity column is above 10 percent used.";

    /// <summary>The scan state of a database the rotation has not reached yet.</summary>
    public const string NotYetScanned = "Not yet scanned";

    /// <summary>The scan state of a database scanned with no column above 10 percent.</summary>
    public const string ScannedClean = "Scanned, clean";

    /// <summary>Which bars this tab bands with: the shipped ones, which the alert's configured bars and overrides may differ from.</summary>
    public const string BandsNote = "Bands: warning from 70% used or under 30 days left, critical from 90% used or under 7 days left, the worse of the two (the shipped bars, the alert's own percent bars may differ)";

    /// <summary>#6907: the grid note when the read holds no scan. The status line already gives the reason, so the grids do not repeat it.</summary>
    public const string NoData = "No data for this server.";

    private const string Dash = "-";

    /// <summary>The band word of a column an Identity Capacity exclusion covers (#10154), as the web grid prints it.</summary>
    public const string ExcludedBand = "Excluded";

    /// <summary>The status line: how many columns are critical and warning, and how many databases were scanned. An excluded column (#10154) is
    /// not counted as critical or warning; the line says how many there are when there is one.</summary>
    public static string StatusLine(ViewerIdentityCapacityRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        if (read.Read is not { HasScan: true } scan)
        {
            return read.Message ?? NoScan;
        }

        var critical = scan.Columns.Count(c => c.CountedBand == IdentityCapacityMath.BandCritical);
        var warning = scan.Columns.Count(c => c.CountedBand == IdentityCapacityMath.BandWarning);
        var excluded = scan.Columns.Count(c => c.IsExcluded);
        return string.Create(CultureInfo.InvariantCulture,
            $"Critical: {critical}   Warning: {warning}   {(excluded > 0 ? $"Excluded: {excluded}   " : "")}Columns above 10 percent: {scan.Columns.Count}   Databases scanned: {scan.Databases.Count}   Not yet scanned: {scan.Unscanned.Count}   Skipped: {scan.Skipped.Count}   {BandsNote}");
    }

    /// <summary>The columns, critical and warning first (the reader's order is fullest first), one row each.</summary>
    public static IReadOnlyList<ViewerIdentityColumnRow> ColumnRows(ViewerIdentityCapacityRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        return read.Read is null ? [] : read.Read.Columns.Select(Row).ToList();
    }

    /// <summary>The sentence under the column list when it has no row.</summary>
    public static string ColumnsEmptyText(ViewerIdentityCapacityRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        return read.Read is { HasScan: true } ? NoColumns : NoData;
    }

    /// <summary>The databases, one row each: scanned clean, scanned with columns, or not yet scanned.</summary>
    public static IReadOnlyList<ViewerIdentityScanRow> ScanRows(ViewerIdentityCapacityRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        if (read.Read is null)
        {
            return [];
        }

        /* Scanned databases first, then the ones the rotation has not reached: never listed as clean, never left out. */
        var scanned = read.Read.Databases
            .Select(d => new ViewerIdentityScanRow(
                d.DatabaseName,
                ScanState(read.Read.Columns.Count(c => string.Equals(c.DatabaseName, d.DatabaseName, StringComparison.Ordinal))),
                DisplayTime(d.ScannedAt)));
        var waiting = read.Read.Unscanned
            .Select(u => new ViewerIdentityScanRow(u.DatabaseName, NotYetScanned, u.LastScannedAt is { } last ? DisplayTime(last) : Dash));
        var skipped = read.Read.Skipped
            .Select(u => new ViewerIdentityScanRow(u.DatabaseName, char.ToUpperInvariant(u.Text[0]) + u.Text[1..], u.LastScannedAt is { } last ? DisplayTime(last) : Dash));
        return scanned.Concat(waiting).Concat(skipped).ToList();
    }

    /// <summary>#8576: a scan time (stored naive UTC), stamped to the second with its zone's label on the same clock as the tab's "Last refreshed"
    /// stamp: this machine's zone in Local mode, UTC in every other mode. It used to read the picked server's offset beside a refresh stamp in UTC.</summary>
    private static string DisplayTime(DateTime utc) =>
        ViewerTimeHelper.FormatFleetWide(utc, "yyyy-MM-dd HH:mm:ss", ViewerTimeHelper.CurrentDisplayMode);

    /// <summary>
    /// The sentence under the scan list when it has no row. The list has a row for every scanned, unscanned and skipped database, so
    /// it is empty only when no database was scanned in the window (<c>HasScan</c> false). That is the case where the status line
    /// carries the read's own sentence (#6907), so this note is always <see cref="NoData"/>.
    /// </summary>
    public static string ScanEmptyText(ViewerIdentityCapacityRead read)
    {
        ArgumentNullException.ThrowIfNull(read);
        return NoData;
    }

    /// <summary>The scan state of a scanned database that has <paramref name="columnsAbove10"/> columns above 10 percent.</summary>
    public static string ScanState(int columnsAbove10) =>
        columnsAbove10 <= 0
            ? ScannedClean
            : string.Create(CultureInfo.InvariantCulture, $"Scanned, {columnsAbove10} {(columnsAbove10 == 1 ? "column" : "columns")} above 10 percent");

    private static ViewerIdentityColumnRow Row(IdentityColumnFact c) => new(
        c.DatabaseName,
        string.Join(".", new[] { c.SchemaName, c.TableName }.Where(x => !string.IsNullOrEmpty(x))),
        c.ColumnName ?? "",
        TypeText(c),
        c.PercentUsed is double p ? p.ToString("N1", CultureInfo.InvariantCulture) : Dash,
        Digits(c.ValuesRemaining),
        c.Exhaustion is { } e ? e.StepsPerDay.ToString("N1", CultureInfo.InvariantCulture) : Dash,
        c.Exhaustion is { } x ? x.DaysLeft.ToString("N1", CultureInfo.InvariantCulture) : Dash,
        c.IsExcluded ? ExcludedBand : BandWord(c.Band) + (c.BandReason == IdentityCapacityMath.ReasonDays ? " (days)" : ""),
        c.Exclusion?.Reason ?? "");

    /// <summary>#7679: the band as a word, as the web grid and Fleet Overview print it: <c>Critical</c>, <c>Warning</c>, <c>OK</c>. The read's own band stays lower case.</summary>
    private static string BandWord(string? band) =>
        string.IsNullOrEmpty(band) ? Dash : band == IdentityCapacityMath.BandOk ? "OK" : char.ToUpperInvariant(band[0]) + band[1..];

    private static string TypeText(IdentityColumnFact c) =>
        c.DataType is "decimal" or "numeric" && c.TypePrecision is > 0
            ? string.Create(CultureInfo.InvariantCulture, $"{c.DataType}({c.TypePrecision})")
            : c.DataType ?? Dash;

    /// <summary>A whole value with thousands separators, from the exact integer.</summary>
    private static string Digits(BigInteger? value) =>
        value is { } v ? v.ToString("N0", CultureInfo.InvariantCulture) : Dash;
}
