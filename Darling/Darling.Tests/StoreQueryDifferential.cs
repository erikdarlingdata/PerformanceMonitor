/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/// <summary>One column the comparison lets differ by a relative amount, and why (#10206). Floating-point columns only.</summary>
/// <param name="Column">The result column name, as the queries alias it.</param>
/// <param name="Relative">The most the two values may differ, as a fraction of the larger magnitude.</param>
/// <param name="Because">Why this column can differ, for example "the rewrite sums the same doubles in a different order". Required.</param>
internal sealed record StoreFloatTolerance(string Column, double Relative, string Because);

/// <summary>How <see cref="StoreQueryDifferential"/> compares. The default is exact equality, rows in order.</summary>
internal sealed record StoreDifferentialOptions
{
    /// <summary>Compare the rows as a multiset. Only for a pair where neither query has an ORDER BY that fixes the order.</summary>
    public bool Unordered { get; init; }

    /// <summary>Columns that may differ by a relative amount. A float or double column only, never in an unordered comparison.</summary>
    public IReadOnlyList<StoreFloatTolerance> FloatTolerances { get; init; } = [];
}

/// <summary>
/// #10206: proves a store read rewritten for speed returns the same rows as the read it replaces, on PostgreSQL. A test passes an open
/// connection (a <see cref="ScratchPostgres"/> database it has seeded), the OLD query text, the NEW query text and ONE parameter set.
/// Both run with that set, and the helper fails once with a readable diff when they disagree.
///
/// <para><b>What counts as the same.</b> The column names and count match. Every value is exactly equal: a timestamp to the
/// microsecond, a NULL never equal to an empty string or a zero, and a value of another .NET type is a difference. The rows are
/// equal in order, row for row. <see cref="StoreDifferentialOptions.FloatTolerances"/> relaxes named floating-point columns, and
/// <see cref="StoreDifferentialOptions.Unordered"/> compares the rows as a multiset.</para>
///
/// <para><b>The reference text.</b> The OLD query is a string literal in the test, taken from git history
/// (<c>git show &lt;merge commit&gt;^1:&lt;file&gt;</c>), with a comment naming the commit and the PR. The NEW query is the
/// product's own text, reached through its constant or method. Never read a source file as text to get either one.</para>
///
/// <para><b>The seed.</b> A rewrite most often changes: NULLs in sort and group keys, ties in the sort key, timestamps that differ
/// only in microseconds, several snapshots per key (newest row per key versus newest snapshot), an empty window and a one-row
/// window. Seed those, and only the tables the query reads. The Lite twin is <c>PerformanceMonitorLite.Tests.StoreQueryDifferential</c>.</para>
/// </summary>
internal static class StoreQueryDifferential
{
    /// <summary>
    /// Runs both queries and fails the test, once, with the diff when they differ. Returns the row count both returned, so a test
    /// can also assert its seed is not vacuous (a window that should hold rows did).
    /// </summary>
    public static async Task<int> AssertSameRowsAsync(
        NpgsqlConnection connection, string oldSql, string newSql, IReadOnlyList<object?> parameters,
        StoreDifferentialOptions? options = null, CancellationToken cancellationToken = default)
    {
        var (difference, rowCount) = await CompareAsync(connection, oldSql, newSql, parameters, options, cancellationToken);
        if (difference is not null)
        {
            Assert.Fail(difference);
        }

        return rowCount;
    }

    /// <summary>The comparison without the assert: the diff text, or null when the two agree, and the old query's row count.</summary>
    public static async Task<(string? Difference, int RowCount)> CompareAsync(
        NpgsqlConnection connection, string oldSql, string newSql, IReadOnlyList<object?> parameters,
        StoreDifferentialOptions? options = null, CancellationToken cancellationToken = default)
    {
        options ??= new StoreDifferentialOptions();
        ValidateOptions(options);
        var (oldColumns, oldRows) = await ReadAsync(connection, oldSql, parameters, cancellationToken);
        var (newColumns, newRows) = await ReadAsync(connection, newSql, parameters, cancellationToken);
        return (Describe(oldColumns, oldRows, newColumns, newRows, options), oldRows.Count);
    }

    /// <summary>
    /// #11061: <see cref="AssertSameRowsAsync(NpgsqlConnection, string, string, IReadOnlyList{object?}, StoreDifferentialOptions?, CancellationToken)"/>
    /// for a pair whose texts take different parameter lists (a rewrite that no longer reads one of the old text's parameters, which PostgreSQL
    /// refuses to be sent). Each binder adds its own text's parameters, typed as the product binds them.
    /// </summary>
    public static async Task<int> AssertSameRowsAsync(
        NpgsqlConnection connection, string oldSql, Action<NpgsqlCommand> bindOld, string newSql, Action<NpgsqlCommand> bindNew,
        StoreDifferentialOptions? options = null, CancellationToken cancellationToken = default)
    {
        options ??= new StoreDifferentialOptions();
        ValidateOptions(options);
        var (oldColumns, oldRows) = await ReadAsync(connection, oldSql, bindOld, cancellationToken);
        var (newColumns, newRows) = await ReadAsync(connection, newSql, bindNew, cancellationToken);
        var difference = Describe(oldColumns, oldRows, newColumns, newRows, options);
        if (difference is not null)
        {
            Assert.Fail(difference);
        }

        return oldRows.Count;
    }

    private static Task<(string[] Columns, List<object?[]> Rows)> ReadAsync(
        NpgsqlConnection connection, string sql, IReadOnlyList<object?> parameters, CancellationToken cancellationToken) =>
        ReadAsync(connection, sql, command =>
        {
            foreach (var value in parameters)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
            }
        }, cancellationToken);

    private static async Task<(string[] Columns, List<object?[]> Rows)> ReadAsync(
        NpgsqlConnection connection, string sql, Action<NpgsqlCommand> bind, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        bind(command);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var columns = Enumerable.Range(0, reader.FieldCount).Select(reader.GetName).ToArray();
        var rows = new List<object?[]>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = new object?[columns.Length];
            for (var i = 0; i < row.Length; i++)
            {
                row[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            }

            rows.Add(row);
        }

        return (columns, rows);
    }

    private static void ValidateOptions(StoreDifferentialOptions options)
    {
        if (options.Unordered && options.FloatTolerances.Count > 0)
        {
            throw new ArgumentException("A tolerance needs the rows paired in order: use it or Unordered, not both.", nameof(options));
        }

        foreach (var tolerance in options.FloatTolerances)
        {
            if (string.IsNullOrWhiteSpace(tolerance.Because))
            {
                throw new ArgumentException($"The tolerance on column \"{tolerance.Column}\" names no reason. Say why this column can differ.", nameof(options));
            }

            if (!(tolerance.Relative >= 0))
            {
                throw new ArgumentException($"The tolerance on column \"{tolerance.Column}\" must be zero or more.", nameof(options));
            }
        }
    }

    /// <summary>The diff text for two result sets, or null when they are the same under <paramref name="options"/>.</summary>
    internal static string? Describe(
        string[] oldColumns, IReadOnlyList<object?[]> oldRows, string[] newColumns, IReadOnlyList<object?[]> newRows,
        StoreDifferentialOptions options)
    {
        if (!oldColumns.SequenceEqual(newColumns, StringComparer.Ordinal))
        {
            return $"Old and new query returned different columns. Old ({oldColumns.Length}): {string.Join(", ", oldColumns)}. New ({newColumns.Length}): {string.Join(", ", newColumns)}.";
        }

        var tolerances = new Dictionary<string, StoreFloatTolerance>(StringComparer.Ordinal);
        foreach (var tolerance in options.FloatTolerances)
        {
            if (Array.IndexOf(oldColumns, tolerance.Column) < 0)
            {
                throw new ArgumentException($"The tolerance names column \"{tolerance.Column}\", which the queries do not return.", nameof(options));
            }

            tolerances[tolerance.Column] = tolerance;
        }

        return options.Unordered
            ? DescribeUnordered(oldColumns, oldRows, newRows)
            : DescribeOrdered(oldColumns, oldRows, newRows, tolerances);
    }

    private static string? DescribeOrdered(
        string[] columns, IReadOnlyList<object?[]> oldRows, IReadOnlyList<object?[]> newRows, Dictionary<string, StoreFloatTolerance> tolerances)
    {
        var common = Math.Min(oldRows.Count, newRows.Count);
        for (var r = 0; r < common; r++)
        {
            for (var c = 0; c < columns.Length; c++)
            {
                tolerances.TryGetValue(columns[c], out var tolerance);
                if (CellsEqual(columns[c], oldRows[r][c], newRows[r][c], tolerance))
                {
                    continue;
                }

                var text = new StringBuilder();
                text.Append("Old and new query returned different rows.").AppendLine();
                text.Append("Row counts: old ").Append(oldRows.Count).Append(", new ").Append(newRows.Count).Append('.').AppendLine();
                text.Append("First difference at row index ").Append(r).Append(", column \"").Append(columns[c]).Append("\":").AppendLine();
                text.Append("  old: ").Append(Format(oldRows[r][c])).AppendLine();
                text.Append("  new: ").Append(Format(newRows[r][c])).AppendLine();
                text.Append("Old row: ").Append(FormatRow(columns, oldRows[r])).AppendLine();
                text.Append("New row: ").Append(FormatRow(columns, newRows[r]));
                return text.ToString();
            }
        }

        if (oldRows.Count == newRows.Count)
        {
            return null;
        }

        var longer = oldRows.Count > newRows.Count ? oldRows : newRows;
        return $"Old and new query returned a different number of rows. Row counts: old {oldRows.Count}, new {newRows.Count}. "
            + $"The first {common} rows are equal. First extra row, at row index {common}, in the {(oldRows.Count > newRows.Count ? "old" : "new")} query: {FormatRow(columns, longer[common])}";
    }

    private static string? DescribeUnordered(string[] columns, IReadOnlyList<object?[]> oldRows, IReadOnlyList<object?[]> newRows)
    {
        var oldCounts = Tally(oldRows);
        var newCounts = Tally(newRows);
        foreach (var key in oldCounts.Keys.Union(newCounts.Keys).OrderBy(k => k, StringComparer.Ordinal))
        {
            oldCounts.TryGetValue(key, out var inOld);
            newCounts.TryGetValue(key, out var inNew);
            if (inOld.Count == inNew.Count)
            {
                continue;
            }

            var sample = inOld.Row ?? inNew.Row!;
            return "Old and new query returned different rows (compared as a multiset, order ignored). "
                + $"Row counts: old {oldRows.Count}, new {newRows.Count}. "
                + $"First differing row appears {inOld.Count} time(s) in old and {inNew.Count} in new: {FormatRow(columns, sample)}";
        }

        return null;
    }

    private static Dictionary<string, (int Count, object?[]? Row)> Tally(IReadOnlyList<object?[]> rows)
    {
        var tally = new Dictionary<string, (int Count, object?[]? Row)>(StringComparer.Ordinal);
        foreach (var row in rows)
        {
            var key = string.Join("\u0001", row.Select(Format));
            tally.TryGetValue(key, out var seen);
            tally[key] = (seen.Count + 1, row);
        }

        return tally;
    }

    private static bool CellsEqual(string column, object? oldValue, object? newValue, StoreFloatTolerance? tolerance)
    {
        if (oldValue is null || newValue is null)
        {
            return oldValue is null && newValue is null;
        }

        if (tolerance is not null)
        {
            if (oldValue is not (double or float) || newValue is not (double or float))
            {
                throw new InvalidOperationException(
                    $"Column \"{column}\" has a tolerance but holds {oldValue.GetType().Name} and {newValue.GetType().Name}. A tolerance is for floating-point columns only.");
            }

            var a = Convert.ToDouble(oldValue, CultureInfo.InvariantCulture);
            var b = Convert.ToDouble(newValue, CultureInfo.InvariantCulture);
            return a.Equals(b) || Math.Abs(a - b) <= tolerance.Relative * Math.Max(Math.Abs(a), Math.Abs(b));
        }

        if (oldValue is Array oldArray && newValue is Array newArray)
        {
            return oldValue.GetType() == newValue.GetType()
                && ((IStructuralEquatable)oldArray).Equals(newArray, StructuralComparisons.StructuralEqualityComparer);
        }

        return oldValue.GetType() == newValue.GetType() && oldValue.Equals(newValue);
    }

    private static string FormatRow(string[] columns, object?[] row) =>
        "{" + string.Join(", ", columns.Select((name, i) => name + " = " + Format(row[i]))) + "}";

    private static string Format(object? value) => value switch
    {
        null => "NULL",
        string s => "\"" + s + "\" (String)",
        DateTime d => d.ToString("O", CultureInfo.InvariantCulture) + " (DateTime)",
        DateTimeOffset d => d.ToString("O", CultureInfo.InvariantCulture) + " (DateTimeOffset)",
        double d => d.ToString("R", CultureInfo.InvariantCulture) + " (Double)",
        float f => f.ToString("R", CultureInfo.InvariantCulture) + " (Single)",
        byte[] bytes => Convert.ToHexString(bytes) + " (Byte[])",
        Array array => "[" + string.Join(", ", array.Cast<object?>().Select(Format)) + "]",
        _ => Convert.ToString(value, CultureInfo.InvariantCulture) + " (" + value.GetType().Name + ")",
    };
}
