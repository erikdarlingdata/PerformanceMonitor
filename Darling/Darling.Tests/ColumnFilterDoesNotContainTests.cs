/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Does not contain operator (#11288) in the shared desktop column filter: how <see cref="ColumnFilterMatcher"/> reads it,
/// and how <see cref="ColumnFilterStore"/> keeps it so an older build drops the column and never reads it as Contains.
/// </summary>
public sealed class ColumnFilterDoesNotContainTests : IDisposable
{
    private sealed class Row
    {
        public string? Text { get; set; }
    }

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "darling-dnc-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_directory, recursive: true); } catch (IOException) { /* best-effort */ } catch (UnauthorizedAccessException) { /* best-effort */ }
    }

    private static bool Passes(string? cell, string typed) =>
        ColumnFilterMatcher.MatchesFilter(new Row { Text = cell },
            new ColumnFilterState { ColumnName = nameof(Row.Text), Operator = FilterOperator.DoesNotContain, Value = typed });

    [Fact]
    public void One_term_hides_a_cell_that_holds_it_and_keeps_the_rest()
    {
        Assert.False(Passes("select 1 /* tag */", "tag"));
        Assert.True(Passes("select 1", "tag"));
    }

    [Fact]
    public void A_comma_list_hides_a_cell_that_holds_any_of_the_terms()
    {
        Assert.False(Passes("db1", "db1, db2"));
        Assert.False(Passes("db2", "db1, db2"));
        Assert.True(Passes("db3", "db1, db2"));
    }

    [Fact]
    public void A_blank_or_null_cell_passes()
    {
        Assert.True(Passes(string.Empty, "tag"));
        Assert.True(Passes("   ", "tag"));
        Assert.True(Passes(null, "tag"));
    }

    [Fact]
    public void Case_is_folded_the_way_Contains_folds_it()
    {
        Assert.False(Passes("SELECT 1 /* TAG */", "tag"));
        Assert.False(Passes("select 1 /* tag */", "TAG"));
    }

    [Fact]
    public void The_chip_and_the_operator_list_read_Does_not_contain()
    {
        var state = new ColumnFilterState { ColumnName = "Text", Operator = FilterOperator.DoesNotContain, Value = "x" };
        Assert.Equal("Does not contain 'x'", state.DisplayText);
        Assert.Equal("Does Not Contain", ColumnFilterState.GetOperatorDisplayName(FilterOperator.DoesNotContain));
    }

    [Fact]
    public void The_new_operator_keeps_the_number_after_the_last_old_one()
    {
        // A stored filter may carry the number, so the existing values are never renumbered.
        Assert.Equal(10, (int)FilterOperator.IsNotEmpty);
        Assert.Equal(11, (int)FilterOperator.DoesNotContain);
    }

    private sealed class NumberRow
    {
        public object? Value { get; set; }
    }

    private static bool PassesNumber(object? cell, FilterOperator op, string typed) =>
        ColumnFilterMatcher.MatchesFilter(new NumberRow { Value = cell },
            new ColumnFilterState { ColumnName = nameof(NumberRow.Value), Operator = op, Value = typed });

    [Fact]
    public void A_number_typed_with_thousands_separators_is_one_term_for_Contains()
    {
        // #11288: the desktop cell is the raw number, which has no separators, so 1,000 must match 1000 and 10000
        // and not split into 1 and 000 (which would match 100 and 2000 too).
        Assert.True(PassesNumber(1000, FilterOperator.Contains, "1,000"));
        Assert.True(PassesNumber(10000, FilterOperator.Contains, "1,000"));
        Assert.False(PassesNumber(100, FilterOperator.Contains, "1,000"));
        Assert.False(PassesNumber(2000, FilterOperator.Contains, "1,000"));
        Assert.True(PassesNumber(-12345.6, FilterOperator.Contains, "-12,345.6"));
    }

    [Fact]
    public void A_number_typed_with_thousands_separators_is_one_term_for_Does_not_contain()
    {
        Assert.False(PassesNumber(1000, FilterOperator.DoesNotContain, "1,000"));
        Assert.False(PassesNumber(10000, FilterOperator.DoesNotContain, "1,000"));
        Assert.True(PassesNumber(100, FilterOperator.DoesNotContain, "1,000"));
        Assert.True(PassesNumber(2000, FilterOperator.DoesNotContain, "1,000"));
    }

    [Fact]
    public void A_thousands_number_inside_a_list_stays_whole_and_any_other_comma_still_splits()
    {
        Assert.True(PassesNumber(2000, FilterOperator.Contains, "1,000, 2,000"));
        Assert.False(PassesNumber(100, FilterOperator.Contains, "1,000, 2,000"));
        // 1,0 and 1,0000 are not thousands numbers: they split as before.
        Assert.True(PassesNumber(100, FilterOperator.Contains, "1,0"));
        Assert.True(PassesNumber(100, FilterOperator.Contains, "1,0000"));
        Assert.False(Passes("db2", "db1, db2"));
        Assert.True(ColumnFilterMatcher.MatchesFilter(new Row { Text = "db2" },
            new ColumnFilterState { ColumnName = nameof(Row.Text), Operator = FilterOperator.Contains, Value = "db1, db2" }));
        Assert.False(ColumnFilterMatcher.MatchesFilter(new Row { Text = "db3" },
            new ColumnFilterState { ColumnName = nameof(Row.Text), Operator = FilterOperator.Contains, Value = "db1, db2" }));
    }

    private string FilePath => Path.Combine(_directory, "filters.json");

    private ColumnFilterStore NewStore() => new(FilePath, debounce: TimeSpan.FromHours(1));

    [Fact]
    public void A_kept_Does_not_contain_filter_reads_back_as_Does_not_contain()
    {
        using (var store = NewStore())
        {
            store.Save("srv", "grid", new[] { new ColumnFilterState { ColumnName = "LoginName", Operator = FilterOperator.DoesNotContain, Value = "a, b" } });
            store.Flush();
        }

        using var again = NewStore();
        var loaded = Assert.Single(again.Load("srv", "grid"));
        Assert.Equal(FilterOperator.DoesNotContain, loaded.Operator);
        Assert.Equal("a, b", loaded.Value);
    }

    [Fact]
    public void An_older_reader_finds_no_text_on_a_Does_not_contain_column()
    {
        using (var store = NewStore())
        {
            store.Save("srv", "grid", new[] { new ColumnFilterState { ColumnName = "LoginName", Operator = FilterOperator.DoesNotContain, Value = "secret" } });
            store.Flush();
        }

        // An older build reads Operator (Contains when it does not know the name) and Value. It must find no text.
        string[] olderOperators = { "Contains", "Equals", "NotEquals", "GreaterThan", "GreaterThanOrEqual", "LessThan", "LessThanOrEqual", "StartsWith", "EndsWith", "IsEmpty", "IsNotEmpty" };
        using var doc = JsonDocument.Parse(File.ReadAllText(FilePath));
        var column = doc.RootElement.GetProperty("Grids")[0].GetProperty("Columns")[0];
        Assert.DoesNotContain(column.GetProperty("Operator").GetString(), olderOperators);
        Assert.Equal(string.Empty, column.GetProperty("Value").GetString());
    }

    [Fact]
    public void A_column_with_an_unknown_operator_is_dropped()
    {
        Directory.CreateDirectory(_directory);
        File.WriteAllText(FilePath, """
            { "Version": 1, "Grids": [ { "Server": "srv", "Grid": "grid", "Columns": [
              { "Column": "LoginName", "Operator": "SomethingNewer", "Value": "x" },
              { "Column": "AppName", "Operator": "StartsWith", "Value": "y" } ] } ] }
            """);

        using var store = NewStore();
        var loaded = Assert.Single(store.Load("srv", "grid"));
        Assert.Equal("AppName", loaded.ColumnName);
        Assert.Equal(FilterOperator.StartsWith, loaded.Operator);
    }
}
