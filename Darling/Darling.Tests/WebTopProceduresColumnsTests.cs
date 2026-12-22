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
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// Checks for the web Top Procedures grid: it shows the desktop grid's columns in the desktop's order, the columns are
/// grouped with the core set always on, and the aggregate selects the detail columns the reader maps by position.
/// </summary>
public sealed class WebTopProceduresColumnsTests
{
    private static string Tab() =>
        ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "server-tabs.js")
            .ReplaceLineEndings("\n");

    private static string ColumnsBlock()
    {
        var tab = Tab();
        var start = tab.IndexOf("const TOP_PROC_COLUMNS = [", StringComparison.Ordinal);
        Assert.True(start >= 0, "TOP_PROC_COLUMNS not found");
        return tab[start..tab.IndexOf("\n];", start, StringComparison.Ordinal)];
    }

    private static List<string> Keys() =>
        Regex.Matches(ColumnsBlock(), "\\bkey: \"([a-z_]+)\"").Select(m => m.Groups[1].Value).ToList();

    [Fact]
    public void TheGridShowsTheDesktopColumnsInTheDesktopOrder()
    {
        Assert.Equal(new[]
        {
            "database_name", "full_name", "object_type", "last_execution_time", "cached_time", "execution_count",
            "total_cpu_ms", "avg_cpu_ms", "total_elapsed_ms", "avg_elapsed_ms", "total_logical_reads", "avg_reads",
            "total_logical_writes", "total_physical_reads", "total_spills", "avg_spills", "min_cpu_ms", "max_cpu_ms",
            "min_elapsed_ms", "max_elapsed_ms", "min_logical_reads", "max_logical_reads", "min_physical_reads",
            "max_physical_reads", "min_logical_writes", "max_logical_writes", "min_spills", "max_spills",
        }, Keys());
    }

    [Fact]
    public void TheColumnsAreGrouped_TheCoreSetIsUngrouped_AndNoGroupIsOnAtFirst()
    {
        var js = Tab();
        var cols = ColumnsBlock();
        var used = Regex.Matches(cols, "group: \"([^\"]+)\"").Select(m => m.Groups[1].Value).Distinct().ToArray();
        var decl = Regex.Match(js, @"const TOP_PROC_GROUPS = \{\s*groups: \[([^\]]*)\],\s*defaultGroups: \[([^\]]*)\],?\s*\};");
        Assert.True(decl.Success, "TOP_PROC_GROUPS must declare groups and defaultGroups.");
        var listed = Regex.Matches(decl.Groups[1].Value, "\"([^\"]+)\"").Select(m => m.Groups[1].Value).ToArray();
        Assert.Equal(listed.OrderBy(x => x), used.OrderBy(x => x));
        Assert.Empty(Regex.Matches(decl.Groups[2].Value, "\"([^\"]+)\"").Select(m => m.Groups[1].Value));

        var core = Regex.Matches(cols, @"^  \{ key: ""([a-z_]+)""(?![^\n]*group:)", RegexOptions.Multiline).Select(m => m.Groups[1].Value).ToArray();
        Assert.Equal(new[]
        {
            "database_name", "full_name", "object_type", "execution_count", "total_cpu_ms", "avg_cpu_ms",
            "total_elapsed_ms", "avg_elapsed_ms", "total_logical_reads", "avg_reads", "total_spills",
        }, core);
        Assert.Matches(@"key: ""last_execution_time"", label: ""Last Execution"", format: ""time""", cols);
        Assert.Matches(@"key: ""cached_time"", label: ""Cached Time"", format: ""time""", cols);
    }

    [Fact]
    public void TheAggregateSelectsTheDetailColumnsTheReaderMapsByPosition()
    {
        var sql = DarlingDataReader.TopProceduresSql;
        /* The statement is one pass: the wide row the reader maps is the SELECT before FROM procedure_stats. */
        var joinAt = sql.IndexOf("FROM procedure_stats", StringComparison.Ordinal);
        Assert.True(joinAt > 0, "FROM procedure_stats not found");
        var select = sql[..joinAt];
        select = select[select.LastIndexOf("SELECT", StringComparison.Ordinal)..];
        var aliases = Regex.Matches(select, @"AS ([a-z_]+),?\s*$", RegexOptions.Multiline).Select(m => m.Groups[1].Value).ToList();
        Assert.Equal(new[]
        {
            "max_elapsed_time", "last_execution_time", "cached_time", "min_logical_reads", "max_logical_reads",
            "min_physical_reads", "max_physical_reads", "min_logical_writes", "max_logical_writes", "min_spills", "max_spills",
        }, aliases.Skip(aliases.IndexOf("max_elapsed_time")).ToArray());
    }
}
