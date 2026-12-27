/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12362 part C: the Viewer's Recommendations grid and note, mapped from the shared section. The display model only (no WPF layout).
/// </summary>
public sealed class ViewerVacuumAdviceDisplayTests
{
    private static DarlingPgVacuumAdvice.Section Section(bool truncated, bool managed, bool withTable = true)
    {
        PgVacuumRecommendations.TableBasis[] tables = withTable
            ? [new("appdb", "public", "orders", 1_000_000, 300_000, 200_050, 0, 200_000, 5, 4)]
            : [];
        var server = new PgVacuumRecommendations.ServerBasis(100, 100, 100, 3, 200, 200);
        var result = PgVacuumRecommendations.Build(
            tables, [], server, [], managed, (schema, table) => PgIdentifier.Quote(schema ?? "public") + "." + PgIdentifier.Quote(table ?? ""));
        return new DarlingPgVacuumAdvice.Section(result, truncated);
    }

    [Fact]
    public void EachItemIsARow_TheTableOneWithItsSql_AndTheManagedOneWithoutSql()
    {
        var rows = PgDisplay.VacuumAdvice(Section(truncated: false, managed: true));

        var table = Assert.Single(rows, r => r.Scope == "table");
        Assert.Equal("appdb", table.Database);
        Assert.Equal("\"public\".\"orders\"", table.Table);
        Assert.StartsWith("ALTER TABLE \"public\".\"orders\" SET (", table.Sql, StringComparison.Ordinal);

        var workers = Assert.Single(rows, r => r.Table == "autovacuum_max_workers");
        Assert.Equal("server", workers.Scope);
        Assert.Equal("", workers.Sql);
        Assert.Contains("parameter group", workers.Summary, StringComparison.Ordinal);
    }

    [Fact]
    public void TheNote_SaysAdviceOnly_AndTheTruncationOnlyWhenTheReadWasCut()
    {
        var cut = PgDisplay.VacuumAdviceNote(Section(truncated: true, managed: false));
        Assert.Contains("Statistics views only", cut, StringComparison.Ordinal);
        Assert.Contains(PgVacuumRecommendations.NoLogRunsReason, cut, StringComparison.Ordinal);
        Assert.Contains("Advice only: nothing here is run by the product.", cut, StringComparison.Ordinal);
        Assert.Contains("More tables fell behind than shown.", cut, StringComparison.Ordinal);

        Assert.DoesNotContain("More tables fell behind", PgDisplay.VacuumAdviceNote(Section(truncated: false, managed: false)), StringComparison.Ordinal);
    }

    [Fact]
    public void ASectionWithNoItems_SaysSo()
    {
        var empty = new DarlingPgVacuumAdvice.Section(PgVacuumRecommendations.Build([], [], null, null, false, (s, t) => t ?? ""), false);

        Assert.Empty(PgDisplay.VacuumAdvice(empty));
        Assert.Contains("No vacuum recommendations for this window.", PgDisplay.VacuumAdviceNote(empty), StringComparison.Ordinal);
        Assert.DoesNotContain("very large tables", PgDisplay.VacuumAdviceNote(empty), StringComparison.Ordinal);
    }
}
