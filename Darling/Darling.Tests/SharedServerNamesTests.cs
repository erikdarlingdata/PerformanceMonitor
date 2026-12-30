/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#14157: a list row shows its server's address only when another server has the same name.</summary>
public sealed class SharedServerNamesTests
{
    [Fact]
    public void OnlyARowThatCarriesASharedName_ShowsTheAddress()
    {
        var names = SharedServerNames.Of(
        [
            (1, "Sales Reporting", "sql-a.example.com"), (2, "Sales Reporting", "sql-b.example.com"), (3, "Billing", "sql-c.example.com"),
        ]);

        Assert.Equal("Sales Reporting (sql-b.example.com)", names.LabelOf(2, "Sales Reporting"));
        Assert.Equal("Billing", names.LabelOf(3, "Billing"));
        Assert.Equal("Old Name", names.LabelOf(2, "Old Name"));
        Assert.Equal("Sales Reporting", names.LabelOf(9, "Sales Reporting"));
        Assert.Equal("Sales Reporting", names.LabelOf(null, "Sales Reporting"));
        Assert.Equal("Sales Reporting", SharedServerNames.None.LabelOf(2, "Sales Reporting"));
    }
}
