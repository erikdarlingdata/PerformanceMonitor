/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12137: the Viewer's Index Gaps grid rows, built from the stored findings without a store.</summary>
public sealed class ViewerPgIndexGapsGridTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void TheGrid_ListsDuplicatesBeforeForeignKeys_NamesTheDropOnlyForADroppableIndex_AndLeavesAnUnstoredScanCountBlank()
    {
        var rows = PgDisplay.IndexGaps(new[]
        {
            new DarlingPgIndexGapsReader.PgIndexGapRow("app", "public", "orders", PgIndexGapsCollector.KindForeignKey, null, null, "customer_id", null, "orders_fk", "public", "customers",
                null, null, 5_000, null, null, null, s_now, null, null, null, null, null),
            new DarlingPgIndexGapsReader.PgIndexGapRow("app", "public", "orders", PgIndexGapsCollector.KindDuplicate, "orders_pkey_twin", "orders_pkey", "id", "id", null, null, null,
                9_000_000, 9_000_000, 5_000, true, true, false, s_now, null, null, null, null, null),
            new DarlingPgIndexGapsReader.PgIndexGapRow("app", "public", "orders", PgIndexGapsCollector.KindDuplicate, "ix_orders_cust_2", "ix_orders_cust", "customer_id", "customer_id", null, null, null,
                8_000_000, 8_000_000, 5_000, false, false, true, s_now, 0, null, 4_321, null, null),
        });

        Assert.Equal(new[] { "ix_orders_cust_2", "orders_pkey_twin", "orders_fk" }, rows.Select(r => r.Subject).ToArray());
        Assert.Equal("DROP INDEX CONCURRENTLY public.ix_orders_cust_2;", rows[0].Fix);
        Assert.Equal((0L, 4_321L, "Yes"), (rows[0].Scans!.Value, rows[0].CoveringScans!.Value, rows[0].CanItGo));
        Assert.Equal("", rows[1].Fix);
        Assert.Null(rows[1].Scans);
        Assert.StartsWith("No", rows[1].CanItGo, StringComparison.Ordinal);
        Assert.Equal("CREATE INDEX CONCURRENTLY ON public.orders (customer_id);", rows[2].Fix);
        Assert.Equal("public.customers", rows[2].CoveredBy);
        Assert.Equal((5_000L, PgDisplay.Bytes(5_000)), (rows[2].TableBytes!.Value, rows[2].TableSize));
        Assert.EndsWith(" KB", rows[2].TableSize, StringComparison.Ordinal);
        Assert.Equal("", rows[0].TableSize);
    }
}
