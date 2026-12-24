/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12640: the Viewer's Index Usage grid gives the reason that applies to an index that cannot be dropped, and names a constraint only when there is one.</summary>
public sealed class ViewerPgIndexUsageDroppabilityTests
{
    [Theory]
    [InlineData(false, false, true, "no - attached to the partitioned table's index, only that one can be dropped")]
    [InlineData(true, false, false, "no - UNIQUE, dropping it removes the uniqueness it enforces")]
    [InlineData(true, true, true, "no - backs a constraint")]
    public void ABlockedIndex_NamesItsOwnReason(bool unique, bool supportsConstraint, bool attached, string expected)
    {
        var now = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
        var row = new DarlingPgIndexUsageReader.PgIndexUsageRow(
            DatabaseName: "appdb", SchemaName: "public", TableName: "widget", IndexName: "widget_idx", MeasuredAt: now,
            TotalScans: 0, ScansInWindow: 0, TuplesRead: 0, TuplesFetched: 0, BlocksRead: 0, BlocksHit: 0, IndexBytes: 1_000_000, TableBytes: 9_000_000,
            IsUnique: unique, IsPrimaryKey: false, IsValid: true, IsReady: true, IsReplicaIdentity: false, IsPartial: false, IsExpression: false,
            SupportsConstraint: supportsConstraint, IndexMethod: "btree", ColumnCount: 1, IndexDefinition: null, LastScan: null, StatsReset: null,
            FirstSeenAt: now.AddDays(-7), SampleCount: 5, StatsWereResetInWindow: false, IsAttached: attached);

        Assert.Equal(expected, PgDisplay.IndexUsage(row).Droppability);
    }
}
