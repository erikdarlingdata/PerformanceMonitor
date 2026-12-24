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

/// <summary>A stored insert threshold of -1 reads as "off" where the server counts inserts (#12636).</summary>
public sealed class ViewerPgAutovacuumInsertOffTests
{
    [Theory]
    [InlineData(5000L, "off")]
    [InlineData(-1L, "n/a on this version")]
    public void NoInsertTrigger_SaysWhy(long insertsSinceVacuum, string expected)
    {
        var at = new DateTime(2026, 1, 1);
        var row = new DarlingPgAutovacuumReader.PgAutovacuumRow(
            "d", "s", "t", at, 10, 0, 50, 0, 50, insertsSinceVacuum, -1, false, 0, null, null, null, null, 0, 0, at);

        Assert.Equal(expected, PgDisplay.Autovacuum(row).InsertVacuumThreshold);
    }
}
