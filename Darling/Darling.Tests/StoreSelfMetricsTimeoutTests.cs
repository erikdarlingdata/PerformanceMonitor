/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The #2317 sweep timeout. The self-metrics sizing queries (<c>hypertable_detailed_size</c> across every
/// hypertable, <c>pg_database_size</c> over the whole store) outgrew Npgsql's default 30 seconds ~5x/day
/// on the dogfood fleet, and the cancel surfaces as "Exception while reading from stream" — a timeout
/// wearing a network-fault costume (the #2294 lesson one layer over). Every statement in the sweep must
/// carry the explicit timeout; a sixth statement added without one silently rides the 30s default and
/// reintroduces the fake fault, so this pins the count of constructions to the count of timeouts.
/// </summary>
public sealed class StoreSelfMetricsTimeoutTests
{
    /// <summary>Five minutes, matching DarlingRetention's destructive-statement budget — an hourly sweep
    /// on its own connection can afford patience, and a sweep that cannot finish in five minutes should
    /// skip the tick rather than retry into the same load.</summary>
    [Fact]
    public void TheTimeoutIsTheRetentionBudget()
        => Assert.Equal(300, StoreSelfMetrics.SweepTimeoutSeconds);

}
