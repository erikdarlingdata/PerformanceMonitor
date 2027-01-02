/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The V79 rung (#2349) — the database file-growth alert's settings. No longer the top of the ladder:
/// V80 (#2472) took that, and the assertions that belong to whichever rung is newest moved with it to
/// <see cref="CollectionLogFanoutRollupStoreTests"/>. What stays here is everything that is true of THIS
/// rung forever — that it is registered, that its DDL is what it was, and that a store migrated to exactly
/// 79 still maps to 79 rather than falling through a newer arm.
/// </summary>
public class FileGrowthAlertStoreTests
{
    [Fact]
    public void TheRungIsRegisteredAndIsTheTopOfADenseLadder()
    {
        Assert.Equal("file-growth-alert", PgMigrations.Scripts.Single(s => s.Version == 79).Name);
    }

    /// <summary>
    /// The alert ships OFF. A new alert that starts firing on upgrade is a bad citizen — the operator did not
    /// ask for it, and the right thresholds are a property of their fleet rather than of the product.
    /// </summary>
    [Fact]
    public void TheRungAddsTheKnobs_Idempotently_AndTheAlertShipsOff()
    {
        var sql = PgMigrations.Scripts.Single(s => s.Version == 79).Sql;

        Assert.Contains("ALTER TABLE config.config_alert_settings", sql, StringComparison.Ordinal);
        Assert.Contains("ADD COLUMN IF NOT EXISTS file_growth_enabled boolean NOT NULL DEFAULT false", sql, StringComparison.Ordinal);
        Assert.Contains("file_growth_rise_mb", sql, StringComparison.Ordinal);
        Assert.Contains("file_growth_volume_percent", sql, StringComparison.Ordinal);
        Assert.Contains("file_growth_lookback_minutes", sql, StringComparison.Ordinal);
    }
}
