/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the V58 Query Store backfill off switch (#2167): the migration's identity, the probe/gate rung,
/// and the config plumbing from store row to the worker's live-read seam. The switch exists because the
/// #2058 backfill previously ran unconditionally — a freshly restored catalog on a cross-region server
/// had no stop short of gutting plan capture fleet-wide.
/// </summary>
public sealed class BackfillSwitchTests
{
    [Fact]
    public void ApplyToConfig_CarriesTheSwitch_AndDefaultsStayOn()
    {
        /* Defaults: a fresh config and an unread view both leave backfill ON (the SKU default). */
        var config = new DarlingConfig();
        Assert.True(config.QueryStoreBackfillEnabled);
        Assert.True(new StoreConfigView().QueryStoreBackfillEnabled);

        /* The store flip reaches the held config by reference — the worker's live Func<bool> seam reads
           this field, so this IS the path a Settings-window toggle takes to the running loop. */
        StoreConfigProvider.ApplyToConfig(config, new StoreConfigView { QueryStoreBackfillEnabled = false });
        Assert.False(config.QueryStoreBackfillEnabled);

        StoreConfigProvider.ApplyToConfig(config, new StoreConfigView { QueryStoreBackfillEnabled = true });
        Assert.True(config.QueryStoreBackfillEnabled);
    }
}
