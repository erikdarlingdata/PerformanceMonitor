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

namespace Darling.Tests;

/// <summary>The Viewer's Autovacuum Workers grid rows, built from the stored worker rows without a store.</summary>
public sealed class ViewerPgAutovacuumWorkersGridTests
{
    [Fact]
    public void ABrinSummarizeWorker_IsNotShownAsAVacuum()
    {
        var now = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
        DarlingPgAutovacuumWorkersReader.PgAutovacuumWorkerRow Row(int pid, bool analyze, string? phase) =>
            new(now, pid, "app", null, "public.t", analyze, phase, null, null, null, null, null, null, null, null, false, now, now.AddMinutes(-pid), 3, 3, true, true);

        var rows = PgDisplay.AutovacuumWorkers([Row(3, false, "summarizing BRIN ranges"), Row(2, true, null), Row(1, false, "scanning heap")]);

        Assert.Equal(new[] { "BRIN summarize", "Analyze", "Vacuum" }, rows.Select(r => r.Kind));
    }
}
