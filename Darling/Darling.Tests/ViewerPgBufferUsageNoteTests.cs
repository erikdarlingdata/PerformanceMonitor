/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13761: the Viewer's empty buffer pool panel names the extension only when the current range's runs were refused for it.</summary>
public sealed class ViewerPgBufferUsageNoteTests
{
    [Fact]
    public void TheExtensionIsNamed_OnlyForACurrentRangeThatWasRefusedForIt()
    {
        var missing = new WatchVerdict(WatchKind.EveryRunFailed, "Every run failed.") { LastStatus = "EXTENSION_MISSING" };

        Assert.Contains("pg_buffercache", ViewerServerTab.BufferUsageEmptyText(missing, endsInThePast: false), StringComparison.Ordinal);
        Assert.DoesNotContain("pg_buffercache", ViewerServerTab.BufferUsageEmptyText(missing, endsInThePast: true), StringComparison.Ordinal);
        Assert.DoesNotContain("pg_buffercache", ViewerServerTab.BufferUsageEmptyText(null, endsInThePast: false), StringComparison.Ordinal);
    }
}
