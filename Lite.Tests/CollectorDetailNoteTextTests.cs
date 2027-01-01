/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>get_collection_health's <c>collector_detail_note</c>: each count agrees with its verb, and a group with no collector adds no sentence.</summary>
public sealed class CollectorDetailNoteTextTests
{
    [Fact]
    public void OneCollectorThatNeedsALook_ReadsNeeds_AndNoNotCollectedRowsMeansNoSentenceAboutThem()
    {
        var note = CollectorDetailNote.BuildDefault(healthyCount: 3, healthyZeroCount: 0, shownCount: 4, notCollectedCount: 0, noRunCount: 0);
        Assert.Contains("1 needs a look", note, StringComparison.Ordinal);
        Assert.DoesNotContain("not collected on this server", note, StringComparison.Ordinal);
    }
}
