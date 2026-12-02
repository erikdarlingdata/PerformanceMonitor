/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>The viewer's application-connections SQL constant is the storage reader's constant.</summary>
public sealed class ViewerFinOpsApplicationConnectionsDelegatesTests
{
    [Fact]
    public void TheViewerConstant_EqualsTheStorageReaderConstant()
    {
        Assert.Equal(DarlingFinOpsApplicationConnectionsReader.ApplicationConnectionsSql, ViewerDataService.ApplicationConnectionsSql);
    }
}
