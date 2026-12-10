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

/// <summary>
/// The Database Resources reads live in <see cref="DarlingFinOpsDatabaseResourcesReader"/>; the viewer keeps its public
/// constants as aliases and delegates both reads to it, so the SQL has one copy.
/// </summary>
public sealed class ViewerFinOpsDatabaseResourcesDelegatesTests
{
    [Fact]
    public void ViewerConstants_EqualTheStorageConstants()
    {
        Assert.Equal(DarlingFinOpsDatabaseResourcesReader.DatabaseResourceUsageSql, ViewerDataService.DatabaseResourceUsageSql);
        Assert.Equal(DarlingFinOpsDatabaseResourcesReader.TopResourceConsumersSql, ViewerDataService.TopResourceConsumersSql);
    }
}
