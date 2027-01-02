/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The rewind ladder (<see cref="RungRewindArtifacts.Ladder"/>) has an entry for the store's newest rung.</summary>
public sealed class RungRewindLadderTests
{
    [Fact]
    public void TheLadderEndsAtTheStoresVersion()
    {
        var newest = RungRewindArtifacts.Ladder.Max(r => r.Version);
        Assert.True(
            newest == StorageVersion.SchemaVersion,
            $"RungRewindArtifacts.Ladder ends at V{newest}, but the store is at V{StorageVersion.SchemaVersion}: add the new rung's entry (version, drop SQL)");
    }
}
