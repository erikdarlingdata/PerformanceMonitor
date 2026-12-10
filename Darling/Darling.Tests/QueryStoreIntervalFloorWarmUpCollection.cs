/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10258: runs <c>QueryStoreIntervalFloorWarmUpTests</c> outside the parallel pool. The commit-log group test compares the
/// cluster's transaction id counter before and after the warm-up's flush, and any other class's session that takes ids in
/// between moves that counter. The failure-kind tests reset <c>QueryStoreIntervalFloorWarmUp</c>'s process-wide set of warned
/// kinds, which another class that logs a flush failure would otherwise race.
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class QueryStoreIntervalFloorWarmUpCollection
{
    /// <summary>The collection's name.</summary>
    public const string Name = "query-store-interval-floor-warm-up";
}
