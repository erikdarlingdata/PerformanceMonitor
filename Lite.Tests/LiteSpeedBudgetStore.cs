/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11715: a seeded 7-day store of a busy server for the speed budget pass (stub, filled in by the next commit).
/// </summary>
internal static class LiteSpeedBudgetStore
{
    /// <summary>What <see cref="SeedAsync"/> wrote.</summary>
    internal sealed record Seeded(string StorageName, int ServerId, string StorePath, DateTime WindowStartUtc, DateTime WindowEndUtc);

    internal static Task<Seeded> SeedAsync(string dataRoot, DateTime endUtc, CancellationToken cancellationToken = default)
        => throw new NotImplementedException();
}
