/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #12180: how many rungs of the shipped ladder a store lacks after a given rung. Above V375 a rung id is a unique id and the list may have gaps,
/// so "the top id minus the rung id" no longer counts the rungs a store applies, and a test that asserts the applied count asks the ladder.
/// </summary>
internal static class LadderCounts
{
    /// <summary>The rungs with an id above <paramref name="version"/>: what a store stamped at <paramref name="version"/> applies.</summary>
    public static int Above(int version) => PgMigrations.Scripts.Count(m => m.Version > version);

    /// <summary>The rungs with an id of <paramref name="version"/> or above: what a store rewound to just below it applies.</summary>
    public static int From(int version) => PgMigrations.Scripts.Count(m => m.Version >= version);
}
