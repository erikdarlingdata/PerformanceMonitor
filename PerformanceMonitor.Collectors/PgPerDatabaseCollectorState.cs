/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Every <c>collector_state</c> key a PostgreSQL collector keys by database name (#3153), pruned against the host's own database list.
///
/// <para>Not in <see cref="QueryStorePerDatabaseState"/>: its prune anti-joins <c>collect.database_states</c>, which has no PostgreSQL
/// rows,
/// so it would delete nothing.</para>
///
/// <para>Prune only when the <c>pg_database</c> list is non-empty: a login that cannot read it gets an empty list, and pruning against that
/// would delete every cursor.</para>
///
/// <para>A key must be <c>&lt;prefix&gt;&lt;databaseName&gt;</c>. A server-scoped key belongs in <see cref="NotKeyedByDatabase"/>.
/// <c>CollectorStateContractTests.EveryDeclaredStateKeyPrefixHasAPruneVerdict</c> checks every <c>*KeyPrefix</c>.</para>
/// </summary>
public static class PgPerDatabaseCollectorState
{
    /// <summary>
    /// The (state owner, key prefix) pairs to prune. A prefix under the wrong <c>collector_name</c> silently deletes nothing, so take the
    /// owner from <c>definition.Name</c>, which both hosts write under. Empty because no collector declares
    /// <see cref="ICollectorSchemaInfo.StateKeys"/> (#3234).
    /// </summary>
    public static readonly IReadOnlyList<(string Owner, string Prefix)> PrunableKeys =
        System.Array.Empty<(string Owner, string Prefix)>();

    /// <summary>
    /// PostgreSQL state key prefixes deliberately NOT pruned because they are not keyed by database name. Empty today.
    /// It records the decision so adding a server-scoped key to <see cref="PrunableKeys"/> (deleted every cycle) is not
    /// the obvious fix for a guard failure.
    /// </summary>
    public static readonly IReadOnlyList<string> NotKeyedByDatabase = System.Array.Empty<string>();
}
