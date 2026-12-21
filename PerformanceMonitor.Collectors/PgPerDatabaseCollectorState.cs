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
/// Every <c>collector_state</c> key a PostgreSQL collector owns that is keyed by database name (#3153), the set the
/// host prunes against the database list its own sweep enumerated.
///
/// <para>Not an entry in <see cref="QueryStorePerDatabaseState"/>: that list is pruned by
/// <c>PruneOrphanedDatabaseStateKeysSql</c>, which anti-joins <c>collect.database_states</c>, a SQL Server snapshot
/// with no rows for a PostgreSQL <c>server_id</c>. A PostgreSQL prefix there would delete nothing, every cycle.</para>
///
/// <para>The live-database source is the sweep's own <c>pg_database</c> enumeration. The host must prune only when that
/// list is non-empty, because an empty list is how a login that cannot read <c>pg_database</c> presents, and pruning
/// against it would delete every cursor on the server.</para>
///
/// <para>A key must be <c>&lt;prefix&gt;&lt;databaseName&gt;</c>, because the prune reconstructs it that way. A
/// server-scoped key belongs in <see cref="NotKeyedByDatabase"/>.
/// <c>CollectorStateContractTests.EveryDeclaredStateKeyPrefixHasAPruneVerdict</c> checks every <c>*KeyPrefix</c> in this
/// assembly.</para>
/// </summary>
public static class PgPerDatabaseCollectorState
{
    /// <summary>
    /// The (state owner, key prefix) pairs to prune. Owner and prefix travel together for the reason
    /// <see cref="QueryStorePerDatabaseState.PrunableKeys"/> gives: a prefix pruned under the wrong
    /// <c>collector_name</c> silently deletes nothing.
    ///
    /// <para>Empty because no collector declares <see cref="ICollectorSchemaInfo.StateKeys"/> (#3234). The class and its
    /// guard stay for the next per-database cursor.</para>
    ///
    /// <para>The owner is the definition's own name: both hosts load and persist under <c>definition.Name</c>, and the
    /// prune must delete under the name the writer used. Read it off the definition so a rename cannot desync the pair.</para>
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
