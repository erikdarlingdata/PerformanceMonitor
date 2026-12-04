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
/// Every <c>collector_state</c> key query_store owns that is keyed by DATABASE NAME (#2188) — the set both
/// hosts prune when a database is dropped or renamed.
///
/// <para>Nothing ever retired these. The #2022/#2058 backfill worker writes <c>done:</c> and <c>hole:</c>,
/// and while the worker deletes a hole when it SERVICES or expires it, a dropped database will never
/// service one — its hole can never be dug and its tail can never drain. <c>collector_state</c> is a keyed
/// registry rather than a hypertable (pinned by <c>CollectorStateContractTests</c>), so no retention policy
/// caught them either. (The #2164 <c>planwm:</c> and #2150 <c>textwm:</c> watermarks were members of this
/// list until #2312 retired the watermarks themselves — the fetches are activity-driven now, the store is
/// the watermark, and V77 deleted the orphaned rows once.)</para>
///
/// <para><b>Shared rather than one list per host</b>, which is the whole reason this file exists. The two
/// stores prune with different dialects (Postgres anti-join, DuckDB <c>NOT IN</c>) and the SKUs write
/// different subsets. A per-host list would make a new prefix a two-place edit whose omission fails
/// nothing: the rows would simply orphan on one SKU, invisibly, which is the drift this product keeps
/// paying for. Both hosts iterate THIS, so a prefix is pruned everywhere or nowhere — a no-op delete on
/// the SKU that never writes a prefix is the cheap price of that guarantee.</para>
///
/// <para>Membership is a real decision, not a listing of every key: a key must be
/// <c>&lt;prefix&gt;&lt;databaseName&gt;</c>, because both prunes reconstruct it that way to test it against
/// the live database list. A server-scoped key added here would match no database and be deleted on every
/// cycle — see <see cref="NotKeyedByDatabase"/>, which records the keys deliberately left out so the
/// distinction is written down rather than rediscovered.</para>
/// </summary>
public static class QueryStorePerDatabaseState
{
    /// <summary>
    /// The (state owner, key prefix) pairs to prune, in the order the hosts run them. Owner and prefix
    /// travel together because a prefix pruned under the wrong <c>collector_name</c> silently deletes
    /// nothing, which is indistinguishable from having nothing to prune.
    /// </summary>
    public static readonly IReadOnlyList<(string Owner, string Prefix)> PrunableKeys = new[]
    {
        (QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.DoneKeyPrefix),
        (QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix),
        /* #9359: the last clamped read a database landed, so a restart does not forget it. */
        (QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.LandedKeyPrefix),
        /* #2312: the open-interval refresh stamp, per database like the pair above, under its own owner
           because a prefix pruned under the wrong collector name silently deletes nothing. */
        (QueryStoreOpenIntervalState.StateCollectorName, QueryStoreOpenIntervalState.WatermarkKeyPrefix),
        /* #8865: the newest CHECKDB remembered per database, keyed checkdb:<database>. The owner is the
           definition's name, read off it rather than retyped, because a prefix pruned under the wrong
           collector name silently deletes nothing. */
        (DatabaseProtectionCollector.Instance.Name, DatabaseProtectionErrorLogState.CheckKeyPrefix),
        /* #10413: the fingerprint of the plan correction set last shipped in full, keyed pcfp:<database>. The
           owner is the definition's name, read off it rather than retyped, for the same reason. */
        (PlanCorrectionCollector.Instance.Name, PlanCorrectionFingerprintState.FingerprintKeyPrefix),
    };

    /// <summary>
    /// Key prefixes the collectors declare that are deliberately NOT pruned, because a prune cannot rebuild their
    /// keys as <c>&lt;prefix&gt;&lt;databaseName&gt;</c>. The drift guard demands that every declared
    /// <c>*KeyPrefix</c> appear in one list or the other, so a new server-scoped key is a deliberate entry
    /// here rather than a test failure whose obvious "fix" is to add it to <see cref="PrunableKeys"/> and
    /// have it deleted every cycle.
    ///
    /// <para>One member today: <see cref="LegacyLongQuerySession.StateKeyPrefix"/> (#4961), the record that the
    /// long-query session older versions shared between installs was dropped once. The record for server scope is
    /// the bare prefix, so a prune that rebuilds keys as prefix + database name would delete it every cycle, and the
    /// one-time drop would run again each time. An Azure SQL Database's record is one row per database name, and is
    /// kept.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> NotKeyedByDatabase = new[]
    {
        LegacyLongQuerySession.StateKeyPrefix,
    };
}
