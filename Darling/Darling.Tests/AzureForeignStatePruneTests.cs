/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #2191: the Azure SQL DB arm of the #2188 per-database state prune.
///
/// <para><b>Why it was unreachable, and why it is not now.</b> The on-prem prune anti-joins
/// <c>database_states</c>, which is an unfiltered <c>sys.databases</c> read — the only list that answers "does
/// this name still exist" without confusing a dropped database for an offline, excluded or unprobeable one.
/// <c>DatabaseStateCollector.AppliesTo</c> is <c>!IsAzureSqlDb</c>, so an Azure server has no such snapshot and
/// the prune correctly no-opped there, leaving <c>planwm:</c> / <c>done:</c> / <c>hole:</c> rows to accumulate.
/// #2191 asked for "an authoritative unfiltered sys.databases read from master, used only on the success
/// path", and rejected the per-cycle enumeration because it filters ONLINE, applies the excluded-database
/// list, and falls back to a single database on a master-access error.</para>
///
/// <para><b>#2220 removed the need for any of that.</b> A registration that names a database now sweeps only
/// that database, so its one legitimate key is derivable from the connection string's own catalog — current by
/// construction, nothing filtered, nothing that can go stale. The question changed from "which databases still
/// exist on the instance" to "which database does this registration own", and the second needs no snapshot.</para>
///
/// <para><b>What it deletes in the field.</b> Mostly #2220's residue: before that fix every Azure registration
/// swept each sibling database and wrote a watermark for it under its own <c>server_id</c>.
/// <c>collector_state</c> carries no retention, so unlike the collected rows those orphans would persist
/// indefinitely instead of ageing out — which is why this matters even though the contamination has stopped.</para>
/// </summary>
public sealed class AzureForeignStatePruneTests
{
    /// <summary>
    /// THE SAFETY PROPERTY. A registration naming no database — or naming <c>master</c>, where a
    /// catalog-less Azure connection lands — is a registration of the logical SERVER, whose legitimate
    /// database set is everything on it. Pruning against a single name there would delete every live
    /// watermark it has, so the caller's gate is <see cref="AzureSweepScope.OwnDatabaseOrEmpty"/> and this
    /// pins that the gate closes for exactly those cases.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("master")]
    [InlineData("MASTER")]
    public void ALogicalServerRegistrationIsNeverPrunedAgainstASingleName(string? catalog)
    {
        Assert.Empty(AzureSweepScope.OwnDatabaseOrEmpty(catalog));
    }

    /// <summary>And it opens for a registration that does name one, which is the case #2191 is about.</summary>
    [Theory]
    [InlineData("db1")]
    [InlineData("Payments")]
    public void ADatabaseNamedRegistrationIsPruned(string catalog)
    {
        Assert.Single(AzureSweepScope.OwnDatabaseOrEmpty(catalog));
    }

    /// <summary>
    /// Both arms iterate the SHARED prefix set, so a prefix cannot be pruned on one target type and left
    /// orphaning on the other — the drift this list exists to prevent.
    /// </summary>
    [Fact]
    public void BothArmsPruneEveryPerDatabasePrefix()
    {
        /* #2312 shrank this from five to three: the planwm:/textwm: watermark families retired with the
           watermarks themselves (the fetches are activity-driven against the store now), and V77 deleted
           their orphaned rows wholesale — a dropped-database prune has nothing left to own there. */
        Assert.Equal(6, QueryStorePerDatabaseState.PrunableKeys.Count);
        Assert.Contains(QueryStorePerDatabaseState.PrunableKeys,
            k => k.Prefix == QueryStoreBackfillState.DoneKeyPrefix);
        Assert.Contains(QueryStorePerDatabaseState.PrunableKeys,
            k => k.Prefix == QueryStoreBackfillState.HoleKeyPrefix);
        Assert.Contains(QueryStorePerDatabaseState.PrunableKeys,
            k => k.Prefix == QueryStoreBackfillState.LostKeyPrefix && k.Owner == QueryStoreBackfillState.StateCollectorName);
        /* #9359: the last landed clamped read, so a restart does not forget it. */
        Assert.Contains(QueryStorePerDatabaseState.PrunableKeys,
            k => k.Prefix == QueryStoreBackfillState.LandedKeyPrefix);
        /* #2312: the open-interval refresh stamp. */
        Assert.Contains(QueryStorePerDatabaseState.PrunableKeys,
            k => k.Prefix == QueryStoreOpenIntervalState.WatermarkKeyPrefix);
        /* #8865: the newest CHECKDB remembered per database, owned by database_protection. */
        Assert.Contains(QueryStorePerDatabaseState.PrunableKeys,
            k => k.Prefix == DatabaseProtectionErrorLogState.CheckKeyPrefix
                && k.Owner == "database_protection"
                && k.Owner == DatabaseProtectionCollector.Instance.Name);

        /* Nothing may sit outside both lists — a server-scoped key added to PrunableKeys by reflex would be
           deleted every cycle. The one member is the drop record of the long-query session older versions shared
           between installs (#4961): its server-scope key is the bare prefix, which a prune that rebuilds keys as
           prefix + database name would delete every cycle. A new member is a decision, so the list is pinned
           whole rather than checked for containment. */
        Assert.Equal(new[] { LegacyLongQuerySession.StateKeyPrefix }, QueryStorePerDatabaseState.NotKeyedByDatabase);
    }
}
