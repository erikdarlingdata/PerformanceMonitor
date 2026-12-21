/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

using System;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Transaction ID and MultiXact ID freeze headroom per database. SQL Server has no counterpart.
/// <para>Transaction ids are 32-bit and wrap. Escalation: an anti-wraparound autovacuum at <c>autovacuum_freeze_max_age</c>,
/// a failsafe mode at <c>vacuum_failsafe_age</c>, warnings near 40M remaining ids, and at 3M remaining the server refuses
/// new transaction ids (writes and DDL stop, reads continue). No failover fixes that, because every replica shares it.</para>
/// <para>MultiXact ids are a second, independent counter that is separately fatal. Row locks by several transactions
/// (<c>SELECT FOR UPDATE</c>/<c>FOR SHARE</c>, foreign-key checks) burn them faster than plain ids. Both live on
/// <c>pg_database</c>, so both are collected here.</para>
/// <para>Not Aurora-gated: it reads only core catalogs. Aurora restarts read replicas as a cluster approaches wraparound,
/// so read availability degrades <i>before</i> the writer goes read-only. That is observed, not collected.</para>
/// </summary>
public sealed class PgWraparoundStatsCollector : PostgresCollectorDefinitionBase<PgWraparoundStatsCollector.Row>
{
    public static PgWraparoundStatsCollector Instance { get; } = new();

    private PgWraparoundStatsCollector()
    {
    }

    public readonly record struct Row(
        string DatabaseName,
        long FrozenXidAge,
        long MinMultiXidAge,
        long AutovacuumFreezeMaxAge,
        long AutovacuumMultixactFreezeMaxAge,
        bool AllowsConnections);

    /// <summary>
    /// The hard ceiling on transaction id age. PostgreSQL stops assigning ids about 3 million short of 2^31. This is the
    /// denominator for percent of the way to a write outage, not to an emergency vacuum (a nearer threshold).
    /// </summary>
    public const long WraparoundCeiling = 2_147_483_648L;

    /// <summary>
    /// The ids PostgreSQL holds back: it stops accepting write transactions with roughly this many unconsumed. Runway is
    /// <see cref="WraparoundCeiling"/> minus this minus the age, which matches the MCP tool's writes-stop point.
    /// </summary>
    public const long StopMargin = 3_000_000L;

    /* Reads pg_database, which is a SHARED catalog: one connection sees every database, so this needs
       no per-database fan-out. Verified readable under pg_monitor on our fleet.

       age()/mxid_age() are the correct comparisons rather than arithmetic on the raw xid, because both
       handle the modular wrap that makes a naive subtraction wrong near the boundary — which is exactly
       the region where being wrong matters.

       datfrozenxid's TOAST caveat: a table's own relfrozenxid can be fine while its TOAST relation's is
       not, and pg_database.datfrozenxid already accounts for both because it is the minimum across all
       relations in the database. Per-relation attribution — which table is holding the floor — is a
       per-database read and belongs in its own collector; this one answers "how much time is left",
       which is the alerting question. */
    private const string QueryText = @"
SELECT
    d.datname                                                        AS database_name,
    age(d.datfrozenxid)::bigint                                      AS frozen_xid_age,
    mxid_age(d.datminmxid)::bigint                                   AS min_multixid_age,
    current_setting('autovacuum_freeze_max_age')::bigint             AS autovacuum_freeze_max_age,
    current_setting('autovacuum_multixact_freeze_max_age')::bigint   AS autovacuum_multixact_freeze_max_age,
    d.datallowconn                                                   AS allows_connections
FROM pg_database AS d
" + /* EVERY database, templates included. The cluster-wide stop limit derives from the oldest datfrozenxid in
   pg_database, so excluding template0/template1 could understate cluster risk by exactly the amount that
   matters — and template0 aging without ever being vacuumed is a real, documented way to get there, typically
   after a major upgrade.

   The per-database autovacuum collector DOES exclude templates, and that is not inconsistent: it needs a
   CONNECTION per database and template0 refuses them (datallowconn = false). This read needs no connection at
   all — pg_database is a SHARED catalog, verified on live Aurora 17.7 where template0's datfrozenxid reads
   fine despite datallowconn = false. allows_connections is already stored, so a consumer can still tell a
   template row apart. */ @"
ORDER BY age(d.datfrozenxid) DESC";

    public override string Name => "pg_wraparound_stats";

    public override string TargetTable => "pg_wraparound_stats";

    /// <summary>Core catalog only — every PostgreSQL target, Aurora or not.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("frozen_xid_age", CollectorColumnType.BigInt),
        new CollectorColumn("min_multixid_age", CollectorColumnType.BigInt),
        new CollectorColumn("autovacuum_freeze_max_age", CollectorColumnType.BigInt),
        new CollectorColumn("autovacuum_multixact_freeze_max_age", CollectorColumnType.BigInt),
        /* Both percentages are stored rather than computed on read, because the DENOMINATORS are
           per-server settings that can change: a stored percentage stays true to the configuration in
           force when it was measured, where recomputing later against today's setting would silently
           rewrite history after someone tunes autovacuum_freeze_max_age. */
        new CollectorColumn("pct_toward_emergency_vacuum", CollectorColumnType.Double),
        new CollectorColumn("pct_toward_wraparound", CollectorColumnType.Double),
        new CollectorColumn("pct_toward_multixact_emergency", CollectorColumnType.Double),
        new CollectorColumn("pct_toward_multixact_wraparound", CollectorColumnType.Double),
        new CollectorColumn("xids_remaining", CollectorColumnType.BigInt),
        new CollectorColumn("multixids_remaining", CollectorColumnType.BigInt),
        new CollectorColumn("allows_connections", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.GetString(0),
                FrozenXidAge: reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                MinMultiXidAge: reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                AutovacuumFreezeMaxAge: reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                AutovacuumMultixactFreezeMaxAge: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                AllowsConnections: !reader.IsDBNull(5) && reader.GetBoolean(5)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas. Age is not a counter that accumulates work — it is a distance from a wall, and it
           falls when autovacuum freezes. A delta would describe the rate of approach, which is
           interesting, but the alertable fact is the LEVEL, and a level is what a trend chart of this
           column already shows. */
        writer
            .Value(row.DatabaseName)
            .Value(row.FrozenXidAge)
            .Value(row.MinMultiXidAge)
            .Value(row.AutovacuumFreezeMaxAge)
            .Value(row.AutovacuumMultixactFreezeMaxAge)
            .Value(Pct(row.FrozenXidAge, row.AutovacuumFreezeMaxAge))
            .Value(Pct(row.FrozenXidAge, WraparoundCeiling))
            .Value(Pct(row.MinMultiXidAge, row.AutovacuumMultixactFreezeMaxAge))
            .Value(Pct(row.MinMultiXidAge, WraparoundCeiling))
            /* To where writes STOP, not to the raw 2^31. PostgreSQL refuses new transactions with about
               3,000,000 ids still on the clock, so counting to the ceiling overstated the runway by that
               margin — and disagreed with the MCP tool's own 99.86% figure, which already accounts for it.
               Clamped at 0 so a database past the stop point reports "none left" rather than a negative. */
            .Value(Math.Max(0, WraparoundCeiling - StopMargin - row.FrozenXidAge))
            .Value(Math.Max(0, WraparoundCeiling - StopMargin - row.MinMultiXidAge))
            .Value(row.AllowsConnections);
    }

    /// <summary>
    /// Percentage of <paramref name="ceiling"/> reached, or 0 when the ceiling is unknown. An unknown denominator must not
    /// manufacture a percentage or an alert.
    /// </summary>
    private static double Pct(long age, long ceiling)
        => ceiling > 0 ? (double)age / ceiling * 100.0 : 0.0;
}
