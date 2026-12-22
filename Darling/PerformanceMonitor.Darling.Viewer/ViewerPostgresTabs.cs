/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One PostgreSQL inner tab. Panels are declared by collector NAME, so the table is whatever
/// <see cref="ICollectorSchemaInfo.TargetTable"/> says, and the name is also the key
/// <see cref="CollectorEngineCapability.NotCollectedMessage"/> takes.
/// </summary>
/// <param name="InnerTabIndex">Its position in <c>ViewerServerTab.xaml</c>'s <c>InnerTabs</c>.</param>
/// <param name="Id">A stable identifier, shared with the SQL Server registry's deep links (<c>overview</c> means the same on either engine).</param>
/// <param name="Header">The tab strip label, which must match the XAML <c>&lt;TabItem Header=&gt;</c>.</param>
/// <param name="Collectors">Every collector whose stored rows this tab renders, in panel order.</param>
/// <param name="Note">Why these panels sit together, rendered above them. Null for a single-panel tab.</param>
internal sealed record ViewerPostgresTab(
    int InnerTabIndex,
    string Id,
    string Header,
    IReadOnlyList<string> Collectors,
    string? Note);

/// <summary>
/// The PostgreSQL inner-tab registry, the counterpart of the web dashboard's <c>POSTGRES_TABS</c> in
/// <c>server-tabs.js</c> (#2530, #2547). Same tabs, ids and grouping.
///
/// <para>A registry rather than the XAML, because nothing in the XAML is machine-readable enough to ask whether every
/// PostgreSQL collector reaches a screen. <c>ViewerPostgresTabsTests</c> derives the other side from
/// <see cref="CollectorCatalog"/>, so a new PostgreSQL collector turns the pin red naming itself.</para>
///
/// <para>The Aurora-only panel is shown, not hidden. <c>pg_wait_stats</c> gates on <c>CollectorTargetInfo.IsAurora</c>,
/// so on stock PostgreSQL it has no content, and its empty state is the
/// <see cref="CollectorEngineCapability.NotCollectedMessage"/> sentence (#2532). Hiding it would give two PostgreSQL
/// servers in one fleet different tab strips and re-derive a gate the collectors already decide.</para>
/// </summary>
internal static class ViewerPostgresTabs
{
    /// <summary>
    /// The tabs, in strip order. Indices continue the SQL Server run, so both sets keep their fixed indices
    /// and <c>ViewerServerTab</c>'s index constants, which drill-down navigation keys on, do not move.
    /// </summary>
    public static readonly IReadOnlyList<ViewerPostgresTab> All = new[]
    {
        new ViewerPostgresTab(
            ViewerServerTab.PgOverviewInnerTabIndex,
            "overview",
            "Overview",
            new[] { "pg_extension_availability", "pg_server_config", "pg_cpu_utilization", "pg_host_stats" },
            /* No collector of its own: it reports on every one of them, from collection_log joined to the
               catalog.
               That join is the point — a collector gated off for this engine writes NO collection_log row
               at all (pre-dispatch filtering, deliberately, so a permanent gap does not manufacture ~2,880
               fake SUCCESS rows a day), so a grid built from the log alone would show a PostgreSQL
               operator one row short and never mention the missing collector. Derived from the catalog, it
               appears with the reason it is missing. */
            "Every PostgreSQL collector for this server: when it last ran, what it returned, and, for a "
            + "collector this engine cannot run at all, why it never will. The extension panel below is the "
            + "third capability axis and the only one that is ACTIONABLE: engine kind and edition "
            + "are walls, but an extension that is available and not installed is one command away."),

        new ViewerPostgresTab(
            ViewerServerTab.PgActivityInnerTabIndex,
            "activity",
            "Activity",
            /* pg_function_stats (V399, #12757) is placed and not yet drawn: get_pg_top_functions serves it over MCP. */
            new[] { "pg_blocking", "pg_lock_stats", "pg_statement_stats", "pg_database_stats", "pg_kernel_stats", "pg_plan_capture", "pg_deadlocks", "pg_log_events", "pg_instance_events", "pg_instance_metrics", "pg_instance_cluster", "pg_function_stats" },
            /* pg_instance_events and pg_instance_metrics (V367, #12056) are the control plane's own events and the CloudWatch signals of an
               Aurora or RDS instance, and pg_instance_cluster (#12056) is the cluster shape and pending maintenance the web Activity tab and
               get_pg_instance_events serve. All three are drawn under the log events on the Blocking sub-tab (LoadPgInstanceEventsAsync). They are what no database
               connection can see: a failover, a restart, a parameter group change, low local storage. The web Activity tab and
               get_pg_instance_events serve them too.

               pg_database_stats sits under the statement grid rather than on a tab of its own because it
               answers the question the statement grid raises and cannot answer: a statement whose time
               makes no sense from its row count usually spilled, and pg_stat_database's temp counters are
               the only evidence of that we collect. */
            "What ran, what waited on what, and what it cost. Blocking is a periodic SAMPLE rather than an "
            + "event log, so the capture counts above the grid are its denominator: three chains means "
            + "something different in 60 captures than in 4."),

        new ViewerPostgresTab(
            ViewerServerTab.PgVacuumInnerTabIndex,
            "vacuum",
            "Vacuum",
            /* pg_wraparound_tables (V378, #12133) is the 20 oldest relations across all databases, beside the per-database headroom it explains. It is PLACED here and drawn by the panel that follows (#12133); get_pg_wraparound_tables serves it over MCP. */
            new[] { "pg_session_states", "pg_xmin_horizon", "pg_autovacuum_stats", "pg_autovacuum_workers", "pg_wraparound_stats", "pg_wraparound_tables", "pg_plan_capture_readiness" },
            /* One tab, four panels, in causal order. Read separately each of the four looks survivable.

               Session states is FIRST rather than on a tab of its own because it is the link UPSTREAM of
               what was previously the first panel, and the order here is the causal one. pg_xmin_horizon
               names the CLASS of thing holding the horizon — a session, a slot, standby feedback, a
               prepared transaction — and #2540 is the panel that names WHICH session, which is where the
               fix has to be made: the horizon panel can tell an operator the problem is a backend, and
               only this one can tell them which application opened it.

               It also carries the correction the rest of the tab cannot make. A long idle-in-transaction
               session is the shape everybody recognises and it is NOT automatically a cause: measured on a
               live instance, a READ COMMITTED transaction that only read, and one whose UPDATE matched no
               rows, both sat idle in transaction indefinitely holding neither a snapshot nor a transaction
               id. Those sessions starve vacuum of nothing, and a tab that opened with a vacuum backlog
               would have an operator killing them. */
            "One story in four panels: a session holds a transaction open, that transaction holds the xmin "
            + "horizon, the horizon starves vacuum, and vacuum falling behind ends in wraparound. Read on "
            + "their own each of these looks survivable. Only the first panel can name the session, and "
            + "only it says whether that session pins anything at all: an open transaction that holds no "
            + "snapshot and no transaction id costs vacuum nothing, however long it has been idle."),

        new ViewerPostgresTab(
            ViewerServerTab.PgWaitsInnerTabIndex,
            "waits",
            "Waits",
            /* Two instruments for one question, and which of them has rows says what the server
               offers: pg_wait_stats is Aurora-native, pg_wait_sampling is the extension (#2603) that
               brings wait analysis to everything else. */
            new[] { "pg_wait_stats", "pg_wait_sampling", "pg_wait_insights" },
            null),

        new ViewerPostgresTab(
            ViewerServerTab.PgIoInnerTabIndex,
            "io",
            "I/O",
            /* pg_slru_stats (V383, #12136) is PLACED with the write counters and not drawn in the WPF Viewer: get_pg_write_stats serves it as its slru list. Both placement censuses carry the matching placed-not-drawn entry. */
            new[] { "pg_io_stats", "pg_write_stats", "pg_slru_stats", "pg_buffer_usage" },
            /* The write side sits on the I/O tab rather than a tab of its own because it is the same
               subject from the other end. pg_stat_io says WHO issued an I/O and in what context; the write
               panel says whether the server is keeping up with the writes it was given. They also complete
               each other on 17+, where buffers_backend left pg_stat_bgwriter and its successor information
               lives only in pg_stat_io - so on a modern target the two panels together are the answer that
               either alone stopped being. */
            "Two ends of the same subject: what issued the I/O, and whether the server kept up with it. "
            + "The write panel reports the CHANGE across the window rather than the counters' levels, "
            + "because a cumulative total since the last stats reset answers nothing on its own."),

        new ViewerPostgresTab(
            ViewerServerTab.PgReplicationInnerTabIndex,
            "replication",
            "Replication",
            /* pg_standby_stats (V375, #12099) is the standby's own side of replication. It is PLACED here and not drawn in the WPF Viewer: get_pg_standby_stats serves it. Both placement censuses carry the matching placed-not-drawn entry. */
            /* pg_subscription_stats (V372, #12101) is drawn below the standbys as the Logical subscriptions grid (LoadPgSubscriptionsAsync). get_pg_subscriptions and the web Replication tab serve it too. */
            new[] { "pg_replication_slots", "pg_replication_stats", "pg_standby_stats", "pg_subscription_stats" },
            /* Slots and connections are different facts and the tab carries both because either alone
               misleads: a slot with no standby attached is the classic way to fill a disk, and a standby
               streaming without a slot can be cut off the moment the primary recycles WAL it still needed. */
            "Two halves of one question. A SLOT is a promise to retain WAL and exists whether or not "
            + "anybody is attached; a CONNECTION is a standby actually streaming. The connection panel "
            + "reports the worst each standby reached across the window, not just where it is now - a "
            + "replica that falls far behind and recovers looks perfect in any single sample."),

        new ViewerPostgresTab(
            ViewerServerTab.PgStorageInnerTabIndex,
            "storage",
            "Storage",
            /* pg_database_size_stats (V136, #3691) is PLACED here and not yet DRAWN: the per-database size series
               is the Storage tab's question ("where is the space going") asked over time, and its panel lands
               with the object-growth slice. Placing it now keeps the placement census truthful about which
               screen owns it. The tab's note does not mention it (#8564: a development note read as noise
               above the grids). */
            /* pg_disk_usage (V372, #12096, #12097) is the WAL archiver and the disk PostgreSQL itself uses. It is drawn at the bottom of this tab as the Disk Usage grid (LoadPgDiskUsageAsync), and get_pg_disk_usage serves it over MCP. */
            /* pg_index_gaps (V380, #12137) is drawn at the bottom of this tab as the Index Gaps grid (LoadPgIndexGapsAsync). The web Storage tab and get_pg_index_gaps serve it too. */
            /* pg_sequence_capacity (V368, #12052) is drawn at the bottom of this tab as the Sequence Capacity grid (LoadPgSequenceCapacityAsync). The web Activity tab and get_pg_sequence_capacity serve it too. */
            new[] { "pg_table_bloat_stats", "pg_index_usage_stats", "pg_index_bloat", "pg_column_stats", "pg_predicate_stats", "pg_database_size_stats", "pg_sequence_capacity", "pg_disk_usage", "pg_cron_job_runs", "pg_index_gaps" },
            /* One tab, because both panels answer the same question — where is the space going and is it
               earning its keep — and the two remedies compete for the same maintenance window. Bloat is
               deliberately NOT on the Vacuum tab despite being what vacuum lag costs: that tab is the
               CAUSE chain read in causal order, and dropping the damage into the middle of it would break
               the sequence that makes those three panels one story. The bloat panel's own note points back
               at it instead.

               Bloat sits above index usage because it is the more urgent of the two and the more
               dangerous to act on: a bloat percentage is an ESTIMATE and the panel has to say so before
               anyone reads a number off it. */
            "Where the space went, and whether it is earning its keep. An index nothing scans is a candidate, "
            + "never a conclusion: check the constraint and validity columns beside it first. The "
            + "column-statistics panel holds the figures the bloat numbers are computed from, and it answers a "
            + "different question of its own: why the planner chose what it chose."),
    };

    /// <summary>The first PostgreSQL tab's index — what a PostgreSQL server's tab strip selects, since
    /// every index below it belongs to a collapsed SQL Server tab.</summary>
    public static int FirstInnerTabIndex => All[0].InnerTabIndex;

    /// <summary>True when <paramref name="innerTabIndex"/> belongs to this registry.</summary>
    public static bool Owns(int innerTabIndex) => All.Any(t => t.InnerTabIndex == innerTabIndex);

    /// <summary>
    /// A tab's framing note by id. Empty for no note and for an unknown id, because a missing note must not take
    /// a tab down.
    /// </summary>
    public static string NoteFor(string tabId) =>
        All.FirstOrDefault(t => string.Equals(t.Id, tabId, StringComparison.Ordinal))?.Note ?? string.Empty;

    /// <summary>
    /// The store table a declared collector writes, from the collector's own definition. Null for a name the catalog
    /// does not know, which <c>ViewerPostgresTabsTests</c> refuses.
    /// </summary>
    public static string? TableOf(string collectorName) =>
        CollectorCatalog.Find(collectorName)?.TargetTable;

    /// <summary>
    /// Every PostgreSQL collector the catalog ships. The pins compare this with <see cref="All"/> in both directions:
    /// a missing collector is a screen never built, an extra entry is a panel nothing fills.
    /// </summary>
    public static IReadOnlyList<ICollectorSchemaInfo> PostgresCollectors() =>
        CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql)
            .OrderBy(d => d.Name, StringComparer.Ordinal)
            .ToList();
}
