/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// <c>GET /api/triage</c> (#2710): assembles, on read, one alert firing's context from the store. Nothing is written
/// when an alert links here, so a link past retention shows empties, not a 404. Sections reuse the <c>/api/read</c>
/// dispatch so they cannot drift from it (#1562), anchored at the firing instant (#2495). Every step fails into the
/// page body, never a 500. Same auth as the rest of the web surface.
/// </summary>
internal static class DarlingTriageEndpoint
{
    /// <summary>A title, a <c>/api/read</c> read and its fixed query params (wire keys). Server and <c>as_of</c> are added
    /// per request, except on a <paramref name="FleetLevel"/> section, whose read takes no server (#2768).</summary>
    internal sealed record TriageSection(
        string Title, string Read, IReadOnlyDictionary<string, string> Params, bool FleetLevel = false);

    private static TriageSection S(string title, string read, params (string Key, string Value)[] parameters) =>
        Section(title, read, fleetLevel: false, parameters);

    /// <summary>A FLEET-LEVEL section (#2768): a read about the store or fleet, which takes no <c>server</c>. Store
    /// self-alerts fire under a synthetic label or <c>peers.storeName</c> (#3500), with no server to drill into.</summary>
    private static TriageSection F(string title, string read, params (string Key, string Value)[] parameters) =>
        Section(title, read, fleetLevel: true, parameters);

    private static TriageSection Section(
        string title, string read, bool fleetLevel, params (string Key, string Value)[] parameters)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (key, value) in parameters)
        {
            map[key] = value;
        }

        return new TriageSection(title, read, map, fleetLevel);
    }

    /// <summary>Resolution title to firing metric: history records <c>resolution.Title</c>, and its Triage link lands here.
    /// Declared ABOVE <see cref="SectionsByMetric"/>: static initializers run in declaration order.</summary>
    internal static readonly IReadOnlyList<(string Alias, string Canonical)> ResolutionAliases = new[]
    {
        ("CPU Resolved", "High CPU"),
        (AlertFamily.CapacityAtCeilingClearedTitle, AlertFamily.CapacityAtCeilingMetric),
        ("Blocking Cleared", "Blocking Detected"),
        ("Blocking Wait Cleared", "Blocking Wait Time"),
        ("Deadlocks Cleared", "Deadlocks Detected"),
        ("Poison Waits Cleared", "Poison Wait"),
        ("Long-Running Queries Cleared", "Long-Running Query"),
        (PerformanceMonitor.Alerting.PostgresAlertEvaluator.ConnectionSaturationClearedTitle, PerformanceMonitor.Alerting.PostgresAlertEvaluator.ConnectionSaturationMetric),
        (PerformanceMonitor.Alerting.PostgresAlertEvaluator.IdleInTransactionClearedTitle, PerformanceMonitor.Alerting.PostgresAlertEvaluator.IdleInTransactionMetric),
        (PerformanceMonitor.Alerting.PostgresAlertEvaluator.ReplicationLagClearedTitle, PerformanceMonitor.Alerting.PostgresAlertEvaluator.ReplicationLagMetric),
        (PerformanceMonitor.Alerting.PostgresAlertEvaluator.PatroniNoLeaderClearedTitle, PerformanceMonitor.Alerting.PostgresAlertEvaluator.PatroniNoLeaderMetric),
        (PerformanceMonitor.Alerting.PostgresAlertEvaluator.PatroniMemberDownClearedTitle, PerformanceMonitor.Alerting.PostgresAlertEvaluator.PatroniMemberDownMetric),
        (PerformanceMonitor.Alerting.PostgresAlertEvaluator.PgBouncerWaitingClearedTitle, PerformanceMonitor.Alerting.PostgresAlertEvaluator.PgBouncerWaitingMetric),
        (PerformanceMonitor.Alerting.PostgresAlertEvaluator.StorageLowClearedTitle, PerformanceMonitor.Alerting.PostgresAlertEvaluator.StorageLowMetric),
        (PerformanceMonitor.Alerting.WaitPileupEvaluator.ClearedTitle, PerformanceMonitor.Alerting.WaitPileupEvaluator.MetricName),
        ("tempdb Space Resolved", "tempdb Space"),
        ("tempdb Log Space Resolved", "tempdb Log Space"),
        ("tempdb Growth Fit Resolved", "tempdb Growth Fit"),
        ("Volume Free Space Resolved", "Volume Free Space"),
        ("Version Store (PVS) Resolved", "Version Store (PVS)"),
        ("Database File Growth Resolved", "Database File Growth"),
        ("Long-Running Jobs Cleared", "Long-Running Job"),
        ("Database State Resolved", "Database State"),
        ("Forced Plan Failing Resolved", "Forced Plan Failing"),
        /* The store family's recovery edges (#2768). Store Runtime Upgrade has no resolution edge — an
           in-place major upgrade is a one-shot event, not a condition that clears. */
        (DarlingSelfAlertEvaluator.DiskPressureResolvedMetric, DarlingSelfAlertEvaluator.DiskPressureMetric),
        /* #7368: the autovacuum-behind check's recovery. */
        (DarlingSelfAlertEvaluator.AutovacuumBehindResolvedMetric, DarlingSelfAlertEvaluator.AutovacuumBehindMetric),
        /* #8950: the vacuum-stalled check's recovery. */
        (DarlingSelfAlertEvaluator.VacuumStalledResolvedMetric, DarlingSelfAlertEvaluator.VacuumStalledMetric),
        /* #9000: the store growth check's recovery. */
        (DarlingSelfAlertEvaluator.StoreGrowthResolvedMetric, DarlingSelfAlertEvaluator.StoreGrowthMetric),
        ("Store Job Cadence Recovered", DarlingSelfAlertEvaluator.JobCadenceMetric),
        ("Compression Job Recovered", DarlingSelfAlertEvaluator.CompressionJobMetric),
        /* #3816: the other two policy families' recovery edges. The total_failures arm has none — it reports
           an EVENT ("N more failures since the previous sample"), not a condition that clears. */
        (DarlingSelfAlertEvaluator.RefreshJobRecoveredMetric, DarlingSelfAlertEvaluator.RefreshJobStuckMetric),
        (DarlingSelfAlertEvaluator.RetentionJobRecoveredMetric, DarlingSelfAlertEvaluator.RetentionJobStuckMetric),
        /* #8302: a daily rollup behind its source, resolved when it catches up. */
        (DarlingSelfAlertEvaluator.DailyRollupRecoveredMetric, DarlingSelfAlertEvaluator.DailyRollupStaleMetric),
        (DarlingSelfAlertEvaluator.StaleMuteResolvedMetric, DarlingSelfAlertEvaluator.StaleMuteMetric),
        (DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric, DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric),
        /* #5288: the MCP endpoint's certificate alert and its own resolution title. */
        (DarlingSelfAlertEvaluator.McpTlsCertRenewedMetric, DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric),
        /* #4732: the fleet-gate self-alert's resolution. */
        (DarlingSelfAlertEvaluator.FleetGateClearedMetric, DarlingSelfAlertEvaluator.FleetGateMetric),
        /* The store families that landed AFTER #2768 (#3833). Their resolution titles are triage entry
           points exactly like the five edges above — the history row records resolution.Title into
           metric_name — and each was falling to the per-server fallback because nothing folded it onto its
           firing. Their canonicals have no SectionsByMetric entry ON PURPOSE: the fleet-level arm of
           SectionsFor answers them through this same fold, which is what keeps this the last list that has
           to grow (a NEW store family needs its alias here, but no section mapping). */
        (DarlingSelfAlertEvaluator.RetentionHoldClearedMetric, DarlingSelfAlertEvaluator.RetentionHoldMetric),
        (DarlingSelfAlertEvaluator.CustomRuleHealthResolvedMetric, DarlingSelfAlertEvaluator.CustomRuleHealthMetric),
        /* #5654: the external-alert delivery check's recovery. */
        (DarlingSelfAlertEvaluator.ExternalAlertsDeliveredAgainMetric, DarlingSelfAlertEvaluator.ExternalAlertsUndeliveredMetric),
        (DarlingSelfAlertEvaluator.ToastSlackClearedMetric, DarlingSelfAlertEvaluator.ToastSlackMetric),
        /* #11516: the plan content partitions' three conditions. */
        (DarlingSelfAlertEvaluator.PlanContentDefaultRowsClearedMetric, DarlingSelfAlertEvaluator.PlanContentDefaultRowsMetric),
        (DarlingSelfAlertEvaluator.PlanContentExpiryHeldClearedMetric, DarlingSelfAlertEvaluator.PlanContentExpiryHeldMetric),
        (DarlingSelfAlertEvaluator.PlanContentDanglingStampsClearedMetric, DarlingSelfAlertEvaluator.PlanContentDanglingStampsMetric),
        (DarlingSelfAlertEvaluator.CheckpointerPressureRecoveredMetric, DarlingSelfAlertEvaluator.CheckpointerPressureMetric),
        (DarlingSelfAlertEvaluator.StoreSettingsResolvedMetric, DarlingSelfAlertEvaluator.StoreSettingsMetric),
        (DarlingSelfAlertEvaluator.RawPurgeOverHorizonClearedMetric, DarlingSelfAlertEvaluator.RawPurgeOverHorizonMetric),
        (DarlingSelfAlertEvaluator.ComposeHoursStuckClearedMetric, DarlingSelfAlertEvaluator.ComposeHoursStuckMetric),
        (DarlingSelfAlertEvaluator.NotificationChannelRecoveredMetric, DarlingSelfAlertEvaluator.NotificationChannelFailingMetric),
    };

    /// <summary>Store self-alerts that fire under a monitored server's name: the exceptions to
    /// <see cref="IsFleetLevelStoreMetric"/>. Declared above <see cref="SectionsByMetric"/>, whose initializer reads it.</summary>
    internal static readonly IReadOnlyList<string> PerServerSelfMonitorMetrics = new[]
    {
        "Collection Stopped",
        "Capture Down",
        DarlingSelfAlertEvaluator.CostRegressionMetric,
    };

    /// <summary>Exact alert <c>MetricName</c> (plus <see cref="ResolutionAliases"/>) to its reads. Hours are lookback before
    /// the firing instant. An unlisted metric gets <see cref="DefaultSections"/>.</summary>
    internal static readonly IReadOnlyDictionary<string, IReadOnlyList<TriageSection>> SectionsByMetric =
        BuildSectionsByMetric();

    private static Dictionary<string, IReadOnlyList<TriageSection>> BuildSectionsByMetric()
    {
        var map = new Dictionary<string, IReadOnlyList<TriageSection>>(StringComparer.OrdinalIgnoreCase)
        {
            /* "High CPU" fires for BOTH engines since #2719 (the PG alert reuses the same metric name and
               threshold), so the section list carries both engines' CPU reads: the wrong-engine one answers
               with its own not-collected envelope, which the page renders as an honest empty. */
            ["High CPU"] = new[]
            {
                S("CPU utilization", "get_cpu_utilization", ("hours", "4")),
                S("Instance CPU", "get_pg_cpu_utilization", ("hours", "4")),
                S("Top queries by CPU", "get_top_queries_by_cpu", ("hours", "2"), ("top", "10")),
                S("Scheduler pressure", "get_cpu_scheduler_pressure"),
            },
            /* #9501: PostgreSQL only (a serverless target held at its capacity ceiling with low instance CPU), so the reads are the
               PostgreSQL ones: the Performance Insights samples that hold the ACU, CPU and memory figures, and the query shapes. */
            [AlertFamily.CapacityAtCeilingMetric] = new[]
            {
                S("Instance CPU, capacity and memory", "get_pg_cpu_utilization", ("hours", "4")),
                S("Top queries", "get_pg_top_queries", ("hours", "2"), ("limit", "10")),
            },
            ["Blocking Detected"] = new[]
            {
                S("Blocking chains", "get_blocking", ("hours", "4"), ("limit", "20")),
                S("Blocking per minute", "get_blocking_stats", ("hours", "4")),
                S("Active blocking queries", "get_active_queries", ("hours", "1"), ("blocking_only", "true"), ("limit", "25")),
            },
            ["Blocking Wait Time"] = new[]
            {
                S("Blocking chains", "get_blocking", ("hours", "4"), ("limit", "20")),
                S("Lock-wait trend", "get_lock_wait_trend", ("hours", "24")),
                S("Active blocking queries", "get_active_queries", ("hours", "1"), ("blocking_only", "true"), ("limit", "25")),
            },
            ["Deadlocks Detected"] = new[]
            {
                S("Deadlocks", "get_deadlocks", ("hours", "4"), ("limit", "10")),
                S("Deadlock detail", "get_deadlock_detail", ("hours", "4"), ("limit", "3")),
                S("Deadlock trend", "get_deadlock_trend", ("hours", "24")),
            },
            /* "Poison Wait" fires for BOTH engines since #2711 (PostgresAlertEvaluator.PoisonWaitMetric reuses
               the name and thresholds), so this carries both engines' wait reads - the #2719 High CPU shape. */
            ["Poison Wait"] = new[]
            {
                S("Top waits", "get_wait_stats", ("hours", "4"), ("limit", "20")),
                S("PostgreSQL waits", "get_pg_wait_stats", ("hours", "4"), ("limit", "20")),
                S("Waiting tasks", "get_waiting_tasks", ("hours", "1"), ("limit", "25")),
            },
            /* #5641: runnable tasks per scheduler - the queue behind a CPU-bound server - so the reads are the
               scheduler snapshot, CPU, and what is running. */
            ["Runnable Queue"] = new[]
            {
                S("Scheduler pressure", "get_cpu_scheduler_pressure"),
                S("CPU utilization", "get_cpu_utilization", ("hours", "4")),
                S("Active queries", "get_active_queries", ("hours", "1"), ("limit", "25")),
            },
            ["Long-Running Query"] = new[]
            {
                S("Active queries", "get_active_queries", ("hours", "1"), ("limit", "25")),
                S("Completed long queries", "get_long_query_completions", ("hours", "4"), ("limit", "20")),
            },
            /* #10153: the requests piled up on one wait are in the active query snapshots; the waits read shows whether
               the wait is also heavy server-wide, and the waiting tasks show what each task waits on. */
            ["Wait Pile-up"] = new[]
            {
                S("Active queries", "get_active_queries", ("hours", "1"), ("limit", "25")),
                S("Waiting tasks", "get_waiting_tasks", ("hours", "1"), ("limit", "25")),
                S("Top waits", "get_wait_stats", ("hours", "4"), ("limit", "20")),
            },
            ["tempdb Space"] = new[]
            {
                S("tempdb usage trend", "get_tempdb_trend", ("hours", "24")),
                S("Active queries", "get_active_queries", ("hours", "1"), ("limit", "25")),
            },
            ["tempdb Log Space"] = new[]
            {
                S("tempdb usage trend", "get_tempdb_trend", ("hours", "24")),
                S("Active queries", "get_active_queries", ("hours", "1"), ("limit", "25")),
                S("Database sizes", "get_database_sizes"),
                S("Default trace events", "get_default_trace_events", ("hours", "24"), ("limit", "50")),
            },
            ["tempdb Growth Fit"] = new[]
            {
                S("tempdb usage trend", "get_tempdb_trend", ("hours", "24")),
                S("Database sizes", "get_database_sizes"),
                S("Default trace events", "get_default_trace_events", ("hours", "24"), ("limit", "50")),
                S("Active queries", "get_active_queries", ("hours", "1"), ("limit", "25")),
            },
            ["Volume Free Space"] = new[]
            {
                S("Database sizes", "get_database_sizes"),
                S("File IO stats", "get_file_io_stats"),
            },
            ["Version Store (PVS)"] = new[]
            {
                S("PVS state", "get_pvs_stats", ("trend_hours_back", "24")),
                S("Active queries", "get_active_queries", ("hours", "1"), ("limit", "25")),
            },
            ["Database File Growth"] = new[]
            {
                S("Default trace events", "get_default_trace_events", ("hours", "24"), ("limit", "50")),
                S("Database sizes", "get_database_sizes"),
            },
            ["Long-Running Job"] = new[]
            {
                S("Running jobs", "get_running_jobs"),
                S("Active queries", "get_active_queries", ("hours", "1"), ("limit", "25")),
            },
            ["Failed Agent Job"] = new[]
            {
                S("Running jobs", "get_running_jobs"),
                S("Default trace events", "get_default_trace_events", ("hours", "24"), ("limit", "50")),
            },
            ["Forced Plan Failing"] = new[]
            {
                S("Plan corrections", "get_plan_corrections", ("hours", "24"), ("limit", "25")),
                S("Query Store regressions", "get_query_store_regressions", ("hours", "24"), ("limit", "20")),
            },
            ["Database State"] = new[]
            {
                S("Server summary", "get_server_summary"),
                S("Database sizes", "get_database_sizes"),
            },
            /* The AG family (#991): one shape for the whole family — the topology answers all of them. */
            ["AG Replica Disconnected"] = AgSections(),
            ["AG Replica Reconnected"] = AgSections(),
            ["AG Database Suspended"] = AgSections(),
            ["AG Data Movement Resumed"] = AgSections(),
            ["AG Failover"] = AgSections(),
            ["AG Sync Fell Behind"] = AgSections(),
            ["AG Sync Recovered"] = AgSections(),
            /* #12342: the distributed AG link alerts and their recoveries. The AG health read carries the distributed_ags section. */
            ["Distributed AG Link Disconnected"] = AgSections(),
            ["Distributed AG Link Reconnected"] = AgSections(),
            ["Distributed AG Link Not Healthy"] = AgSections(),
            ["Distributed AG Link Recovered"] = AgSections(),
            ["Distributed AG Lag"] = AgSections(),
            ["Distributed AG Lag Recovered"] = AgSections(),
            /* The connect edge (V20): collection health tells whether it is one collector or the box. */
            ["Server Unreachable"] = new[]
            {
                S("Collection health (now)", "get_collection_health"),
                S("Server summary", "get_server_summary"),
            },
            ["Server Restored"] = new[]
            {
                S("Collection health (now)", "get_collection_health"),
                S("Server summary", "get_server_summary"),
            },
            /* The store self-alert family (#2768). These fire under the synthetic
               DarlingSelfAlertEvaluator.StoreServerLabel, which is not a registered target, so the per-server
               reads the fallback used to run could never apply — they rendered three resolver errors on every
               store alert. One shape for the whole family, the AG precedent: get_store_metrics answers all of
               them (total_bytes + daily_growth for disk pressure, the objects[] rows' last_run_duration_ms /
               schedule_interval_ms / duration_vs_cadence_percent for job cadence — the alert's own detail text
               points at that same series — and per-object compression ratios for a stuck compression job),
               and collector cost is what DRIVES the volume all three are downstream of. */
            [DarlingSelfAlertEvaluator.DiskPressureMetric] = StoreSections(),
            [DarlingSelfAlertEvaluator.StoreUpgradeMetric] = StoreSections(),
            /* #5450: a fleet-level event about the whole store's collection, so the same fleet-level sections. */
            [DarlingSelfAlertEvaluator.CollectionGapAtStartMetric] = StoreSections(),
            /* #5450: about the whole store's retained history, so the same fleet-level sections. */
            [DarlingSelfAlertEvaluator.CollectionGapsInHistoryMetric] = StoreSections(),
            [DarlingSelfAlertEvaluator.JobCadenceMetric] = StoreSections(),
            [DarlingSelfAlertEvaluator.CompressionJobMetric] = StoreSections(),
            /* #3816: the same shape for the two families the self-heal now covers and for the failure arm —
               get_store_metrics answers all three (the objects[] background_job rows carry each job's
               last_run_duration_ms, schedule_interval_ms, total_runs and total_failures, which is the series
               the failure alert's own detail text points at), and collector cost is what drives the volume
               they are all downstream of. */
            [DarlingSelfAlertEvaluator.RefreshJobStuckMetric] = StoreSections(),
            [DarlingSelfAlertEvaluator.RetentionJobStuckMetric] = StoreSections(),
            [DarlingSelfAlertEvaluator.DailyRollupStaleMetric] = StoreSections(),
            [DarlingSelfAlertEvaluator.PolicyJobFailingMetric] = StoreSections(),

            /* #3306: the stale-mute alert is the one store-family member whose subject is the CONFIGURATION
               rather than the store's volume, so get_store_metrics answers nothing about it. The rule list is
               the drill-down, with enabled_only=false so a rule that lapsed or was disabled between the
               firing and the click is still visible rather than looking deleted. The alert history is the
               second half: what a stale mute costs is the alerts it suppressed, and a muted alert is still
               RECORDED, so the history is where the suppressed signal actually is. */
            [DarlingSelfAlertEvaluator.StaleMuteMetric] = new[]
            {
                F("Mute rules in force (now)", "get_mute_rules", ("enabled_only", "false")),
                /* 168 hours because that is StaleMuteAge, and it is also this read's own ceiling. */
                F("Recent alerts (a muted alert is still recorded here)", "get_alert_history", ("hours", "168"), ("limit", "50")),
            },

            /* #5654: undelivered external alerts are a delivery problem, not a store-volume one, so get_store_metrics
               answers nothing about them. A give-up is recorded nowhere but the queue, so the history is the trail:
               what DID reach a channel, from the same sources, over the last day. The counts per source and status
               are in the alert detail. */
            [DarlingSelfAlertEvaluator.ExternalAlertsUndeliveredMetric] = new[]
            {
                F("Recent alerts (the sources and counts of what was not delivered are in the alert detail)", "get_alert_history", ("hours", "24"), ("limit", "50")),
            },

            /* #3514: the web-dashboard TLS certificate expiry alert is config/host-shaped like the stale-mute
               one — get_store_metrics answers nothing about it, and renewing the certificate is an out-of-band
               step on the service host. The actionable facts (subject, thumbprint, expiry — or, for the #3517
               not-yet-valid arm of the same metric, the date the window opens) are in the alert detail; the
               history is the firing trail, so the operator can see when the warning began. */
            [DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric] = new[]
            {
                F("Recent alerts (the certificate's subject, thumbprint and validity dates are in the alert detail)", "get_alert_history", ("hours", "168"), ("limit", "50")),
            },

            /* #5288: the MCP endpoint's certificate alert is the web one's twin (mcp.network.tls instead of
               web.network.tls), and answers the same way: renewing the certificate is an out-of-band step on the
               service host, the facts are in the alert detail, and the history is the firing trail. */
            [DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric] = new[]
            {
                F("Recent alerts (the certificate's subject, thumbprint and validity dates are in the alert detail)", "get_alert_history", ("hours", "168"), ("limit", "50")),
            },

            /* PostgreSQL alert family (PostgresAlertEvaluator). */
            ["PostgreSQL Wraparound Risk"] = new[]
            {
                S("Wraparound headroom", "get_pg_wraparound_risk", ("hours", "24")),
                S("Autovacuum health", "get_pg_autovacuum_health", ("hours", "24"), ("limit", "20")),
            },
            ["PostgreSQL Vacuum Horizon Blocked"] = new[]
            {
                S("xmin horizon holders", "get_pg_xmin_horizon", ("hours", "24")),
                S("Session states", "get_pg_session_states", ("hours", "24"), ("limit", "25")),
            },
            ["PostgreSQL Replication Slot Retention"] = new[]
            {
                S("Replication slots", "get_pg_replication_slots", ("hours", "24")),
                S("Replication stats", "get_pg_replication_stats", ("hours", "24"), ("limit", "25")),
            },
            ["PostgreSQL Sequence Exhaustion"] = new[]
            {
                S("Sequence capacity", "get_pg_sequence_capacity", ("hours", "168"), ("limit", "25")),
            },
            /* #12103: the jobs with a failed run, failing first, and the server's own message for the newest failure. */
            ["PostgreSQL pg_cron Job Failed"] = new[]
            {
                S("pg_cron jobs", "get_pg_cron_jobs", ("hours_back", "24"), ("failed_only", "true"), ("limit", "25")),
            },
            ["PostgreSQL WAL Archiving Failing"] = new[]
            {
                S("WAL archiving and disk", "get_pg_disk_usage", ("hours", "24")),
                S("Replication slots", "get_pg_replication_slots", ("hours", "24")),
            },
            /* #12274: the sessions that hold the connections. */
            ["PostgreSQL Connection Saturation"] = new[]
            {
                S("Connections", "get_pg_connections", ("hours", "1"), ("limit", "25")),
                S("Session states", "get_pg_session_states", ("hours", "1"), ("limit", "25")),
            },
            ["PgBouncer Clients Waiting"] = new[]
            {
                S("PgBouncer", "get_pg_bouncer", ("limit", "20")),
                S("Connections", "get_pg_connections", ("hours", "1"), ("limit", "25")),
                S("Session states", "get_pg_session_states", ("hours", "1"), ("limit", "25")),
            },
            ["PostgreSQL Low Storage"] = new[]
            {
                S("Database sizes and WAL", "get_pg_disk_usage", ("hours", "24")),
            },
            ["PostgreSQL Replication Lag"] = new[]
            {
                S("Replication stats", "get_pg_replication_stats", ("hours", "24"), ("limit", "25")),
            },
            ["PostgreSQL Cluster No Leader"] = new[]
            {
                S("Patroni cluster", "get_pg_patroni", ("limit", "20")),
                S("Replication stats", "get_pg_replication_stats", ("hours", "24"), ("limit", "25")),
            },
            ["PostgreSQL Cluster Member Down"] = new[]
            {
                S("Patroni cluster", "get_pg_patroni", ("limit", "20")),
                S("Replication stats", "get_pg_replication_stats", ("hours", "24"), ("limit", "25")),
            },
            ["PostgreSQL Idle In Transaction"] = new[]
            {
                S("Session states", "get_pg_session_states", ("hours", "1"), ("limit", "25")),
                S("xmin horizon holders", "get_pg_xmin_horizon", ("hours", "24")),
            },
        };

        /* Alias AFTER the literals so each resolution title shares its firing metric's exact list. A
           canonical with no entry above is legitimate exactly when the fleet-level arm answers it (#3833) —
           SectionsFor folds the alias through IsFleetLevelStoreMetric and lands on the store sections, so
           copying nothing here still renders the pair identically. A canonical that is NEITHER mapped nor
           fleet-level is a construction error — a typo, or a per-server alias nobody wired — and failing the
           process at type initialization is louder than any test. */
        foreach (var (alias, canonical) in ResolutionAliases)
        {
            if (map.TryGetValue(canonical, out var sections))
            {
                map[alias] = sections;
            }
            else if (!IsFleetLevelStoreMetric(canonical))
            {
                throw new InvalidOperationException(
                    $"ResolutionAliases: '{alias}' folds to '{canonical}', which has no section mapping and " +
                    "is not a fleet-level store metric. Map it, fix the name, or add its family exception.");
            }
        }

        return map;
    }

    private static TriageSection[] AgSections() => new[]
    {
        S("Availability Group health", "get_ag_health"),
        S("Server summary", "get_server_summary"),
    };

    /// <summary>Store self-alert sections (#2768), all fleet-level. <c>get_store_metrics</c> runs twice because the card
    /// table does not render the nested jobs list (#3903).</summary>
    private static TriageSection[] StoreSections() => new[]
    {
        F("Store size and growth", "get_store_metrics", ("days_back", "30")),
        F("Background jobs (failing first, then closest to their cadence)", "get_store_metrics",
            ("days_back", "30"), ("object_kind", StoreSelfMetrics.BackgroundJobObjectKind), ("limit", "25")),
        F("Collector cost (last 7 days, to now)", "get_collector_cost", ("days_back", "7")),
    };

    /// <summary>The fallback for a metric with no mapping — self-alerts, and any metric added after this map.
    /// A summary plus collection health is thin but always valid; the standing collection-log section below
    /// rides alongside on every page.</summary>
    internal static readonly IReadOnlyList<TriageSection> DefaultSections = new[]
    {
        S("Server summary", "get_server_summary"),
        S("Collection health (now)", "get_collection_health"),
    };

    /// <summary>The standing section every triage page ends with, whatever the alert type — what the service
    /// itself was doing around the firing (gaps, YIELDED lock-timeouts, errors) is triage context for all of them.</summary>
    internal static readonly TriageSection CollectionLogSection =
        S("Recent collection log", "get_collection_log", ("hours", "2"), ("limit", "100"));

    /// <summary>Whether the metric NAME is a store alert (#3833). Derived from <see cref="AlertFamily"/> (the
    /// <c>SelfMonitor</c> and <c>Reports</c> families and their resolution titles), so a new store alert needs no
    /// <see cref="SectionsByMetric"/> entry. Keyed on the metric alone, so it is testable without a request.</summary>
    internal static bool IsFleetLevelStoreMetric(string? metricName)
    {
        if (string.IsNullOrWhiteSpace(metricName))
        {
            return false;
        }

        var trimmed = metricName.Trim();

        /* A resolution TITLE is not a delivered metric name, so the census does not know it; the alias table
           already states which firing each one clears, and that firing is what the family is read for. */
        foreach (var (alias, canonical) in ResolutionAliases)
        {
            if (string.Equals(alias, trimmed, StringComparison.OrdinalIgnoreCase))
            {
                trimmed = canonical;
                break;
            }
        }

        foreach (var perServer in PerServerSelfMonitorMetrics)
        {
            if (string.Equals(perServer, trimmed, StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }
        }

        var family = AlertFamily.Of(trimmed);
        return string.Equals(family, AlertFamily.SelfMonitor, StringComparison.Ordinal)
            || string.Equals(family, AlertFamily.Reports, StringComparison.Ordinal);
    }

    /// <summary>The metric's mapped sections, else the store's if fleet-level (#3833), else
    /// <see cref="DefaultSections"/>, which also covers a null or blank metric.</summary>
    internal static IReadOnlyList<TriageSection> SectionsFor(string? metricName)
    {
        if (string.IsNullOrWhiteSpace(metricName))
        {
            return DefaultSections;
        }

        if (SectionsByMetric.TryGetValue(metricName.Trim(), out var sections))
        {
            return sections;
        }

        return IsFleetLevelStoreMetric(metricName) ? s_fleetLevelStoreSections : DefaultSections;
    }

    /// <summary>#8584: the PostgreSQL sections for the firing metrics whose <see cref="SectionsByMetric"/> reads are SQL Server
    /// only (the Cleared aliases fold to the firing name through <see cref="AlertNotebookEndpoint.ResolvedMetricOf"/>). A
    /// PostgreSQL target gets these and none of the SQL Server ones, which would answer "does not apply" about an event the
    /// service itself detected.</summary>
    private static readonly Dictionary<string, IReadOnlyList<TriageSection>> s_postgresSectionsByMetric =
        new Dictionary<string, IReadOnlyList<TriageSection>>(StringComparer.OrdinalIgnoreCase)
        {
            ["Deadlocks Detected"] = new[]
            {
                S("Deadlocks", "get_pg_deadlocks", ("hours", "4"), ("limit", "10")),
                S("Newest deadlock graphs", "get_pg_deadlock_detail", ("limit", "3")),
            },
            ["Blocking Detected"] = new[]
            {
                S("Blocking chains", "get_pg_blocking", ("hours", "4"), ("limit", "20")),
                S("Sessions holding a transaction open", "get_pg_session_states", ("hours", "1"), ("limit", "25")),
            },
            ["Blocking Wait Time"] = new[]
            {
                S("Blocking chains", "get_pg_blocking", ("hours", "4"), ("limit", "20")),
                S("Sessions holding a transaction open", "get_pg_session_states", ("hours", "1"), ("limit", "25")),
            },
            ["Long-Running Query"] = new[]
            {
                S("Long-running sessions", "get_pg_session_states", ("hours", "1"), ("limit", "25")),
            },
        };

    /// <summary>#8584: the PostgreSQL sections for <paramref name="metricName"/> (a firing metric or its Cleared alias), or null
    /// when the metric has none, in which case <see cref="SectionsFor(string?)"/> is the whole answer on every engine.</summary>
    private static IReadOnlyList<TriageSection>? PostgresSectionsFor(string? metricName)
    {
        if (string.IsNullOrWhiteSpace(metricName))
        {
            return null;
        }

        var trimmed = metricName.Trim();
        return s_postgresSectionsByMetric.TryGetValue(AlertNotebookEndpoint.ResolvedMetricOf(trimmed) ?? trimmed, out var sections)
            ? sections
            : null;
    }

    /// <summary>#8584: whether <paramref name="metricName"/> has PostgreSQL sections of its own, so the page pays the registry
    /// read for the server's engine only for these metrics.</summary>
    internal static bool HasEngineSpecificSections(string? metricName) => PostgresSectionsFor(metricName) is not null;

    /// <summary>#8584: the sections for one metric on a server of <paramref name="engine"/>, the way the alert notebooks pick their
    /// cells (#8323, #8553): a PostgreSQL target gets the PostgreSQL sections and no SQL Server one, a SQL Server target the
    /// <see cref="SectionsFor(string?)"/> list unchanged, and an engine that cannot be resolved (<c>null</c>) both sets. A
    /// metric with no PostgreSQL sections returns <see cref="SectionsFor(string?)"/> whatever the engine.</summary>
    internal static IReadOnlyList<TriageSection> SectionsFor(string? metricName, CollectorTargetEngine? engine)
    {
        var sqlServer = SectionsFor(metricName);
        var postgres = PostgresSectionsFor(metricName);
        if (postgres is null || engine is CollectorTargetEngine.SqlServer)
        {
            return sqlServer;
        }

        if (engine is CollectorTargetEngine.PostgreSql)
        {
            return postgres;
        }

        var both = new List<TriageSection>(sqlServer);
        both.AddRange(postgres);
        return both;
    }

    /// <summary>The fleet-level fallback, held as ONE instance so a caller can compare identity the way the
    /// pins compare against <see cref="DefaultSections"/>.</summary>
    private static readonly IReadOnlyList<TriageSection> s_fleetLevelStoreSections = StoreSections();

    /// <summary>Whether <c>server</c> is a store self-alert label (#2768), which would never resolve. Also matches
    /// <c>peers.storeName</c> (#3500) from the ambient <see cref="DarlingPeerDirectory"/>, and keeps the default label so
    /// links sent before an opt-in work. A storeName that shadows a server's name makes that server fleet-level.</summary>
    internal static bool IsFleetLevelStoreServer(string? server)
    {
        if (string.IsNullOrWhiteSpace(server))
        {
            return false;
        }

        var trimmed = server.Trim();
        if (string.Equals(trimmed, DarlingSelfAlertEvaluator.StoreServerLabel, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        var storeName = DarlingPeerDirectory.Current.StoreName;
        return storeName.Length > 0 && string.Equals(trimmed, storeName, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>How far past the firing instant each section's window END sits, so the firing itself — and
    /// its immediate aftermath — is inside the window rather than being its exclusive upper bound.</summary>
    internal static readonly TimeSpan AnchorSlack = TimeSpan.FromMinutes(15);

    /// <summary>How far back from the anchor the alert-history match looks. Generous, because the link's
    /// timestamp is the DELIVERY instant and per-event splits can deliver a batch minutes after the sweep.
    /// Widened to <c>internal</c> so <see cref="AlertNotebookEndpoint"/> (#4222) reuses the SAME family
    /// lookback for its window math rather than copying the constant.</summary>
    internal static readonly TimeSpan AlertMatchLookback = TimeSpan.FromHours(24);

    /// <summary>PURE: turns <c>at</c> into (page anchor, <c>as_of</c>). The read anchor is <c>min(at + slack, now)</c>.
    /// Within a minute of now <c>as_of</c> is omitted, so a skewed clock is not refused as future.</summary>
    internal static (DateTime AnchorUtc, string? AsOf) ResolveAnchor(string? at, DateTime nowUtc)
    {
        if (string.IsNullOrWhiteSpace(at)
            || !DateTime.TryParse(
                at, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var parsed))
        {
            return (nowUtc, null);
        }

        var anchor = DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
        if (anchor > nowUtc)
        {
            anchor = nowUtc;
        }

        var readEnd = anchor + AnchorSlack;
        if (readEnd >= nowUtc - TimeSpan.FromMinutes(1))
        {
            return (anchor, null);
        }

        return (anchor, readEnd.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture));
    }

    /// <summary>Orders rows by how well they fit an alert link's time. A row's time is stamped before its channels post and a link's just
    /// before its own post, so the link's row is the newest one at or before the link. Rows after the link come last, oldest first.
    /// A link's time is cut to the millisecond, and an older link's to the second, so the whole unit counts as "at".</summary>
    internal static int ByLinkTime(DateTime a, DateTime b, DateTime anchor)
    {
        var end = anchor + (anchor.Ticks % TimeSpan.TicksPerSecond == 0 ? TimeSpan.FromSeconds(1) : TimeSpan.FromMilliseconds(1));
        return (a < end, b < end) switch
        {
            (true, true) => b.CompareTo(a),
            (false, false) => a.CompareTo(b),
            (true, false) => -1,
            _ => 1,
        };
    }

    /// <summary>The reads that answer with the ONE newest snapshot at or before <c>as_of</c>. An end past the firing would
    /// show the state after it, so triage and the notebook send these the firing's own time (<see cref="AlertAsOf"/>).</summary>
    internal static readonly IReadOnlySet<string> SnapshotReads =
        new HashSet<string>(StringComparer.Ordinal)
        {
            "get_pg_patroni", "get_cpu_scheduler_pressure", "get_database_sizes", "get_file_io_stats", "get_running_jobs", "get_pvs_stats",
            "get_server_summary", "get_ag_health", "get_pg_deadlock_detail",
        };

    /// <summary>PURE: the <c>as_of</c> of a <see cref="SnapshotReads"/> read. The <c>as_of</c> is cut to the second, so one
    /// second more keeps a snapshot stored in that second. Within a minute of now it is omitted, as in <see cref="ResolveAnchor"/>.</summary>
    internal static string? AlertAsOf(DateTime anchorUtc, DateTime nowUtc)
    {
        var end = anchorUtc + TimeSpan.FromSeconds(1);
        return end >= nowUtc - TimeSpan.FromMinutes(1)
            ? null
            : end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
    }

    /// <summary>The text that finds a sent link's server: its <c>sid</c> when that is a server id, else its <c>server</c> name. An id
    /// is never exchanged for the name, which can belong to another server (#14199).</summary>
    internal static string? LinkServerText(string? server, string? sid) =>
        TriageLink.ParseServerId(sid)?.ToString(CultureInfo.InvariantCulture) ?? server;

    /// <summary>The monitored server of a sent link, for <c>/api/triage</c> and <c>/api/alert-notebook</c>, found by
    /// <see cref="LinkServerText"/>. It checks no server grant: the host refuses both routes to a login held to some servers
    /// (<see cref="DarlingWebEndpoints.SupportsScopedRead"/>).</summary>
    internal static async Task<((int ServerId, string ServerName) resolved, string? error)> ResolveLinkServerAsync(
        NpgsqlDataSource postgres, string? server, string? sid, CancellationToken cancellationToken)
    {
        if (TriageLink.ParseServerId(sid) is not { } serverId)
        {
            var (named, error) = await DarlingServerResolver.ResolveLinkAsync(postgres, server ?? "", cancellationToken);
            return ((named.ServerId, named.ServerName), error);
        }

        var (servers, fault) = await DarlingServerResolver.LoadEnabledOrFaultAsync(postgres, cancellationToken);
        if (fault is not null)
        {
            return (default, fault);
        }

        if (servers.Find(s => s.ServerId == serverId) is not { } row)
        {
            return (default, McpHelpers.Refusal("sid", $"Could not resolve server. No monitored server has the id {serverId}."));
        }

        ReadScope.NoteServer(row.ServerId, row.AddedUtc);
        DarlingWebFailureLog.NoteResolvedServer(row.ServerName);
        return ((row.ServerId, row.ServerName), null);
    }

    /// <summary>The server id whose stored alerts a sent link reads when no monitored server answers to it: the link's own
    /// <c>sid</c>, else the one server its name finds (<see cref="DarlingAlertReader.FindLinkedServerIdAsync"/>). A <c>sid</c> is
    /// never looked up as text, because a display name can hold the same digits (#14199).</summary>
    internal static async Task<int?> LinkedServerIdAsync(
        NpgsqlDataSource postgres, string? sid, string linkServer, DateTime sinceUtc, DateTime untilUtc, CancellationToken cancellationToken) =>
        TriageLink.ParseServerId(sid)
        ?? await DarlingAlertReader.FindLinkedServerIdAsync(postgres, linkServer, sinceUtc, untilUtc, cancellationToken);

    /// <summary>#5506 part 3: the admission route name of <c>/api/triage</c>.</summary>
    internal const string TriageRoute = "triage";

    /// <summary>Maps <c>GET /api/triage</c>, after the auth middleware. <paramref name="analysis"/> only satisfies the
    /// dispatch signature.</summary>
    public static void Map(WebApplication app, NpgsqlDataSource postgres, DarlingAnalysisService analysis, ILogger logger, ReadAdmission? readAdmission = null,
        ReadLatencyRecorder? readLatencyRecorder = null)
    {
        var dispatch = DarlingWebEndpoints.BuildReadDispatch();

        app.MapGet("/api/triage", async (HttpContext context) =>
        {
            var serverQuery = Query(context, "server");
            var sid = Query(context, "sid");
            var linkServer = LinkServerText(serverQuery, sid);
            var metric = Query(context, "metric");
            var dedup = Query(context, "dedup");
            var now = DateTime.UtcNow;
            var (anchor, asOf) = ResolveAnchor(Query(context, "at"), now);
            var alertAsOf = AlertAsOf(anchor, now);

            /* #5506 part 3: the page runs several section reads around its anchor; admitted and recorded as one read of its
               own, so the long-read table learns it. */
            using var readScope = ReadScope.Open(logger);
            using var ticket = await DarlingWebEndpoints.AdmitWebRouteAsync(readAdmission, TriageRoute, ReadWindowBand.OneDay, context, readLatencyRecorder, readScope.Scope);
            if (ticket.Refusal is { } refusal)
            {
                return DarlingWebEndpoints.BusyResult(refusal);
            }

            using var run = new DarlingWebEndpoints.WebRouteRun(readLatencyRecorder, TriageRoute, ReadWindowBand.OneDay, context, readScope.Scope);

            var notes = new JsonArray();

            /* #2768: a store self-alert's server is the store's label — the synthetic StoreServerLabel, or
               #3500's opted-in peers.storeName — which cannot resolve by design either way. Recognise it up
               front and skip resolution rather than reporting a failure the operator can do nothing about —
               the sections this page then runs are fleet-level and take no server.
               Since #3833 the metric NAME is the second, equal arm: it is what decides the sections below, so
               reading it here too keeps the note, the skipped collection log and the section choice on ONE
               answer — and a store alert whose server param was lost or rewritten in transit through a
               channel still renders as the fleet-level alert it is. */
            var fleetLevelStore = IsFleetLevelStoreServer(linkServer) || IsFleetLevelStoreMetric(metric);

            /* Server resolution — a failure is a NOTE, not a 500: the page still renders, with the rows
               of the server the link names in full (#12681) and the sections that need no server. */
            int? serverId = null;
            string? serverName = serverQuery;
            var unresolvedLink = false;
            var registryFaultReported = false;
            if (!fleetLevelStore && !string.IsNullOrWhiteSpace(linkServer))
            {
                var resolveStopwatch = Stopwatch.StartNew();
                try
                {
                    var (resolved, error) = await ResolveLinkServerAsync(postgres, serverQuery, sid, context.RequestAborted);
                    if (error is null)
                    {
                        serverId = resolved.ServerId;
                        serverName = resolved.ServerName;
                        linkServer = resolved.ServerName;
                    }
                    else if (error.StartsWith(DarlingServerResolver.RegistryReadFaultPrefix, StringComparison.Ordinal))
                    {
                        /* #4283 H2: the resolver's OWN store-fault sentence, not the caller's refusal — this is
                           the ONE branch below that can carry ex.Message (via LoadEnabledOrFaultAsync's catch), so
                           it is logged once and answered with the fixed generic/timeout note, never shown raw. */
                        DarlingWebFailureLog.Report(logger, "/api/triage:resolve-server", resolveStopwatch.ElapsedMilliseconds, error, context.RequestAborted);
                        notes.Add((JsonNode)(DarlingWebFailureLog.IsStatementTimeoutSentence(error)
                            ? DarlingWebFailureLog.TimeoutMessage
                            : DarlingWebFailureLog.GenericMessage));
                        unresolvedLink = true;
                        registryFaultReported = true;
                    }
                    else
                    {
                        /* The resolver's miss is the `invalid` envelope since #3739; a note on this page is TEXT,
                           so the sentence is read back out of it rather than the JSON being shown as prose. This
                           is a client-correctable refusal, not a caught exception, so it is NOT #4283's target —
                           the resolver's own validator sentence, never ex.Message. (The resolver's OWN
                           store-fault sentence — the one that DOES carry ex.Message — is handled by the branch
                           above: logged once, never shown raw.) */
                        notes.Add((JsonNode)McpHelpers.ErrorMessageOf(error));
                        unresolvedLink = true;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    /* #4283: a fixed note, never ex.Message — the real text still reaches the service log. This
                       page answers 200 regardless (a degraded note, not a failed response), so only the TEXT
                       changes, not the status. */
                    DarlingWebFailureLog.Report(logger, "/api/triage:resolve-server", resolveStopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                    notes.Add((JsonNode)"Server resolution failed. The service log names what failed.");
                    unresolvedLink = true;
                }
            }

            /* The alert-history match: same-metric rows around the anchor, in link order (ByLinkTime). The link's `at` is
               the delivery instant, so the first row in link order IS this firing whenever the row survived. */
            JsonNode? alert = null;
            var related = new JsonArray();
            var alertHistoryStopwatch = Stopwatch.StartNew();
            try
            {
                var until = anchor + AnchorSlack;
                if (until > now)
                {
                    until = now;
                }

                /* A disabled or removed server's rows still carry its name and id, as the alert notebook reads them (#12681). */
                if (unresolvedLink)
                {
                    serverId = await LinkedServerIdAsync(
                        postgres, sid, linkServer!, anchor - AlertMatchLookback, until, context.RequestAborted);
                }

                /* An external alert with no server of its own reads the no-server bucket (id 0). Any other link with no server
                   reads nothing: a read over every server would show another's row. */
                var historyServerId = unresolvedLink && AlertNotebookEndpoint.IsExternalMetric(metric) ? serverId ?? 0 : serverId;
                var rows = unresolvedLink && historyServerId is null
                    ? new List<DarlingAlertReader.AlertHistoryReadRow>()
                    : await DarlingAlertReader.GetAlertHistoryAsync(
                        postgres, anchor - AlertMatchLookback, until, historyServerId, 200, context.RequestAborted);

                var matched = new List<DarlingAlertReader.AlertHistoryReadRow>();
                foreach (var row in rows)
                {
                    if (string.IsNullOrWhiteSpace(metric)
                        || string.Equals(row.MetricName, metric.Trim(), StringComparison.OrdinalIgnoreCase))
                    {
                        matched.Add(row);
                    }
                }

                matched.Sort((a, b) =>
                    ByLinkTime(a.AlertTime, b.AlertTime, anchor));

                for (var i = 0; i < matched.Count && i < 6; i++)
                {
                    var node = AlertRowNode(matched[i]);
                    if (i == 0)
                    {
                        alert = node;
                    }
                    else
                    {
                        related.Add(node);
                    }
                }

                if (alert is null)
                {
                    notes.Add((JsonNode)(
                        "No matching alert-history row was found near this instant - the row may have aged " +
                        "past retention, or the link predates delivery logging. The sections below still " +
                        "cover the window."));
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* #4283: fixed note, real text to the service log — same reasoning as the resolver catch above. */
                DarlingWebFailureLog.Report(logger, "/api/triage:alert-history", alertHistoryStopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                notes.Add((JsonNode)"Alert-history lookup failed. The service log names what failed.");
            }

            /* The alert-type-relevant sections + the standing collection log, each through the SAME
               /api/read dispatch handler the read surface serves, each failure captured per-section. */
            var sections = new JsonArray();

            /* #8584: a metric with PostgreSQL sections of its own learns the resolved server's engine first, as the alert
               notebooks do (#8323, #8553): one registry read by primary key, paid only for those metrics; a failed read or
               an unresolved server leaves the engine unknown and both sets are listed, never a failed page. */
            CollectorTargetEngine? sectionEngine = null;
            if (HasEngineSpecificSections(metric) && serverId is { } engineServerId)
            {
                sectionEngine = MonitoredEngineKind.EngineOf(
                    await AlertNotebookEndpoint.ReadEngineKindAsync(postgres, engineServerId, logger, context.RequestAborted));
            }

            /* An unresolved link's sections read the registry name of the server its rows belong to, or are left out: the link's
               own text would match part of another server's name, and no server at all picks the only one there is. */
            var sectionServer = serverName;
            var sectionReadFailed = false;
            if (unresolvedLink)
            {
                (sectionServer, sectionReadFailed) = await AlertNotebookEndpoint.ResolveScopeServerAsync(
                    postgres, null, linkServer, serverId, notes, logger, "/api/triage:scope-server",
                    registryFaultReported, context.RequestAborted);
            }

            var leaveOutServerSections = unresolvedLink && sectionServer is null;
            if (leaveOutServerSections && !sectionReadFailed)
            {
                notes.Add((JsonNode)AlertNotebookEndpoint.ServerCellsLeftOutNote);
            }

            foreach (var section in SectionsFor(metric, sectionEngine).Where(s => s.FleetLevel || !leaveOutServerSections))
            {
                var sectionAsOf = SnapshotReads.Contains(section.Read) ? alertAsOf : asOf;
                sections.Add(await RunSectionAsync(section, dispatch, context, postgres, analysis, sectionServer, sectionAsOf, logger));
            }

            /* The standing per-server collection log rides along on every per-server page. It is SKIPPED for a
               fleet-level store alert (#2768): get_collection_log is keyed on a server, so with the synthetic
               label it could only ever answer with the resolver error this fix exists to remove. */
            if (!fleetLevelStore && !leaveOutServerSections)
            {
                sections.Add(await RunSectionAsync(CollectionLogSection, dispatch, context, postgres, analysis, sectionServer, asOf, logger));
            }
            else if (fleetLevelStore)
            {
                notes.Add((JsonNode)(
                    "This is a fleet-level alert about the monitoring store itself, not about a monitored " +
                    "server, so the per-server sections do not apply and are replaced by the store's own " +
                    "size, growth, background-job and collector-cost reads."));
            }

            var body = new JsonObject
            {
                ["metric"] = metric,
                ["server"] = serverName,
                ["server_id"] = serverId,
                ["fleet_level"] = fleetLevelStore,
                ["at"] = anchor.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture),
                ["as_of"] = asOf,
                ["dedup_key"] = dedup,
                ["alert"] = alert,
                ["related_alerts"] = related,
                ["notes"] = notes,
                ["sections"] = sections,
            };

            /* #4348: the page's own body holds the alert row and every section's read, so it is swept whole. */
            run.Complete(ReadOutcome.Ok);
            return DarlingWebStatementSweep.JsonText(body, "/api/triage", logger, 0, context.RequestAborted);
        });
    }

    /// <summary>Runs one section through the real <c>/api/read</c> handler, returning <c>data</c> or a text <c>error</c>.
    /// A caught exception shows a fixed sentence, never <c>ex.Message</c> (#4283). Never throws for a broken section,
    /// and ends quietly if the caller left (#5678).</summary>
    internal static async Task<JsonObject> RunSectionAsync(
        TriageSection section,
        IReadOnlyDictionary<string, DarlingWebEndpoints.ReadToolHandler> dispatch,
        HttpContext requestContext,
        NpgsqlDataSource postgres,
        DarlingAnalysisService analysis,
        string? serverName,
        string? asOf,
        ILogger logger)
    {
        var result = new JsonObject { ["title"] = section.Title, ["read"] = section.Read };

        if (!dispatch.TryGetValue(section.Read, out var handler))
        {
            /* Unreachable while the pinned map↔dispatch test holds; reported honestly if it ever regresses. */
            result["error"] = $"Read '{section.Read}' is not served by this host.";
            return result;
        }

        var stopwatch = Stopwatch.StartNew();
        var route = "/api/triage:" + section.Read;
        try
        {
            var toolContext = new DefaultHttpContext
            {
                RequestAborted = requestContext.RequestAborted,
            };
            toolContext.Request.QueryString = new QueryString(BuildSectionQuery(section, serverName, asOf));

            var raw = await handler(toolContext, postgres, analysis);
            switch (DarlingWebEndpoints.ClassifyToolResponse(raw))
            {
                case DarlingWebEndpoints.ToolResponseKind.JsonPassthrough:
                    result["data"] = JsonNode.Parse(raw);
                    break;
                case DarlingWebEndpoints.ToolResponseKind.ServerError:
                    /* #4283: the tool caught its own exception; the envelope's sentence carries ex.Message and
                       is never shown on this card — logged once instead, same fixed wording ToHttpResult's
                       ServerError arm answers with (this page still answers 200 overall; only the card's text
                       degrades). */
                    var sentence = McpHelpers.ErrorMessageOf(raw);
                    DarlingWebFailureLog.Report(logger, route, stopwatch.ElapsedMilliseconds, sentence, requestContext.RequestAborted);
                    result["error"] = DarlingWebFailureLog.IsStatementTimeoutSentence(sentence)
                        ? DarlingWebFailureLog.TimeoutMessage
                        : DarlingWebFailureLog.GenericMessage;
                    break;
                default:
                    /* Refusal / ClientError: a validator's or resolver's own sentence, client-correctable and
                       never ex.Message — shown as-is, same as the read surface's 400 body. True now specifically
                       because #4283 H2's ClassifyToolResponse reclassifies the resolver's OWN registry-read-fault
                       sentence as ServerError before this arm ever sees it; only a genuine refusal/miss sentence
                       reaches here. */
                    result["error"] = McpHelpers.ErrorMessageOf(raw);
                    break;
            }
        }
        catch (Exception ex) when (requestContext.RequestAborted.IsCancellationRequested)
        {
            /* #5678 round 2: the caller has gone, so whatever the section's tool threw (the read tools resolve the server OUTSIDE
               their own try, so a cancellation, or a connect timeout the driver threw instead of one, leaves the tool) is not a
               broken card: nobody is reading this page. This section ends quietly -- no error text, no Warning or Error line
               (Report with the fired token writes one Debug line). This is what keeps "Never throws" true for a gone caller. */
            DarlingWebFailureLog.Report(logger, route, stopwatch.ElapsedMilliseconds, ex, requestContext.RequestAborted);
            return result;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4283: the binding-layer backstop (a throw, not a tool's own catch) — the real Exception is
               still here, so reported and answered from it directly rather than through the sentence
               classifier, exactly as the /api/read/* loop's own binding-layer catch does. */
            DarlingWebFailureLog.Report(logger, route, stopwatch.ElapsedMilliseconds, ex, requestContext.RequestAborted);
            result["error"] = DarlingWebFailureLog.IsStatementTimeout(ex)
                ? DarlingWebFailureLog.TimeoutMessage
                : DarlingWebFailureLog.GenericMessage;
            return result;
        }

        return result;
    }

    /// <summary>PURE: the synthetic query string one section binds — its fixed params plus the injected
    /// <c>server</c> and <c>as_of</c> (each omitted when absent, so the tool sees its own default). A
    /// <see cref="TriageSection.FleetLevel"/> section never gets the server (#2768): its read does not take
    /// one, and on a store alert the only server available is a label that resolves to nothing.</summary>
    internal static string BuildSectionQuery(TriageSection section, string? serverName, string? asOf)
    {
        var builder = new StringBuilder(64);
        void Append(string key, string value)
        {
            builder.Append(builder.Length == 0 ? '?' : '&')
                .Append(Uri.EscapeDataString(key)).Append('=').Append(Uri.EscapeDataString(value));
        }

        if (!section.FleetLevel && !string.IsNullOrWhiteSpace(serverName))
        {
            Append("server", serverName);
        }

        if (!string.IsNullOrEmpty(asOf))
        {
            Append("as_of", asOf);
        }

        foreach (var (key, value) in section.Params)
        {
            Append(key, value);
        }

        return builder.Length == 0 ? "?" : builder.ToString();
    }

    /// <summary>One alert-history row in the SAME wire shape <c>get_alert_history</c> serves, so the page and
    /// any automation parse one shape whichever surface they read.</summary>
    internal static JsonObject AlertRowNode(DarlingAlertReader.AlertHistoryReadRow row) => new()
    {
        ["alert_time"] = row.AlertTime.ToString("o", CultureInfo.InvariantCulture),
        ["server_id"] = row.ServerId,
        ["server_name"] = row.ServerName,
        ["metric_name"] = row.MetricName,
        ["current_value"] = row.CurrentValue,
        ["current_value_text"] = AlertContextSerializer.FormatHistoryValue(row.MetricName, row.CurrentValue, row.ContextJson),
        ["threshold_value_text"] = AlertContextSerializer.FormatHistoryValue(row.MetricName, row.ThresholdValue, row.ContextJson),
        ["threshold_value"] = row.ThresholdValue,
        /* The flag get_alert_history carries: a row whose alert reports a state, not a measurement, so its stored 0 is not a reading
           and the alert card shows the dash Alert History shows for it. */
        ["state_only"] = AlertMetricClassifier.IsStateOnly(row.MetricName),
        ["alert_sent"] = row.AlertSent,
        ["notification_type"] = row.NotificationType,
        ["send_error"] = row.SendError,
        ["muted"] = row.Muted,
        ["detail_text"] = row.DetailText,
        /* #5642: the fire-time age of the newest sample, read from the persisted context. */
        ["newest_sample"] = AlertNotebookEndpoint.NewestSampleNode(row.ContextJson),
        /* #5654: the source an external alert came from, read from the persisted context; null for every built-in alert. */
        ["external_source"] = AlertContextSerializer.TryReadExternalSource(row.ContextJson),
    };

    /// <summary>The first non-empty value for a query key, or null — the read surface's binding rule, which this
    /// calls rather than restates (#5245: a repeated key is its first value, not the values joined by a comma).</summary>
    internal static string? Query(HttpContext context, string key) =>
        DarlingWebEndpoints.First(context, key);
}
