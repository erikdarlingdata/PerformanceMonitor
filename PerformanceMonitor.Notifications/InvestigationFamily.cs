/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The grain agent investigations group on (#5632): one open request per server, family and 30-minute window.
/// Finer than <see cref="AlertFamily"/>, so blocking and a slow query start two agents.
/// <para><see cref="Other"/> covers custom, external and unmapped alerts. Reports and delivered recoveries never
/// start one (<see cref="Of"/> is null). Analysis findings map by category (<see cref="AnalysisCategoryFamilies"/>).</para>
/// <para>The spellings are the store's: <c>investigation_requests.family</c> has a CHECK on exactly <see cref="All"/>.</para>
/// </summary>
public static class InvestigationFamily
{
    /// <summary>Blocking, lock waits and deadlocks.</summary>
    public const string Blocking = "blocking";

    /// <summary>Slow, regressed or failing queries and plans.</summary>
    public const string QueryPerformance = "query_performance";

    /// <summary>CPU, memory, I/O, tempdb and space.</summary>
    public const string Resources = "resources";

    /// <summary>Database state, availability groups, replication, reachability.</summary>
    public const string Availability = "availability";

    /// <summary>The <see cref="AlertFamily.AgentJobs"/> family.</summary>
    public const string Jobs = "jobs";

    /// <summary>The <see cref="AlertFamily.SelfMonitor"/> family: the monitor's own health.</summary>
    public const string SelfMonitor = "self_monitor";

    /// <summary>What an agent identity may do on a monitored server: its roles, its grants and the identity itself.</summary>
    public const string Security = "security";

    /// <summary>Custom and external alerts, analysis categories the map does not name, and unclassified metrics.</summary>
    public const string Other = "other";

    /// <summary>Every family, in the store CHECK's order.</summary>
    public static readonly IReadOnlyList<string> All = new[] { Blocking, QueryPerformance, Resources, Availability, Jobs, SelfMonitor, Security, Other };

    /// <summary>
    /// The investigation family of each <see cref="AlertFamily.Performance"/> metric in
    /// <see cref="AlertFamily.MetricFamilies"/>. Null is a recovery delivered as an alert: it never starts one. The family
    /// test fails on a performance metric with no entry. Other notification families map whole (<see cref="Of"/>).
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string?> PerformanceMetricFamilies = new Dictionary<string, string?>(StringComparer.Ordinal)
    {
        ["Blocking Detected"] = Blocking,
        ["Blocking Wait Time"] = Blocking,
        ["Deadlocks Detected"] = Blocking,
        ["PostgreSQL Vacuum Horizon Blocked"] = Blocking,

        ["Long-Running Query"] = QueryPerformance,
        ["Forced Plan Failing"] = QueryPerformance,
        /* Not in the issue's draft: a client timeout is a query that ran past its caller's limit. */
        [AlertFamily.ClientTimeoutsMetric] = QueryPerformance,

        ["High CPU"] = Resources,
        /* #9501: capacity held at the configured ceiling with low instance CPU is resource pressure (memory and buffer cache). */
        [AlertFamily.CapacityAtCeilingMetric] = Resources,
        ["Poison Wait"] = Resources,
        /* Not in the draft: the scheduler queue is CPU pressure, read the other way round. */
        ["Runnable Queue"] = Resources,
        /* #10153: requests piled up on one wait are waiting on a shared resource, like Poison Wait. */
        ["Wait Pile-up"] = Resources,
        ["tempdb Space"] = Resources,
        ["tempdb Log Space"] = Resources,
        ["tempdb Growth Fit"] = Resources,
        ["Version Store (PVS)"] = Resources,
        ["Volume Free Space"] = Resources,
        ["Database File Growth"] = Resources,
        /* #6875: an identity column that runs out of values stops every insert into its table, a resource running out like a full volume. */
        ["Identity Capacity"] = Resources,

        ["Agent Permission Escalation"] = Security,
        ["Agent Administrative Grant"] = Security,
        ["Agent Identity Changed"] = Security,
        ["Agent Activity Capture Stopped"] = Security,

        ["Database State"] = Availability,
        /* #8884: an instance that restarted, or wrote a dump, is an availability question first. */
        ["Instance Restarted"] = Availability,
        ["Memory Dumps"] = Availability,
        /* #8890: a corruption or fatal error is an availability question first. */
        ["Severe Error"] = Availability,
        /* #1119: a failed execution is mostly a report dataset query or a data source that failed, so it is read as a query performance question; it is never Other, which the census test reserves for custom and external alerts. */
        ["Report Failure"] = QueryPerformance,
        /* Not in the draft: a missing backup or CHECKDB is a restorability gap, which sits beside Database State. */
        ["Backup Overdue"] = Availability,
        ["Log Backup Overdue"] = Availability,
        ["CHECKDB Overdue"] = Availability,
        ["AG Failover"] = Availability,
        ["AG Replica Disconnected"] = Availability,
        ["AG Sync Fell Behind"] = Availability,
        ["AG Database Suspended"] = Availability,
        ["Distributed AG Link Disconnected"] = Availability,
        ["Distributed AG Link Not Healthy"] = Availability,
        ["Distributed AG Lag"] = Availability,
        ["PostgreSQL Wraparound Risk"] = Availability,
        /* Not in the draft: a slot that holds WAL is a replication health problem before it is a disk one. */
        ["PostgreSQL Replication Slot Retention"] = Availability,
        /* #12052: a key that runs out stops every insert into its table, an outage on a date. */
        ["PostgreSQL Sequence Exhaustion"] = Availability,
        /* #12096: an archiver that cannot ship WAL fills pg_wal until the server stops. */
        ["PostgreSQL WAL Archiving Failing"] = Availability,
        /* #12274: at the ceiling the server refuses new connections, an outage for the next client. */
        ["PostgreSQL Connection Saturation"] = Availability,
        /* #12274: a transaction left open holds the vacuum horizon back, the same family as the horizon alert it feeds. */
        ["PostgreSQL Idle In Transaction"] = Blocking,
        /* #12274: a standby that falls behind holds WAL on its primary and stops being a failover target, the family of the slot alert. */
        ["PostgreSQL Replication Lag"] = Availability,
        /* #12875: a Patroni cluster's leader and members, the replication lag alert's room. */
        ["PostgreSQL Cluster No Leader"] = Availability,
        ["PostgreSQL Cluster Member Down"] = Availability,
        /* #12844: the connection saturation alert's family. */
        ["PgBouncer Clients Waiting"] = Availability,
        /* #12274: the PostgreSQL twin of "Volume Free Space". */
        ["PostgreSQL Low Storage"] = Resources,
        /* Not in the draft: the target cannot be reached. */
        ["Server Unreachable"] = Availability,

        /* The two recoveries the product delivers as alerts (AlertFamily.RecoveryPairs): never an investigation. */
        ["Server Restored"] = null,
        ["AG Replica Reconnected"] = null,
    };

    /// <summary>
    /// The investigation family of an analysis finding, by its category (<c>Analysis: {category} [{hash8}]</c>). The
    /// categories are the analysis graphs' edge and story categories (SQL Server <c>RelationshipGraph</c> and the
    /// PostgreSQL target graph). A category not named here is <see cref="Other"/>. Matched case-insensitively.
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string> AnalysisCategoryFamilies = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
    {
        ["blocking"] = Blocking,
        ["lock_contention"] = Blocking,
        ["deadlocking"] = Blocking,

        ["queries"] = QueryPerformance,
        ["query_performance"] = QueryPerformance,
        ["plans"] = QueryPerformance,
        ["plan_regression"] = QueryPerformance,
        ["parallelism"] = QueryPerformance,
        ["memory_grants"] = QueryPerformance,
        ["temp_spill"] = QueryPerformance,

        ["cpu_pressure"] = Resources,
        ["cpu_spike"] = Resources,
        ["cpu_burn"] = Resources,
        ["thread_exhaustion"] = Resources,
        ["memory_pressure"] = Resources,
        ["host_memory"] = Resources,
        ["io_pressure"] = Resources,
        ["log_io"] = Resources,
        ["latch_contention"] = Resources,
        ["tempdb_pressure"] = Resources,
        ["bloat_growth"] = Resources,
        ["object_growth"] = Resources,
        /* An anomaly is a spike against the server's own baseline in CPU, waits, I/O or latency, so resources is the
           closest family. One caused by blocking or a query story is still reported by the agent that gets it. */
        ["anomaly"] = Resources,
        /* A story's category is its root fact's source (InferenceEngine: rootFact.Source), so these SQL Server fact sources are
           the categories a live run emits. The edge categories above (cpu_pressure and the rest) only match a story whose
           category happens to equal one. config, database_config, coverage, bad_actor, tempdb and waits stay other. */
        ["cpu"] = Resources,
        ["memory"] = Resources,
        ["io"] = Resources,
        ["disk"] = Resources,

        ["jobs"] = Jobs,

        ["ag_health"] = Availability,
        ["replication_risk"] = Availability,
        /* Vacuum that cannot keep up ends in wraparound, which the draft puts in availability. */
        ["vacuum_starvation"] = Availability,
    };

    /// <summary>
    /// The investigation family of a delivered metric name, or null when the alert never starts an investigation (a
    /// report, or a recovery delivered as an alert). Resolution rows are not alerts and are the caller's to skip.
    /// </summary>
    public static string? Of(string metricName)
    {
        ArgumentNullException.ThrowIfNull(metricName);

        if (AlertFamily.RecoveryPairs.ContainsKey(metricName))
        {
            return null;
        }

        /* #6003: the alert about a request no agent took never opens another one, or an agent route matching every metric
           would expire, alert and open again without end. */
        if (string.Equals(metricName, AlertFamily.InvestigationUnansweredMetric, StringComparison.Ordinal))
        {
            return null;
        }

        /* #6551: a change watch's request (metric "Change Watch", opened by the change-watch pass and not by an alert) is a question about
           what a recorded change did to plans and query measures, so it is query performance. A forced-plan change is the common case; a
           configuration change is read through the same query measures. Without this it fell to `other`, next to custom and external
           alerts, and an operator that routes families to agents sent it to the agent that works those. The name is not in the notification
           census (it is not an alert), so it is mapped here and not in PerformanceMetricFamilies. */
        if (string.Equals(metricName, InvestigationTriggerKinds.ChangeWatchMetric, StringComparison.Ordinal))
        {
            return QueryPerformance;
        }

        if (PerformanceMetricFamilies.TryGetValue(metricName, out var named))
        {
            return named;
        }

        if (AlertFamily.TryGetAnalysisCategory(metricName, out var category))
        {
            return AnalysisCategoryFamilies.TryGetValue(category, out var fromCategory) ? fromCategory : Other;
        }

        if (!AlertFamily.MetricFamilies.TryGetValue(metricName, out var notificationFamily))
        {
            /* Custom ("Custom:"), external ("External:"), an analysis name without its hash, and any metric the
               notification census does not name. */
            return Other;
        }

        return notificationFamily switch
        {
            AlertFamily.Reports => null,
            AlertFamily.AgentJobs => Jobs,
            AlertFamily.SelfMonitor => SelfMonitor,
            _ => Other,
        };
    }

    /// <summary>Whether an alert with this metric name can start an investigation (<see cref="Of"/> is not null).</summary>
    public static bool StartsInvestigation(string metricName) => Of(metricName) is not null;
}
