/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Common
{
    /// <summary>
    /// Classifies alert-history rows by metric name. <see cref="IsResolution"/>, <see cref="IsCritical"/> and
    /// <see cref="IsWarning"/> style the Lite, Viewer and Dashboard grids and the Dashboard badge.
    /// <para>Lite and the Viewer use the last two only as a fallback for rows with no persisted tier
    /// (<c>AlertHistoryRowSeverity</c>, #3539).</para>
    /// <para><see cref="IsStateOnly"/>, <see cref="StateOnlyDisplay"/> and <see cref="FormatHistoryValue"/> are only for
    /// Lite's and Darling's stores, whose NOT NULL double columns hold 0 for a state value. The Dashboard stores strings
    /// and must not use them (#1913).</para>
    /// </summary>
    public static class AlertMetricClassifier
    {
        private const string ExternalPrefix = "External:";
        private const string ExternalResolvedEnding = " Resolved";
        private const string ExternalDeliveredAgain = "External Alerts Delivered Again";
        private const string InstanceRestarted = "Instance Restarted";

        private static readonly string[] s_resolutionWords =
            ["Cleared", "Resolved", "Restored", "Resumed", "Restarted", "Recovered", "Reconnected", "Renewed"];

        /// <summary>
        /// <see cref="IsResolution"/> negated, as a predicate over <paramref name="column"/> (a NOT NULL text column) that PostgreSQL
        /// and DuckDB both run. A rule added to one is added to the other.
        /// </summary>
        public static string NotResolutionSql(string column) =>
            $"(CASE WHEN {column} LIKE '{ExternalPrefix}%' THEN {column} NOT LIKE '%{ExternalResolvedEnding}'"
            + $" WHEN {column} = '{ExternalDeliveredAgain}' THEN FALSE"
            + $" WHEN {column} = '{InstanceRestarted}' THEN TRUE"
            + $" ELSE {string.Join(" AND ", s_resolutionWords.Select(word => $"{column} NOT LIKE '%{word}%'"))} END)";

        /// <summary>
        /// Whether the metric name is a resolution notice, by its suffix (Cleared, Resolved, Restored, Resumed, Restarted,
        /// Recovered, Reconnected, Renewed, #1225). No actionable metric name contains any of these words.
        /// </summary>
        public static bool IsResolution(string? metricName)
        {
            if (string.IsNullOrEmpty(metricName))
                return false;

            /* #5654: an external alert's metric name is External:<source>:<key>, and the key is the other
               service's own spelling, so a fire for a key like "backup_resolved" must not read as a resolution.
               Only the row Darling writes when a clear arrives, "<name> Resolved", is one. The self-alert pair's
               recovery, "External Alerts Delivered Again", has none of the words below and is named here. */
            if (metricName.StartsWith(ExternalPrefix, StringComparison.Ordinal))
                return metricName.EndsWith(ExternalResolvedEnding, StringComparison.Ordinal);

            if (string.Equals(metricName, ExternalDeliveredAgain, StringComparison.Ordinal))
                return true;

            /* #9583 (the alert is #8884): "Instance Restarted" is a Warning fire, an event that says the instance restarted. The word
               "Restarted" below is there for "Agent Restarted", the recovery that follows "Agent Not Running". Named here, as the
               exact name above is, so the fire is styled, counted and badged as the warning it fires at. */
            if (string.Equals(metricName, InstanceRestarted, StringComparison.Ordinal))
                return false;

            return s_resolutionWords.Any(word => metricName.Contains(word, StringComparison.Ordinal));
        }

        /// <summary>
        /// Whether the name is critical (deadlock or poison wait). Poison Wait is graded at fire time (#3539), but old rows
        /// with no stored tier were all CRITICAL.
        /// </summary>
        public static bool IsCritical(string? metricName)
        {
            if (string.IsNullOrEmpty(metricName))
                return false;

            return metricName.Contains("Deadlock", StringComparison.Ordinal)
                || metricName.Contains("Poison", StringComparison.Ordinal);
        }

        /// <summary>
        /// Metrics that are informational by design. Without this the history grids style them amber (#3448).
        /// <para>Must match the INFO arms of <c>AlertSeverity.ForMetric</c> by hand (that class is internal to a dependent
        /// assembly). A test compares both from source (#3476).</para>
        /// </summary>
        public static bool IsInformational(string? metricName) =>
            metricName is "Collector Cost Digest" or "Fleet Sweep Rollup" or "Analysis Singles Digest" or "Daily Health Report"
                or "Store TOAST Slack" or "Store Checkpointer Pressure"
                /* #11516: the sweep of dangling plan content stamps reports a repair already made. */
                or "Store Plan Content Dangling Stamps"
                /* #3816: a policy job that fails and retries is alive — INFO at its fire site, INFO here. */
                or "Store Job Failing";

        /// <summary>
        /// An ordinary warning alert: not a resolution, critical or <see cref="IsInformational"/>. An informational row gets no
        /// highlight, as the grids have no INFO tier.
        /// </summary>
        public static bool IsWarning(string? metricName) =>
            !IsResolution(metricName) && !IsCritical(metricName) && !IsInformational(metricName);

        /// <summary>
        /// What the history grids render in place of a number for a <see cref="IsStateOnly"/> metric
        /// that stored the 0 sentinel (#1846). An em dash — the typographic "no value here", and
        /// distinct from a hyphen, which reads as a minus sign in a numeric column.
        /// </summary>
        public const string StateOnlyDisplay = "—";

        /// <summary>
        /// Formats one stored alert-history double by its metric (#1134) for Lite's and the Viewer's grids (the Dashboard
        /// stores strings). The fallback is <c>:F2</c>, with three significant digits under 0.01, so no full-precision float shows.
        /// </summary>
        public static string FormatHistoryValue(string? metricName, double value) => metricName switch
        {
            /* Percent metrics — CPU/tempdb usage, free space, and the job's "% of average".
               "TempDB Space" is the PRE-RENAME spelling of "tempdb Space" (the tempdb token was
               lowercased across both apps' UI in c0109f34, which changed the metric_name KEY). That
               commit accepted "historical alert-history rows keep the old name", so archived rows still
               carry it — and matching here is ordinal, so those rows were falling through to the bare
               :F2 default and rendering a percentage with no unit. Nothing writes the old name any
               more; it is kept solely so already-stored rows format like the new ones.
               "Collection Falling Behind" (#4732) stores the share of due collector slots that were skipped, and the
               share that fires it (5): both are percentages, and the grid showed them as a bare 97.30 and 5.00. */
            "High CPU" or "Capacity at ceiling" or "tempdb Space" or "tempdb Log Space" or "TempDB Space" or "Volume Free Space" or "Long-Running Job"
                or "Collection Falling Behind" or "Identity Capacity" => $"{value:F1}%",

            /* Poison wait carries milliseconds — since #3539 A4 the wait ACCUMULATED over the ten-minute
               window on both engines (before that, SQL Server's average ms per wait; rows from then still
               render in the same unit, which is why the arm did not change). Long-running query carries
               elapsed minutes. */
            /* #8882: tempdb Growth Fit carries megabytes, not a percentage: the next growth step the volume cannot hold, and the free space on that volume. */
            "tempdb Growth Fit" => $"{value:F0} MB",

            "Poison Wait" => $"{value:F0} ms",

            /* #5641: Runnable Queue carries the window's average runnable tasks per scheduler, and the bar it crossed. */
            "Runnable Queue" => $"{value:F1} per scheduler",

            /* #10153: Wait Pile-up carries the fewest active requests the worst wait type held in any collection of the window, and the bar it crossed. */
            "Wait Pile-up" => $"{value:F0} requests",

            /* #1119: Report Failure carries the failed report executions the message counts. It has no numeric threshold. */
            "Report Failure" => $"{value:F0} failures",
            /* #14043: Agent Alert Fired carries how many firings the message covers. It has no numeric threshold. */
            "Agent Alert Fired" => $"{value:F0} firings",

            /* #5640: Client Timeouts carries the attentions (client cancels and timeouts) per minute over the covered span, and the
               bar it crossed. This leaf assembly cannot see the constant (AlertFamily.ClientTimeoutsMetric), so the name is a
               literal here and a test pins it. */
            "Client Timeouts" => $"{value:F1} per minute",
            "Long-Running Query" => $"{value:F0} m",

            /* #5450: "Collection Gap At Start" carries the whole minutes the service was not collecting before
               this start, and the 15 that gates it: a measurement, so a number with its unit rather than a
               state-only dash. */
            "Collection Gap At Start" => $"{value:F0} m",

            /* #5450: "Collection Gaps In History" carries the whole hours of the audited day that were flagged,
               a count with its unit; the threshold arrives as 0, so it renders "0 h" like the other counts. */
            "Collection Gaps In History" => $"{value:F0} h",

            /* #1839 total blocked wait — seconds, whole (the numeric is already seconds, not ms). */
            "Blocking Wait Time" => $"{value:F0} s",

            /* Count metrics — whole-number event counts. "Custom Alert Rules Unhealthy" (#3304) is the
               fleet-level self-alert whose value is the COUNT of custom rules that are broken or never-firing;
               a whole number like its siblings, not a state, so it renders here rather than joining
               IsStateOnly (its "Custom Alert Rules Recovered" resolution is state-only via IsResolution).
               "Stale Mute Rules" (#3306) is the same shape: the count of mute rules still suppressing alerts
               with no expiry, past every expiry the product offers. "Store Settings Need Attention" (#4215)
               is the same shape again: the count of conditions in force (a last-good fallback, a kept hand
               edit, a rejected value) on a managed store's darling-managed.conf. "Store Autovacuum Behind" (#7368) counts the big tables past 3 times their
               autoanalyze threshold. "Store Vacuum Stalled" (#8950) counts the store tables behind on autovacuum or with it
               cancelled repeatedly. "Collector Cost Digest" (#3443) counts
               the (server, collector) pairs the digest listed; its threshold column is the 0 sentinel the
               NOT NULL column demands, because a report has no threshold, and the alert's own threshold
               STRING says so. "Fleet Sweep Rollup" (#3466) is the digest's shape again: its value is the
               count of sweeps the rollup covered, its threshold column the same 0 sentinel for the same
               stated reason. "Analysis Singles Digest" (#3712) is the third document of that shape: its value
               is the count of distinct uncorroborated findings the digest named. "Notification Channel
               Failing" (#4750) counts a webhook channel's failures in a row. "External Alerts Undelivered" (#5654)
               counts the external alerts the drain gave up on in the last hour. */
            "Blocking Detected" or "Deadlocks Detected" or "Failed Agent Job"
                or "Custom Alert Rules Unhealthy" or "Stale Mute Rules" or "Store Settings Need Attention" or "Store Autovacuum Behind" or "Store Vacuum Stalled"
                or "Collector Cost Digest" or "Fleet Sweep Rollup" or "Analysis Singles Digest" or "Daily Health Report"
                or "Notification Channel Failing" or "External Alerts Undelivered" => $"{value:F0}",

            /* #1846: a state-only metric never had a number — its display value is a role, a connection
               state, a version or the literal "resolved", and the stored double is the 0 sentinel the
               NOT NULL column demands. Render the dash rather than inventing "0.00".

               Gated on value == 0, which is what keeps "Store Disk Pressure" — deliberately NOT
               state-only — rendering its percent-free as a number, INCLUDING a genuine 0 meaning a full
               volume. The gate also lets any metric here graduate to a real measurement later without
               touching the classification: a producer that starts passing a numeric simply shows it. */
            _ when value == 0 && IsStateOnly(metricName) => StateOnlyDisplay,

            /* Two decimals would show a small measurement as 0.00. */
            _ when value != 0 && Math.Abs(value) < 0.01 => $"{value:G3}",

            _ => $"{value:F2}",
        };

        /// <summary>
        /// The text of a measurement in an alert, in the invariant culture: up to three decimals, and three significant digits
        /// for a value other than 0 that is under 0.001, so it never reads 0.
        /// </summary>
        public static string FormatMeasurement(double value) =>
            value.ToString(value != 0 && Math.Abs(value) < 0.001 ? "G3" : "0.###", CultureInfo.InvariantCulture);

        /// <summary>
        /// True when the metric's value is a state, so the stored 0 is a sentinel, not data (#1846). Callers apply it only to
        /// a stored 0, so a real nonzero value still shows. Each listed metric passes an explicit 0 at its fire site, because
        /// the value parser would pick digits out of text (#1881).
        /// <para>Every <see cref="IsResolution"/> name counts. The others are roles, states, reasons, versions or prose.</para>
        /// <para>Never add "Store Disk Pressure": its value is percent free, and 0 means a full volume.</para>
        /// </summary>
        public static bool IsStateOnly(string? metricName)
        {
            if (string.IsNullOrEmpty(metricName))
                return false;

            if (IsResolution(metricName))
                return true;

            /* #5654, the External: family (a submitter's alert, named External:<source>:<key>, AlertFamily.ExternalMetricPrefix).
               A submission may carry a measurement or none, and the drain stores the explicit 0 for one with none, so the
               family joins here under the 0-gate below: a stored 0 reads as no value, any other number is the submitted
               measurement. The cost is a submitted value of exactly 0, which also reads as a dash. The literal is the
               prefix's twin: Common cannot see Notifications, and a Darling.Tests pin holds the two equal. */
            if (metricName.StartsWith(ExternalPrefix, StringComparison.Ordinal))
                return true;

            return metricName switch
            {
                /* Role desc ("PRIMARY"/"SECONDARY"), connected state ("DISCONNECTED"), the
                   suspend_reason_desc, and JudgeSync's prose reason ("Availability Group '…': database …"),
                   respectively — none of them a measurement. */
                "AG Failover"
                    or "AG Replica Disconnected"
                    or "AG Sync Fell Behind"
                    or "AG Database Suspended"
                    /* #12342: the distributed AG link alerts carry a state, a health value and the lag reason prose. */
                    or "Distributed AG Link Disconnected"
                    or "Distributed AG Link Not Healthy"
                    or "Distributed AG Lag"
                    /* The connection-loss reason string ("Login timeout", "Network error", …). */
                    or "Server Unreachable"

                    /* #1846 classified the AG/connection family and stopped there; these two are the same
                       shape and were simply missed. "Capture Down" reports WHICH capture is missing
                       ("Blocking", "Deadlock", "Blocking and Deadlock") against the threshold phrase
                       "session running"; "Agent Not Running" is literally "Stopped" against "Running".
                       Both stored the 0 sentinel from the day they shipped and rendered it as "0.00". */
                    or "Capture Down"
                    or "Agent Not Running"
                    /* #6873: state-only, like the two above. The current value is "3 overdue" against "older than 7 days"; the 0 sentinel is not a measurement. */
                    or "Backup Overdue"
                    or "Log Backup Overdue"
                    or "CHECKDB Overdue"
                    or "Agent Alert Gaps"
                    /* #7646: state-only. The current value is "{database}: {state}" against the expected state; the fire site passes the 0 sentinel. */
                    or "Database State"

                    /* #1881, the metrics that stored a NONZERO number that was not a measurement:

                       "Collection Stopped" — a prose diagnosis against the threshold phrase "collecting".
                       It fires from two structurally different rules and used to store whichever number
                       their sentences happened to lead with: the failure-streak branch's run count, or the
                       staleness branch's minutes. One column, two units. The run count was never data
                       either — the read is LIMITed to the threshold constant and the rule requires the
                       full window, so it is always exactly ConsecutiveFailureThreshold, i.e. the threshold
                       restated. The minutes ARE a measurement, but only the staleness branch has them, and
                       a column that means minutes on one row and nothing on the next is the defect itself.

                       "Compression Job Stuck" — the same split: TimescaleDB's stuck reason is elapsed
                       minutes when a run hung, and a scheduler state with no duration at all when
                       next_start is -infinity.

                       "Store Runtime Upgrade" — the PostgreSQL MAJOR VERSION ("PostgreSQL 18"), on both
                       sides: 18 as the "current value" and 17 as the "threshold". A version is an
                       identity, not a quantity, and nothing about the store's upgrade is measured.

                       "Web TLS Certificate Expiring" (#3514) — the current value is the certificate's expiry
                       DATE ("expires 2026-... (in 10 days)" / "expired 2026-..."), a date rather than a
                       measurement, and the fire site passes the 0 sentinel for both numeric columns.

                       "MCP TLS Certificate Expiring" (#5288) — the same alert for the MCP endpoint's
                       certificate, fired by the same code over the same shape of value. */
                    or "Collection Stopped"
                    or "Compression Job Stuck"
                    or "Store Runtime Upgrade"
                    or "Web TLS Certificate Expiring"
                    or "MCP TLS Certificate Expiring"

                    /* #3816, the same split as "Compression Job Stuck" one family over: a refresh or
                       retention policy's stuck reason is elapsed minutes when a run HUNG and a scheduler
                       state with no duration at all when next_start is -infinity, and both fire sites pass
                       the 0 sentinel for each numeric column. "Store Job Failing" is deliberately NOT here —
                       its current value is how many MORE failures were recorded since the previous sample,
                       which is a real measurement, and a genuine 0 there cannot occur because the arm does
                       not fire without a positive delta. */
                    or "Refresh Job Stuck"
                    or "Retention Job Stuck"
                    /* #8302: a daily rollup behind its source fires with the same state-only sentinel. */
                    or "Daily Rollup Stale"
                    /* #9583: the Instance Restarted fire carries a start-time sentence, not a measurement. It was state-only only
                       by being read as a resolution, which this fix ends, so it is listed; its fire site passes the 0 sentinel. */
                    or "Instance Restarted" => true,
                _ => false,
            };
        }
    }
}
