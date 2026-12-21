/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common
{
    /// <summary>
    /// The single, app-agnostic source of truth for classifying an alert-history row by its metric
    /// NAME. The row-styling predicates (<see cref="IsResolution"/> / <see cref="IsCritical"/> /
    /// <see cref="IsWarning"/>) are used by ALL THREE Alert History grids — Lite's, the Darling
    /// Viewer's and the deprecated Dashboard's — and by the Dashboard sidebar's Alert badge count.
    ///
    /// <para><b>Since #3539 A8e the two SKU grids reach <see cref="IsCritical"/> / <see cref="IsWarning"/>
    /// only as a FALLBACK</b>, through <c>AlertHistoryRowSeverity</c> (Alerting): a row that persisted
    /// the tier the alert fired at (the serializer's <c>Severity</c> member) is styled by that tier, and
    /// the name decides only for rows that carry none — written before the member existed, fired with no
    /// runtime grade, or a resolution. <see cref="IsResolution"/> stays the primary arm it always was: a
    /// resolution is a naming convention, not a tier. The Dashboard still calls the name predicates
    /// directly; its own engine fires presence-flat, so for its rows the name IS the tier.</para>
    ///
    /// Alert classification across this codebase is metric-name based — there is no structural "kind"
    /// field on a row — so this centralizes a string convention that was previously duplicated inline
    /// in Dashboard's AlertsHistoryContent and Lite's AlertHistoryRow, and had drifted: both copies
    /// recognized only the "Cleared"/"Resolved" resolution suffixes and missed "Restored", even though
    /// the UI legend documents "Server Restored" as a resolved/green state (#1225).
    ///
    /// <para><b>The VALUE members below are a narrower set — read this before "fixing" the Dashboard to
    /// use them (#1913).</b> <see cref="IsStateOnly"/>, <see cref="StateOnlyDisplay"/> and
    /// <see cref="FormatHistoryValue"/> apply ONLY to the two stores that persist an alert's value as a
    /// <c>double</c>: Lite's DuckDB <c>config_alert_log</c> and Darling's PostgreSQL one. The em dash
    /// exists because those columns are NOT NULL doubles, so a metric whose value is a state
    /// ("DISCONNECTED", "Blocking and Deadlock") has nowhere to put it and stores a 0 that would render
    /// as "0.00".</para>
    ///
    /// <para>The deprecated Dashboard is <b>structurally immune and deliberately excluded</b>. Its store
    /// (<c>JsonAlertHistoryStore</c>) keeps <c>CurrentValue</c>/<c>ThresholdValue</c> as STRINGS and
    /// discards <c>AlertHistoryRecord</c>'s numeric slots entirely, so its grid renders the producer's
    /// display text verbatim — "Blocking and Deadlock", not a dash. It never coerces, so it never had
    /// the defect, and routing it through <see cref="FormatHistoryValue"/> would mean inventing a
    /// numeric column in order to REPLACE readable text with an em dash. That is a regression, not a
    /// parity fix. The dash is damage control for a lossy store, not the better rendering.</para>
    /// </summary>
    public static class AlertMetricClassifier
    {
        /// <summary>
        /// True when the metric name denotes a resolution / good-news notice — a condition that
        /// previously alerted has cleared — rather than an actionable alert. Recognizes every
        /// resolution suffix the alert engines emit: "&#8230; Cleared", "&#8230; Resolved",
        /// "&#8230; Restored" (e.g. Blocking Cleared, CPU Resolved, Capture Restored, Server Restored),
        /// plus "&#8230; Resumed", "&#8230; Restarted", "&#8230; Recovered", "&#8230; Reconnected" and
        /// "&#8230; Renewed".
        ///
        /// Those middle four were the same #1225 drift one layer down: Darling's self-alert recoveries have
        /// been emitting "Collection Resumed", "Agent Restarted" and "Compression Job Recovered" — genuine
        /// resolution rows, written by the very same <c>RecordResolutionAsync</c> path as the recognized
        /// "Capture Restored" — and every one of them was landing in the history grids styled as a live
        /// actionable alert, because the suffix list had never caught up with the alerts. The AG family
        /// (#991) adds "AG Replica Reconnected", "AG Sync Recovered" and "AG Data Movement Resumed", and the
        /// web-dashboard TLS certificate expiry self-alert (#3514) adds "&#8230; Renewed" ("Web TLS
        /// Certificate Renewed", the natural word for a certificate replaced before it lapsed), so the list is
        /// completed here rather than emitting an unrecognized suffix.
        ///
        /// No actionable metric name in either app contains any of these words, so widening the match
        /// cannot turn a real alert green.
        /// </summary>
        public static bool IsResolution(string? metricName)
        {
            if (string.IsNullOrEmpty(metricName))
                return false;

            /* #5654: an external alert's metric name is External:<source>:<key>, and the key is the other
               service's own spelling, so a fire for a key like "backup_resolved" must not read as a resolution.
               Only the row Darling writes when a clear arrives, "<name> Resolved", is one. The self-alert pair's
               recovery, "External Alerts Delivered Again", has none of the words below and is named here. */
            if (metricName.StartsWith("External:", StringComparison.Ordinal))
                return metricName.EndsWith(" Resolved", StringComparison.Ordinal);

            if (string.Equals(metricName, "External Alerts Delivered Again", StringComparison.Ordinal))
                return true;

            /* #9583 (the alert is #8884): "Instance Restarted" is a Warning fire, an event that says the instance restarted. The word
               "Restarted" below is there for "Agent Restarted", the recovery that follows "Agent Not Running". Named here, as the
               exact name above is, so the fire is styled, counted and badged as the warning it fires at. */
            if (string.Equals(metricName, "Instance Restarted", StringComparison.Ordinal))
                return false;

            return metricName.Contains("Cleared", StringComparison.Ordinal)
                || metricName.Contains("Resolved", StringComparison.Ordinal)
                || metricName.Contains("Restored", StringComparison.Ordinal)
                || metricName.Contains("Resumed", StringComparison.Ordinal)
                || metricName.Contains("Restarted", StringComparison.Ordinal)
                || metricName.Contains("Recovered", StringComparison.Ordinal)
                || metricName.Contains("Reconnected", StringComparison.Ordinal)
                || metricName.Contains("Renewed", StringComparison.Ordinal);
        }

        /// <summary>
        /// True when the metric name denotes a critical-severity alert (deadlock or poison wait),
        /// used for row emphasis in the history grids. Mirrors the long-standing inline convention.
        ///
        /// <para>"Poison" stays here although Poison Wait is GRADED at both engines' fire sites now (#2711,
        /// #3539 A4), because this predicate is what a row with NO persisted tier is styled by, and every
        /// SQL Server Poison Wait row written before #3539 A4 was a presence-flat CRITICAL fire — so red is
        /// the faithful replay for exactly the rows that still reach this by name. A graded row never
        /// does: <c>AlertHistoryRowSeverity</c> reads its tier first (#3539 A8e).</para>
        /// </summary>
        public static bool IsCritical(string? metricName)
        {
            if (string.IsNullOrEmpty(metricName))
                return false;

            return metricName.Contains("Deadlock", StringComparison.Ordinal)
                || metricName.Contains("Poison", StringComparison.Ordinal);
        }

        /// <summary>
        /// True for the metrics that are informational BY DESIGN — reports to read, not conditions to
        /// act on. These are the deliberate INFO arms of <c>AlertSeverity.ForMetric</c> (#3443's
        /// collector-cost digest and #3466's fleet sweep rollup), which is the surface email and
        /// webhooks style from; the pins beside those arms exist so no fall-through sweep ever
        /// "corrects" them into WARNING. This list is that same declaration for the surface THIS class
        /// styles: the Alert History grids in both apps (Lite's <c>AlertsHistoryTab</c> and the Darling
        /// Viewer's) derive their row's <c>IsWarning</c> from <see cref="IsWarning"/>, so without a
        /// carve-out here the very rows the severity map keeps blue on purpose arrive in the one grid an
        /// operator actually reads wearing the same amber "needs attention" highlight as a live alert —
        /// the INFO design undone through an untouched second classifier (#3448 review).
        ///
        /// <para>The two lists must stay in step by hand, because they cannot by reference:
        /// <c>AlertSeverity</c> is internal to the Notifications assembly, which references this one.
        /// The from-source census beside <c>CollectorCostDigest_IsInfoBlueOnPurpose</c> is what holds
        /// them there: it reads <c>ForMetric</c>'s deliberate INFO arms out of that method's SOURCE and
        /// this method's names out of THIS file's, and asserts set-equality — so a third INFO arm
        /// declared there fails the census even when both this list and the behavior theory's
        /// InlineData rows were forgotten, the both-forgotten hole an InlineData theory structurally
        /// cannot close (#3476 review).</para>
        ///
        /// <para>#3783 adds the first two CONDITIONS to the list — the store's own TOAST slack and checkpointer
        /// pressure. They are entered and left (each writes a resolution row) but are INFO by design all the
        /// same: a maintenance-window reclaim and a WAL-sizing decision are the maintainer's to weigh, not the
        /// on-call's to act on tonight, and a history grid that highlighted them amber would tell the operator
        /// otherwise.</para>
        /// </summary>
        public static bool IsInformational(string? metricName) =>
            metricName is "Collector Cost Digest" or "Fleet Sweep Rollup" or "Analysis Singles Digest" or "Daily Health Report"
                or "Store TOAST Slack" or "Store Checkpointer Pressure"
                /* #11516: the sweep of dangling plan content stamps reports a repair already made. */
                or "Store Plan Content Dangling Stamps"
                /* #3816: a policy job that fails and retries is alive — INFO at its fire site, INFO here. */
                or "Store Job Failing";

        /// <summary>
        /// True for an ordinary (warning-severity) alert: actionable, neither a resolution notice nor
        /// critical — nor one of the <see cref="IsInformational"/> reports, whose exclusion leaves NO
        /// predicate true, so no history-grid DataTrigger fires and the row renders in the default
        /// chrome. That is deliberate: the grids have no INFO tier, and unhighlighted IS the
        /// informational treatment — the row that asks for nothing gets styled like it.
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
        /// Renders one stored alert-history double with the unit and precision that match its metric
        /// (#1134), for the Value and Threshold columns of the two grids whose stores are double-typed:
        /// Lite's and the Darling Viewer's. The deprecated Dashboard's is string-typed and does not call
        /// this — see the class summary for why that is correct rather than a gap.
        ///
        /// <para>This lived as two copies — Lite's <c>AlertHistoryRow.FormatValue</c> and the Darling
        /// Viewer's, the second one carrying the comment "Copied from Lite's ... so both grids read
        /// identically". They had stayed identical, but by hand: every metric added since had to be
        /// added twice, and the #1846 dash arm below is now load-bearing rather than cosmetic, because
        /// #1881 made the producers guarantee the 0 sentinel it keys on. Two copies of a rule that
        /// decides whether a full disk shows "0.00" or "no value" is one copy too many.</para>
        ///
        /// <para>The fallback is <c>:F2</c> and never <c>:G</c>, so an unmapped metric — an
        /// "Analysis: &lt;category&gt; [&lt;hash&gt;]" finding severity, say — cannot render as a raw
        /// full-precision float (the reported Volume Free Space 0.9746057751382348).</para>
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

            _ => $"{value:F2}",
        };

        /// <summary>
        /// True when the metric's "current value" is a STATE, not a measurement — so the double stored
        /// in the NOT NULL <c>current_value</c>/<c>threshold_value</c> columns is a sentinel rather than
        /// data, and rendering it as "0.00" invents a number the alert never had (#1846).
        ///
        /// <para>Callers apply it ONLY to a stored 0 — a nonzero value on one of these metrics means some
        /// future producer started passing a real numeric, and that number is shown rather than hidden
        /// behind a dash.</para>
        ///
        /// <para><b>The producers now guarantee the 0 rather than happening to store one (#1881).</b>
        /// #1846 shipped this list read-side only and left the write side to luck: producers hand the
        /// stores a display STRING, and <c>AlertValueParser.ParseOrDefault</c> returns 0 only when that
        /// string carries no digit at all. That parser scans to the first digit ANYWHERE rather than
        /// requiring a leading number, so the guarantee was never real — "AG Sync Fell Behind" spells the
        /// lag seconds into its prose, "Server Unreachable" carries whatever number the driver put in its
        /// error message, and ANY of them can pick a digit out of an object name ("SQL01", "Sales2024").
        /// Every metric named below now passes an explicit 0 at its fire site, so membership here and a
        /// stored 0 mean the same thing instead of merely correlating. The 0-gate stays as the read-side
        /// half of the contract: it is what lets a metric graduate to a real measurement later without
        /// touching this list.</para>
        ///
        /// <para>Two families, both verified at their fire sites rather than assumed:</para>
        /// <list type="bullet">
        /// <item><b>Every resolution notice</b>, via <see cref="IsResolution"/>. Darling's
        /// <c>BuildResolutionRecord</c> hardcodes <c>CurrentValueText: "resolved"</c> and
        /// <c>ThresholdValueText: ""</c> with both numerics null, for BOTH its own self-alert recoveries
        /// (Collection Resumed, Capture Restored, Agent Restarted, Store Disk Pressure Resolved,
        /// Compression Job Recovered) and the shared engine's resolution callback (CPU Resolved, Blocking
        /// Cleared, Blocking Wait Cleared, Deadlocks Cleared, Poison Waits Cleared, Long-Running Queries
        /// Cleared, tempdb Space Resolved, Volume Free Space Resolved, Long-Running Jobs Cleared). Reusing
        /// the classifier instead of listing those fourteen is deliberate: a fifteenth resolution metric
        /// gets the right rendering for free, which is the drift this class exists to stop. It also
        /// absorbs four of the AG/connection metrics below — "Server Restored", "AG Replica Reconnected",
        /// "AG Sync Recovered" and "AG Data Movement Resumed" are resolutions by name.</item>
        /// <item><b>The actionable state metrics</b> enumerated here, whose value is a role, a connection
        /// state, a suspend reason, a version, or a prose explanation.</item>
        /// </list>
        ///
        /// <para><b>"Store Disk Pressure" is the one metric that must NEVER be added.</b> Its value is
        /// percent-free, which is a genuine measurement, and a genuine 0 there means a FULL volume — the
        /// single reading an operator most needs to see as a number. It is the only self-alert whose
        /// threshold text is a real bound ("10% free") rather than an English phrase, which is the tell
        /// that separates it from everything listed below; it passes its percent-free explicitly as of
        /// #1881, so it no longer depends on the parser finding it either.</para>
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
            if (metricName.StartsWith("External:", StringComparison.Ordinal))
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
