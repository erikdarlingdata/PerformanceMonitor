/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Severity tier an alert site can force, independent of the metric-name map, for metrics whose
/// seriousness is graded at runtime rather than fixed (e.g. "Volume Free Space": WARNING below the
/// configured threshold, CRITICAL when critically low — #1136). Carried on
/// <see cref="AlertContext.SeverityOverride"/>; <c>null</c> falls back to the per-metric map.
/// </summary>
public enum AlertSeverityLevel
{
    Warning,
    Critical
}

/// <summary>
/// Single source of truth for per-metric alert severity styling: accent/hex color, badge text,
/// and the webhook emoji. Both the email body (<see cref="EmailTemplateBuilder"/>) and the
/// webhook payloads (<see cref="WebhookAlertService"/>) consume this so the two maps cannot
/// drift apart (adding a metric to one and forgetting the other was a real foot-gun).
/// </summary>
internal static class AlertSeverity
{
    /// <summary>The tier a notification route's severity filter sees for an alert (#6928): the tier graded at the fire site
    /// when it carries one, else the metric's own badge (red is Critical, every other badge is Warning).
    /// <para>#8525: a recovery the product delivers as an alert of its own (<see cref="AlertFamily.RecoveryPairs"/>) has no tier
    /// of its own, its badge is RESOLVED green, so with no tier handed in it routes exactly as a tierless firing of the name it
    /// closes does: one badge rule for both edges, and the recovery lands where that firing did. The tier the firing was in fact
    /// delivered at comes in through <see cref="RouteTierOf"/> when the sender has it on record.</para></summary>
    public static AlertSeverityLevel RouteLevelOf(string metricName, AlertSeverityLevel? overrideLevel)
    {
        if (overrideLevel is { } fireSite)
        {
            return fireSite;
        }

        if (AlertFamily.RecoveryPairs.TryGetValue(metricName, out var firing))
        {
            return RouteLevelOf(firing, null);
        }

        return ForMetric(metricName).HexColor == "#DC2626" ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
    }

    /// <summary>The tier the senders hand a route's severity filter for an alert (#8525): the route-only tier the context carries
    /// (<see cref="AlertContext.RouteSeverity"/>, the tier a recovery's firing was delivered at) when it has one, else
    /// <see cref="RouteLevelOf"/> over the fire site's tier (<see cref="AlertContext.SeverityOverride"/>) and the badge.</summary>
    public static AlertSeverityLevel RouteTierOf(string metricName, AlertContext? context) =>
        context?.RouteSeverity ?? RouteLevelOf(metricName, context?.SeverityOverride);

    /// <param name="overrideLevel">
    /// When non-null, forces the tier regardless of <paramref name="metricName"/> — for metrics
    /// graded at runtime (#1136). <c>null</c> uses the per-metric map below.
    /// </param>
    /// <returns>
    /// (HexColor, BadgeText, Emoji) for the metric. Unknown metrics fall back to INFO-blue.
    /// Email ignores the emoji; webhooks use all three.
    /// </returns>
    public static (string HexColor, string BadgeText, string Emoji) ForMetric(
        string metricName,
        AlertSeverityLevel? overrideLevel = null) => overrideLevel switch
    {
        AlertSeverityLevel.Critical => ("#DC2626", "CRITICAL", "\U0001F534"),
        AlertSeverityLevel.Warning => ("#D97706", "WARNING", "\U0001F7E0"),
        _ => metricName switch
        {
            "Blocking Detected" => ("#D97706", "ALERT", "\U0001F7E0"),
            // #1839 total-blocked-wait gate — same tier as the count gate it sits beside; without an arm
            // here it would render INFO-blue in email and webhooks (the #1136 fall-through).
            "Blocking Wait Time" => ("#D97706", "ALERT", "\U0001F7E0"),
            /* #3653 (A8e): GRADED at the engine's fire site now — Warning by default, Critical when the
               hour's deadlock rate reaches the health band's Critical tier (the #3368 measured pair the
               fleet card bands on). Every live fire carries the tier on Context.SeverityOverride, so this
               arm styles only the override-less render: alert-history replays of rows written BEFORE
               #3653, every one of which rendered red by name. Red is therefore the faithful replay, not a
               default for the metric. */
            "Deadlocks Detected" => ("#DC2626", "ALERT", "\U0001F534"),
            // Blocking/deadlock capture is broken — emailed/webhooked, and fired as an Error toast,
            // so it must not render INFO-blue like an unmapped metric (mirrors the #1136 gap fix).
            "Capture Down" => ("#DC2626", "CRITICAL", "\U0001F534"),
            /* #3653 (A8e): graded at the fire site — Warning, or Critical at the CPU health band's Critical
               bar (95% of a fixed host, the card's ladder). Like the deadlock arm above, this styles only
               pre-#3653 replays, all of which were amber. */
            "High CPU" or "Capacity at ceiling" => ("#F59E0B", "WARNING", "\U0001F7E1"),
            /* #3539 A4: GRADED at both engines' fire sites now — Warning at one task/backend continuously
               stuck across the ten-minute window, Critical at ten (PoisonWaitEvaluator's shared bars; the
               PostgreSQL twin has graded since #2711, SQL Server fired presence-flat CRITICAL until #3539).
               Every live fire carries the tier on Context.SeverityOverride, so this arm styles only the
               override-less render — the alert-history replay of a row written BEFORE #3539, and every
               such SQL Server row WAS a CRITICAL fire. CRITICAL is therefore the faithful replay, not a
               default for the metric; a new fire site for this name must pass its grade explicitly. */
            "Poison Wait" => ("#DC2626", "CRITICAL", "\U0001F534"),
            /* #5641: graded at its fire site (Warning at the Warning bar, Critical at the Critical bar) and every
               live fire carries the tier on Context.SeverityOverride, so this arm styles only an override-less
               replay; it never fired presence-flat red, so WARNING-amber is the faithful replay. */
            "Runnable Queue" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #6875: graded at its fire site (Warning, or Critical at the Critical bar), so the replay arm is the Warning one like Runnable Queue. */
            "Identity Capacity" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #10153: graded at its fire site (Warning, or Critical at the Critical bar), so the replay arm is the Warning one like Runnable Queue. */
            "Wait Pile-up" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #5640: graded at its fire site like Runnable Queue (Warning, or Critical at the Critical bar) and every live fire
               carries the tier on Context.SeverityOverride, so this arm styles only an override-less replay. */
            AlertFamily.ClientTimeoutsMetric => ("#D97706", "WARNING", "\U0001F7E0"),
            "Long-Running Query" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #3653 (A8e): fires with an explicit WARNING override now (and only Warning — the engine's fire
               site says why no Critical tier exists), so this arm styles pre-#3653 replays, which were amber. */
            "tempdb Space" => ("#D97706", "WARNING", "\U0001F7E0"),
            "tempdb Log Space" => ("#D97706", "WARNING", "\U0001F7E0"),
            "tempdb Growth Fit" => ("#D97706", "WARNING", "\U0001F7E0"),
            "Long-Running Job" => ("#D97706", "WARNING", "\U0001F7E0"),
            // Emailed/webhooked and fired as a Warning toast — was falling through to INFO-blue.
            "Failed Agent Job" => ("#D97706", "WARNING", "\U0001F7E0"),
            // Database state deviated from its baseline/expected state. Always fired with an explicit
            // severity override (WARNING, or CRITICAL for SUSPECT/RECOVERY_PENDING/EMERGENCY — see
            // DatabaseStateTokens.SeverityFor), so this arm only styles the override-less alert-history
            // replay; default it to WARNING-amber rather than the INFO-blue fall-through (#1136 gap).
            "Database State" => ("#D97706", "WARNING", "\U0001F7E0"),
            "Volume Free Space" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #8884: both fire with an explicit severity (Memory Dumps goes Critical on 3 dumps in 10 minutes); this arm styles a replay. */
            "Instance Restarted" => ("#D97706", "WARNING", "\U0001F7E0"),
            "Memory Dumps" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #8890: fires with an explicit severity (Critical on 823, 824 and severity 22 or higher); this arm styles a replay. */
            "Severe Error" => ("#DC2626", "CRITICAL", "\U0001F534"),
            /* #1119: fires as a Warning (the Failed Agent Job grade); this arm styles a replay. */
            "Report Failure" => ("#D97706", "WARNING", "\U0001F7E0"),
            "Server Unreachable" => ("#DC2626", "CRITICAL", "\U0001F534"),
            "Server Restored" => ("#16A34A", "RESOLVED", "\U0001F7E2"),
            // Availability Group family (#991). "AG Replica Reconnected" fires with severity null on purpose,
            // so its arm here is load-bearing (green/RESOLVED, matching "Server Restored"). The other four pass
            // an explicit override at the fire site and reach this map only via a renderer that has none — an
            // alert-history replay — which is exactly the INFO-blue fall-through the #1136 gap fix was about.
            /* #2090 (gotqn): the next batch of #1136 fall-throughs — every one of these fires with an
               explicit severity at its site (now plumbed through AlertOutcome.Severity by the deliverer),
               so these arms exist for the renderer that has no context: alert-history replays. All six
               self-alerts fire Critical at their sites; PVS deliberately ships without a severity tier
               (#1984), so its replay arm is WARNING-amber like Database State. */
            "Collection Stopped" => ("#DC2626", "CRITICAL", "\U0001F534"),
            "Agent Not Running" => ("#DC2626", "CRITICAL", "\U0001F534"),
            "Store Disk Pressure" => ("#DC2626", "CRITICAL", "\U0001F534"),
            /* #7368: fires Warning at its one site. */
            "Store Autovacuum Behind" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #8950: fires Warning at its one site. */
            "Store Vacuum Stalled" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #9000: fires Warning at its one site. */
            "Store Growth" => ("#D97706", "WARNING", "\U0001F7E0"),
            "Store Runtime Upgrade" => ("#DC2626", "CRITICAL", "\U0001F534"),
            "Compression Job Stuck" => ("#DC2626", "CRITICAL", "\U0001F534"),
            /* #6873: the three database protection alerts fire Warning at their one site. */
            "Backup Overdue" or "Log Backup Overdue" or "CHECKDB Overdue" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #5450: fires Warning at its one site. */
            "Collection Gap At Start" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #6874: fires Warning at its one site. */
            "Agent Alert Gaps" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #5450: fires Warning at its one site. */
            "Collection Gaps In History" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #3816: the other two policy families page under their own names, and each name has exactly ONE
               tier at its fire site — so these arms are the faithful replay colour for every row they will
               ever style, rather than the #3635 defect of a row wearing the colour its NAME implies. A dead
               CAGG refresh is the worst of the three (the rollup stops advancing, its readers get silently
               stale answers, and the coverage gate then holds that tier's retention), so CRITICAL like
               compression. A dead retention job costs disk and nothing else — nothing is lost and no reader
               is wrong — so WARNING, with Store Disk Pressure owning the page if it ever reaches the volume. */
            "Refresh Job Stuck" => ("#DC2626", "CRITICAL", "\U0001F534"),
            "Retention Job Stuck" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #8302: a daily rollup behind its source fires at Warning and replays as one. */
            "Daily Rollup Stale" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #3816: the total_failures arm is the fourth deliberate INFO arm, on the digest's reasoning —
               a policy job that fails and retries is alive, and the useful response is to read the
               PostgreSQL log rather than to wake anybody. Fired with no severity override so this arm
               decides; DECLARED so the next fall-through sweep does not promote it to WARNING. */
            "Store Job Failing" => ("#2eaef1", "INFO", "\U0001F535"),
            /* #3443: the collector-cost DIGEST is the one metric in this map that is INFO-blue on
               purpose. It fires with no severity override precisely so this arm decides, because the
               product's only outbound channel is the alerting one and INFO is the only tier the rendering
               layer has for "read this, do not act on it" — AlertSeverityLevel itself has two members.
               DECLARED rather than left to the unmapped fall-through below, which renders identically:
               the #1136 and #2090 work was a sweep to eliminate metrics reaching that fall-through by
               accident, so a digest relying on it would be corrected into a WARNING by the next sweep and
               the demotion would silently undo itself. */
            "Collector Cost Digest" => ("#2eaef1", "INFO", "\U0001F535"),
            /* #3466 lane 4: the fleet sweep's daily rollup joins the digest as the second deliberate
               INFO arm, for the digest's exact reason — it is a report to read, not a condition to act
               on, and the declaration is what keeps the next fall-through sweep from promoting it. */
            "Fleet Sweep Rollup" => ("#2eaef1", "INFO", "\U0001F535"),
            /* #3712: the analysis singles digest is the third deliberate INFO arm, on the same reasoning — the
               once-a-day copy of findings that were kept OFF the paging channels must not itself render as a
               page; the declaration keeps the next fall-through sweep from promoting it. */
            "Analysis Singles Digest" => ("#2eaef1", "INFO", "\U0001F535"),
            /* #7041: the Daily Health Report is the fourth deliberate INFO arm, for the same reason as the digests above. */
            "Daily Health Report" => ("#2eaef1", "INFO", "\U0001F535"),
            /* #3783: the store's two physical-health conditions are INFO by design, and the first CONDITIONS
               (entered and left, with a resolution row) rather than reports to take the tier. A dimension's
               TOAST file holding slack is disk the maintainer may reclaim in a maintenance window with a verb
               that takes an ACCESS EXCLUSIVE lock; the checkpointer's sync phase running long is a WAL-sizing /
               refresh-slicing decision (#3802, #3745). Neither is a page. Declared, for the digest's reason:
               the next fall-through sweep must not promote them to WARNING. */
            "Store TOAST Slack" => ("#2eaef1", "INFO", "\U0001F535"),
            "Store Checkpointer Pressure" => ("#2eaef1", "INFO", "\U0001F535"),
            /* #11516: plan content rows that stay in the DEFAULT partition after the create-ahead step, and an expiry the stamp GC holds
               back, both fire Warning at their one site. The sweep of dangling stamps is a report of a repair already made: INFO. */
            "Store Plan Content Default Rows" or "Store Plan Content Expiry Held" => ("#D97706", "WARNING", "\U0001F7E0"),
            "Store Plan Content Dangling Stamps" => ("#2eaef1", "INFO", "\U0001F535"),
            "Version Store (PVS)" => ("#D97706", "WARNING", "\U0001F7E0"),
            "AG Failover" => ("#D97706", "WARNING", "\U0001F7E0"),
            "AG Replica Disconnected" => ("#DC2626", "CRITICAL", "\U0001F534"),
            "AG Replica Reconnected" => ("#16A34A", "RESOLVED", "\U0001F7E2"),
            "AG Sync Fell Behind" => ("#D97706", "WARNING", "\U0001F7E0"),
            "AG Database Suspended" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #12342: the distributed AG link alerts. Each fires with an explicit severity, so these arms style an alert-history replay. */
            "Distributed AG Link Disconnected" => ("#DC2626", "CRITICAL", "\U0001F534"),
            "Distributed AG Link Not Healthy" or "Distributed AG Lag" => ("#D97706", "WARNING", "\U0001F7E0"),
            /* #5825: a resolution's own name ("CPU Resolved", "Blocking Cleared", "Capture Restored") headlines the
               clear Darling now sends, and a clear reads green like the two recovery edges above, not INFO-blue. */
            _ when IsResolutionTitle(metricName) => ("#16A34A", "RESOLVED", "\U0001F7E2"),
            _ => ("#2eaef1", "INFO", "\U0001F535")
        }
    };

    private static bool IsResolutionTitle(string metricName) =>
        metricName.EndsWith(" Resolved", System.StringComparison.Ordinal)
        || metricName.EndsWith(" Cleared", System.StringComparison.Ordinal)
        || metricName.EndsWith(" Restored", System.StringComparison.Ordinal);
}
