/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The MCP host must not ask the store for columns its own role is denied.
///
/// <para><b>Observed on the dogfood box, 2026-08-16.</b> Startup logged
/// <c>42501: permission denied for table config_notification</c> followed by "MCP could not read the
/// monitored-server registry — live plan fetch will use darling.json". Two separate defects met:</para>
///
/// <para>1. <see cref="DarlingManagedRoles.ViewerRestrictedConfigTables"/> deliberately REVOKEs table-wide
/// SELECT on <c>config_notification</c> from BOTH <c>viewer</c> and <c>mcp</c> and re-grants only the
/// non-secret columns — the SMTP password and username and the Teams/Slack/generic/PagerDuty bearer URLs
/// stay unreadable. That carve is correct and is not what changed. The MCP host was simply asking for the
/// whole row, and a column-level denial answers for the TABLE.</para>
///
/// <para>2. Worse, and the reason one password cost the registry: every section of
/// <c>LoadViewAsync</c> shares ONE try/catch, so the failed notification read discarded the four reads that
/// had already succeeded. MCP therefore lost the monitored-server registry and fell back to
/// <c>darling.json</c> for live plan fetches — a silent capability loss whose cause named a table MCP does
/// not use.</para>
///
/// <para>The fix is for the host to stop re-reading as <c>mcp</c> what the process already loaded
/// privileged. The first cut (#2293) merely skipped the notification row — and the failure moved to the
/// next denied column — so #2298 removed the host's own config-view read entirely: the plan-fetch resolver
/// serves the worker-published registry state. The test below holds the carve for the one
/// <c>config_notification</c> read the MCP surface does ship.</para>
/// </summary>
public sealed class McpConfigReadAvoidsSecretColumnsTests
{
    /// <summary>
    /// #3314 put a <c>config_notification</c> read back on the MCP surface — the delivery cooldown, the one
    /// alert-engine knob stored on that table — so the carve now has to hold for a read that DOES ship,
    /// rather than by the whole read having been removed.
    ///
    /// <para>This fails in the costly direction: the MCP read must name NO carved column. Column-level denial
    /// answers for the whole
    /// TABLE, so a single carved column added to this SELECT does not degrade the read — it 42501s the entire
    /// call, and that is the #2293 failure, where skipping one denied row simply moved the error to the next.
    /// Every non-secret column is derived from the ACL rather than listed, so a column reclassified as secret
    /// makes THIS fail on the day of the reclassification instead of on the next deployment.</para>
    ///
    /// <para>The read is also asserted to stay narrow: the value the tool needs is one column, and
    /// <c>SELECT *</c> — or a convenience widening to "the non-secret columns" — is denied outright by the
    /// carve for the star and is a pointless secret-adjacent read for the rest.</para>
    /// </summary>
    [Fact]
    public void TheMcpDeliveryCooldownReadNamesNoCarvedSecretColumn()
    {
        var sql = PerformanceMonitor.Darling.Service.Mcp.DarlingAlertReader.DeliveryCooldownSelectSql;
        var acl = DarlingManagedRoles.ViewerRestrictedConfigTables
            .Single(t => string.Equals(t.Table, "config_notification", StringComparison.Ordinal));

        Assert.Contains("FROM config_notification", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("*", sql, StringComparison.Ordinal);

        var named = acl.SecretColumns.Where(c => sql.Contains(c, StringComparison.Ordinal)).ToArray();
        Assert.Empty(named);

        /* And it really does name the one non-secret column it needs -- without this the assertions above
           are satisfied by a SELECT that reads nothing from the table at all. */
        var selected = sql[(sql.IndexOf("SELECT", StringComparison.Ordinal) + 6)..
                            sql.IndexOf("FROM config_notification", StringComparison.Ordinal)]
            .Split(',', StringSplitOptions.RemoveEmptyEntries)
            .Select(c => c.Trim())
            .Where(c => c.Length > 0)
            .ToArray();

        /* #5825 (V187): the four per-channel resolution flags are read beside the cooldown; each is on the non-secret carve. */
        Assert.Equal(new[] { "email_cooldown_minutes", "slack_send_resolutions", "teams_send_resolutions", "generic_send_resolutions", "email_send_resolutions" }, selected);
        Assert.All(selected, column => Assert.Contains(column, acl.NonSecretColumns));
    }
}
