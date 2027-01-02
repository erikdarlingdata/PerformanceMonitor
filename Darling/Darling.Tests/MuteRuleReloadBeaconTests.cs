/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V117 / #3315: <c>config.config_mute_rules</c> carries a <c>config_version</c> bump trigger, so every
/// writer of that table makes the service reload its in-memory mute cache on the next sweep.
///
/// <para>The cache is the whole reason this rung exists. <c>MuteRuleService</c> holds the rules the alert
/// engine consults, and <c>LoadAsync()</c> is reached from exactly two places: service start, and the
/// control-plane reload gated on a <c>config_version</c> change. A mute that lands in the table without
/// bumping the beacon is therefore persisted and inert, and every surface an operator would check to
/// confirm it — the rule list, the tool's own success reply — reads the TABLE, so they all agree the mute is
/// in place while matching alerts keep being delivered.</para>
///
/// <para>The "I am the top rung" claims have moved on to <see cref="BuiltinAlertPersistenceRungTests"/>
/// (V118), the way this rung took them from V116 — the
/// documented hand-over when a later rung merges. What stays here is this rung's own identity and its probe
/// arm, which must keep mapping a store migrated to EXACTLY 117 to 117 rather than letting it fall
/// through.</para>
/// </summary>
public sealed class MuteRuleReloadBeaconTests
{
    private const int RungVersion = 117;
    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        Assert.Equal(
            "mute-rules-reload-beacon",
            PgMigrations.Scripts.Single(s => s.Version == RungVersion).Name);
    }

    [Fact]
    public void TheRungInstallsTheBumpTrigger_OnAllThreeWriteKinds_StatementLevel()
    {
        var rung = PgMigrations.Scripts.Single(s => s.Version == RungVersion).Sql;

        /* Schema-qualified for the reason every config rung is: the migrate session's search_path puts
           collect first, so a bare name would resolve to the wrong schema. */
        Assert.Contains("ON config.config_mute_rules", rung, StringComparison.Ordinal);

        /* DELETE is the direction that costs most — an operator un-mutes, believes alerting is restored, and
           a stale cache keeps suppressing — so it is asserted by name rather than left to the event list. */
        Assert.Contains("AFTER INSERT OR UPDATE OR DELETE", rung, StringComparison.Ordinal);

        /* V17's function verbatim, statement-level like the four beacon triggers it joins. */
        Assert.Contains("FOR EACH STATEMENT EXECUTE FUNCTION config.config_bump_version()", rung, StringComparison.Ordinal);

        /* Replay-safe: this rung runs again on any store the upgrade-ladder fixtures replay. */
        Assert.Contains("DROP TRIGGER IF EXISTS trg_bump_mute_rules", rung, StringComparison.Ordinal);
    }
}
