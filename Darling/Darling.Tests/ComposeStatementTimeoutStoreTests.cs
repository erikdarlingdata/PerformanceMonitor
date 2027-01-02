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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The V78 rung (#2357) — the compose <c>statement_timeout</c> knob, and the top of the ladder.
///
/// <para><b>Why it could not just be a raised constant.</b> The timeout is applied in role PROVISIONING DDL,
/// deliberately not a versioned migration: a role's <c>statement_timeout</c> has no probeable schema footprint,
/// so tying it to <c>StorageVersion.SchemaVersion</c> would break the viewer's connect-time version gate. An
/// existing install therefore already has the old value baked into its roles, and bumping a constant in a new
/// build would appear to do nothing.</para>
///
/// <para><b>Why no new machinery was needed to deliver it.</b> That same provisioning SQL is re-run on every
/// managed start — "idempotent + self-healing: re-run every managed start, converging role state" — so reading
/// the knob there means a changed value reaches a running install on its next restart.</para>
/// </summary>
public class ComposeStatementTimeoutStoreTests
{
    [Fact]
    public void TheRungIsRegisteredAndIsTheTopOfADenseLadder()
    {
        Assert.Equal("compose-statement-timeout", PgMigrations.Scripts.Single(s => s.Version == 78).Name);
    }

    /// <summary>
    /// The rung adds the column with the default that reproduces today's behaviour, and does it idempotently —
    /// a rung that is not re-runnable turns a retried upgrade into a failed one.
    /// </summary>
    [Fact]
    public void TheRungAddsTheColumn_Idempotently_WithTodaysValueAsTheDefault()
    {
        var sql = PgMigrations.Scripts.Single(s => s.Version == 78).Sql;

        Assert.Contains("ALTER TABLE config.config_service", sql, StringComparison.Ordinal);
        Assert.Contains("ADD COLUMN IF NOT EXISTS compose_statement_timeout_seconds", sql, StringComparison.Ordinal);
        Assert.Contains("DEFAULT 15", sql, StringComparison.Ordinal);

        /* V147 (#4442) raises the shipped default to 60; this rung's own DEFAULT 15 stays as history, the
           value that shipped in V78 and that later rung moves forward. */
    }

    /// <summary>
    /// <b>The backstop must survive configuration.</b> A LIMIT bounds OUTPUT; a group-by scans and sorts before
    /// it. Something has to bound WORK, so the knob is clamped rather than trusted — zero or negative would
    /// remove the ceiling entirely, which is the one outcome the whole design leans on not happening.
    /// </summary>
    [Theory]
    [InlineData(0, 60)]
    [InlineData(-1, 60)]
    [InlineData(1, 5)]
    [InlineData(5, 5)]
    [InlineData(15, 15)]
    [InlineData(60, 60)]
    [InlineData(120, 120)]
    [InlineData(600, 600)]
    [InlineData(9999, 600)]
    public void TheKnobIsClamped(int stored, int effective)
    {
        Assert.Equal(effective, StoreConfigProvider.ClampComposeStatementTimeoutSeconds(stored));
    }

    /// <summary>
    /// The provisioning DDL carries the configured value, and clamps independently — the method is public, and
    /// a caller passing 0 must not be able to remove the ceiling.
    /// </summary>
    [Theory]
    [InlineData(120, "120s")]
    [InlineData(15, "15s")]
    [InlineData(60, "60s")]
    [InlineData(0, "60s")]
    [InlineData(99999, "600s")]
    public void TheProvisioningDdl_AppliesTheConfiguredTimeout(int seconds, string expected)
    {
        var sql = DarlingManagedRoles.BuildProvisioningSql(
            ProvisioningTestSecrets.Admin, ProvisioningTestSecrets.Viewer, ProvisioningTestSecrets.Mcp, seconds);

        Assert.Contains($"SET statement_timeout = '{expected}'", sql, StringComparison.Ordinal);

        /* All three compose roles (viewer, web, mcp): the web and mcp roles get the read surface and must get its ceiling. */
        Assert.Equal(3, System.Text.RegularExpressions.Regex.Matches(sql, @"SET statement_timeout = '").Count);
    }

    /// <summary>
    /// <b>A reload carries the knob into the held config.</b> It was seeded, read back, clamped and
    /// documented as store-authoritative, but <see cref="StoreConfigProvider.ApplyToConfig"/> never
    /// assigned it, so <c>config.ComposeStatementTimeoutSeconds</c> reported the darling.json value for
    /// the life of the process while <c>config_service</c> said otherwise. Pure -- ApplyToConfig does no I/O.
    ///
    /// <para>This pins PROPAGATION, which is not the same as delivery. The effective ceiling is whatever
    /// startup provisioning last wrote onto the roles (see the class summary above); a reload does not
    /// re-assert it. So the held value states the store's DESIRED timeout, and
    /// <see cref="StoreConfigViewPropagationTests"/> holds the same invariant for the whole family.</para>
    /// </summary>
    [Theory]
    [InlineData(120)]
    [InlineData(15)]
    [InlineData(60)]
    [InlineData(600)]
    public void AReload_CarriesTheKnobIntoTheHeldConfig(int stored)
    {
        /* Deliberately NOT the darling.json default: an assignment that never happens has to be
           distinguishable from one that happens to land on 60. */
        var config = new DarlingConfig { ComposeStatementTimeoutSeconds = 42 };

        StoreConfigProvider.ApplyToConfig(
            config, new StoreConfigView { ComposeStatementTimeoutSeconds = stored });

        Assert.Equal(stored, config.ComposeStatementTimeoutSeconds);
    }

    /// <summary>Omitting it reproduces the constant it replaced, so an untouched install is unchanged.</summary>
    [Fact]
    public void TheDefaultReproducesTheOldConstant()
    {
        var sql = DarlingManagedRoles.BuildProvisioningSql(ProvisioningTestSecrets.Admin, ProvisioningTestSecrets.Viewer, ProvisioningTestSecrets.Mcp);

        Assert.Contains("SET statement_timeout = '60s'", sql, StringComparison.Ordinal);
    }
}
