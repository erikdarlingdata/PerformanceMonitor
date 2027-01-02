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
/// V113 (#2138 phase 1): the per-server remediation credential and the journal's <c>actor</c>.
///
/// <para>This suite no longer carries the TOP-RUNG guard: V114 dethroned V113 (#3234) and the guard
/// moved on to <c>PgIndexBloatEstimateRungTests</c>, as it has to whenever the head of the ladder changes.
/// What stays here is this rung's OWN arm, tested with every sentinel above it switched off — which is the
/// form the top-rung comment below predicted it would take. A rung that keeps claiming the title after
/// losing it breaks every older rung's suite instead.</para>
/// </summary>
public class RemediationCredentialRungTests
{
    internal const int RungVersion = 113;

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var versions = PgMigrations.Scripts.Select(s => s.Version).ToList();

        Assert.Equal(
            "remediation-credential-and-actor",
            PgMigrations.Scripts.Single(s => s.Version == RungVersion).Name);

        /* The head-of-ladder equalities moved to PgIndexBloatEstimateRungTests with the title. Asserting
           them here would now be asserting that V113 is still top, which is the failure the class doc
           names: an older rung's suite breaking because a newer rung landed correctly. */
        Assert.True(
            versions.Max() > RungVersion,
            "this rung is no longer the head of the ladder, so a newer rung must exist above it");
    }

    /// <summary>
    /// The rung's four statements. Both ALTERs are schema-qualified for the reason every rung here is: the
    /// migrate session's <c>search_path</c> puts <c>collect</c> first, so a bare name resolves wherever
    /// that points rather than where the rung meant.
    /// </summary>
    [Fact]
    public void TheRungAddsTheCredentialColumnsTheActorAndItsIndex()
    {
        var sql = PgMigrations.Scripts.Single(s => s.Version == RungVersion).Sql;

        Assert.Contains(
            "ALTER TABLE config.config_monitored_servers", sql, StringComparison.Ordinal);
        Assert.Contains(
            "ADD COLUMN IF NOT EXISTS remediation_username text", sql, StringComparison.Ordinal);
        Assert.Contains(
            "ADD COLUMN IF NOT EXISTS remediation_encrypted_password text", sql, StringComparison.Ordinal);
        Assert.Contains(
            "ALTER TABLE collect.plan_force_actions", sql, StringComparison.Ordinal);
        Assert.Contains(
            "ADD COLUMN IF NOT EXISTS actor text NOT NULL DEFAULT 'bot'", sql, StringComparison.Ordinal);
        Assert.Contains(
            "idx_plan_force_actions_actor", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// THE reason the rung has four statements instead of three: the actor's DEFAULT is added and then
    /// dropped, in that order, in the same rung.
    ///
    /// <para>Added because every row that predates the column really was written by the bot, so
    /// <c>'bot'</c> is the only honest backfill. Dropped because leaving it in place would make an INSERT
    /// that FORGETS <c>actor</c> silently claim to be the bot — and a bot row is the kind the self-review
    /// is allowed to unforce, so the default fails in the one direction that costs. The ordering is
    /// asserted by POSITION rather than by presence: both statements present in the wrong order would
    /// leave the column with a default and every existing row null-violating, which is the worst of both.</para>
    /// </summary>
    [Fact]
    public void TheActorDefaultIsAddedForTheBackfillThenDroppedSoAForgottenInsertFails()
    {
        var sql = PgMigrations.Scripts.Single(s => s.Version == RungVersion).Sql;

        var added = sql.IndexOf("DEFAULT 'bot'", StringComparison.Ordinal);
        var dropped = sql.IndexOf("ALTER COLUMN actor DROP DEFAULT", StringComparison.Ordinal);

        Assert.True(added >= 0, "the actor column must carry DEFAULT 'bot' so existing rows backfill honestly");
        Assert.True(dropped >= 0, "the actor DEFAULT must be dropped so an INSERT that omits it fails loudly");
        Assert.True(
            added < dropped,
            "the DEFAULT must be added BEFORE it is dropped — the reverse order leaves a live default and a "
            + "NOT NULL column full of nulls");
    }

    /// <summary>
    /// The actor is a REQUIRED record member, so a construction site that forgets it does not compile.
    /// Asserted through reflection on the primary constructor because that is the property being claimed —
    /// a defaulted parameter would let a new writer journal as whichever actor the default named, and one
    /// of the two is the one the review may act on.
    /// </summary>
    [Fact]
    public void TheActorIsRequiredOnTheRecord_SoTheCompilerEnumeratesCallSites()
    {
        var constructor = typeof(PlanForceActionRecord)
            .GetConstructors()
            .OrderByDescending(c => c.GetParameters().Length)
            .First();

        var actor = Assert.Single(
            constructor.GetParameters(), p => p.Name == "Actor");

        Assert.False(
            actor.HasDefaultValue,
            "PlanForceActionRecord.Actor must have no default: a construction site that omits it has to "
            + "fail to compile rather than silently pick an actor.");

        /* Positive control for the reflection: the record really does carry defaulted parameters elsewhere
           in the codebase's style, so "HasDefaultValue is false" is a fact about this parameter rather
           than about the reflection call always returning false. ReplicaRole on ForcePlanTarget is the
           nearest example of the appended-with-a-default pattern this one deliberately does not follow. */
        var replicaRole = Assert.Single(
            typeof(PerformanceMonitor.Analysis.ForcePlanTarget)
                .GetConstructors()
                .OrderByDescending(c => c.GetParameters().Length)
                .First()
                .GetParameters(),
            p => p.Name == "ReplicaRole");
        Assert.True(replicaRole.HasDefaultValue);
    }

    /// <summary>
    /// The two new registry columns are classified in the viewer's column ACL, and on the right sides. The
    /// live security gate already asserts the union covers the table; what it cannot assert is that the
    /// SECRET one landed in the secret list rather than being waved through to fix a failing build.
    /// </summary>
    [Fact]
    public void TheCredentialColumnsAreClassifiedWithTheSecretOnTheSecretSide()
    {
        var acl = Assert.Single(
            DarlingManagedRoles.ViewerRestrictedConfigTables,
            t => t.Table == "config_monitored_servers");

        Assert.Contains("remediation_username", acl.NonSecretColumns);
        Assert.Contains("remediation_encrypted_password", acl.SecretColumns);
        Assert.DoesNotContain("remediation_encrypted_password", acl.NonSecretColumns);
    }
}

/// <summary>
/// Reads a repo file by a path relative to the repo root. A local helper because
/// <c>Lite.Tests.ParitySource</c> is in the other test assembly and <c>Darling.Tests.RepoFile</c> takes
/// path segments; both resolve the same root the same way.
/// </summary>
internal static class ParitySourceLocal
{
    internal static string ReadFile(string relativePath) =>
        RepoFile.ReadRepoFile(relativePath.Split('/'));
}
