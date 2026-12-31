/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5773: a store migrated by a newer build gets ONE warning at start, naming the rungs this build does not know and
/// pointing at the README's rollback list, and the start goes on. The version is planted through
/// <see cref="PgMigrations.WarnIfStoreNewerThanBuild"/>, the seam the migration applier calls with the version it
/// read, so no store is needed.
/// </summary>
public sealed class NewerStoreWarningTests
{
    private static int BuildTop => PgMigrations.Scripts[^1].Version;

    /// <summary>The ids a store stamped up to <paramref name="top"/> holds: this build's ladder through <paramref name="top"/>, then one id each above the build's top.</summary>
    private static IReadOnlyCollection<int> StoreAt(int top)
        => PgMigrations.Scripts.Select(m => m.Version).Where(v => v <= top).Concat(Enumerable.Range(BuildTop + 1, Math.Max(0, top - BuildTop))).ToList();

    [Fact]
    public void A_store_several_rungs_ahead_gets_one_warning_naming_the_range()
    {
        var logger = new CapturingTestLogger();

        var warned = PgMigrations.WarnIfStoreNewerThanBuild(logger, StoreAt(BuildTop + 3), PgMigrations.Scripts);

        Assert.True(warned);
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Single(logger.Lines);
        var line = logger.Lines[0];
        Assert.Contains(
            $"The store is at V{BuildTop + 3}; this build knows up to V{BuildTop}, so V{BuildTop + 1}-V{BuildTop + 3} are unknown to it.",
            line, StringComparison.Ordinal);
        Assert.Contains("\"Rolling back to an older build\" in https://docs.erikdarling.com/darling/admin/", line, StringComparison.Ordinal);
    }

    [Fact]
    public void A_store_one_rung_ahead_names_that_rung_alone()
    {
        var logger = new CapturingTestLogger();

        Assert.True(PgMigrations.WarnIfStoreNewerThanBuild(logger, StoreAt(BuildTop + 1), PgMigrations.Scripts));

        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Contains(
            $"The store is at V{BuildTop + 1}; this build knows up to V{BuildTop}, so V{BuildTop + 1} is unknown to it.",
            logger.Lines[0], StringComparison.Ordinal);
    }

    /// <summary>
    /// #12180: an id this build lacks that sits BELOW the store's highest one. A store that ran a rung from a branch this build predates holds it, and the highest id the store has
    /// is one this build knows, so a maximum-against-top check says nothing. The check is by id.
    /// </summary>
    [Fact]
    public void A_store_holding_an_unknown_id_below_its_highest_known_one_gets_one_warning_naming_it()
    {
        var logger = new CapturingTestLogger();
        /* The shipped ladder has no gap above the dense top (every id up to the build's top is a rung), so the build this store is read against is the shipped
           ladder with one rung left out: an id the store holds that this "build" does not know, below the highest id it does. #12055's V384 filled the last gap. */
        var unknownBelowTop = BuildTop - 1;
        Assert.True(unknownBelowTop > PgMigrations.DenseLadderTop, "the id left out must sit above the dense top, where a gap can exist");
        var build = PgMigrations.Scripts.Where(m => m.Version != unknownBelowTop).ToList();
        Assert.DoesNotContain(unknownBelowTop, build.Select(m => m.Version));
        Assert.Contains(build, m => m.Version > unknownBelowTop);
        var store = PgMigrations.Scripts.Select(m => m.Version).Append(unknownBelowTop).Distinct().ToList();

        Assert.True(PgMigrations.WarnIfStoreNewerThanBuild(logger, store, build));

        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Contains($"so V{unknownBelowTop} is unknown to it.", logger.Lines[0], StringComparison.Ordinal);
    }

    [Fact]
    public void A_store_at_the_builds_top_rung_gets_no_warning()
    {
        var logger = new CapturingTestLogger();

        Assert.False(PgMigrations.WarnIfStoreNewerThanBuild(logger, StoreAt(BuildTop), PgMigrations.Scripts));

        Assert.Empty(logger.Lines);
    }

    [Fact]
    public void A_store_below_the_builds_top_rung_gets_no_warning()
    {
        var logger = new CapturingTestLogger();

        Assert.False(PgMigrations.WarnIfStoreNewerThanBuild(logger, StoreAt(BuildTop - 1), PgMigrations.Scripts));
        Assert.False(PgMigrations.WarnIfStoreNewerThanBuild(logger, StoreAt(0), PgMigrations.Scripts));

        Assert.Empty(logger.Lines);
    }

    /// <summary>
    /// The warning names a README section, so the section has to exist. Its list is bound to the ladder: every
    /// <c>- **V&lt;N&gt;**</c> bullet must name a rung this build ships (1 through <c>Scripts[^1].Version</c>), so a
    /// bullet written ahead of its migration, or with a guessed number, fails here. An empty list passes: it means no
    /// rung so far changes what an older build reads, and the PR that adds such a rung adds its bullet.
    /// </summary>
    [Fact]
    public void The_readme_rollback_list_names_only_rungs_the_ladder_ships()
    {
        var readme = RepoFile.ReadRepoFile("docs", "darling", "admin.md"); // #6416: the rollback list moved from Darling/README.md, which keeps a stub heading
        var lines = readme.Split('\n').Select(l => l.TrimEnd('\r')).ToList();

        var heading = lines.FindIndex(l => l.StartsWith('#') && l.TrimStart('#').Trim() == "Rolling back to an older build");
        Assert.True(heading >= 0, "docs/darling/admin.md has no \"Rolling back to an older build\" heading");

        var top = PgMigrations.Scripts[^1].Version;
        var bullets = lines.Skip(heading + 1).TakeWhile(l => !l.StartsWith('#')).Where(l => l.StartsWith("- **V", StringComparison.Ordinal));
        foreach (var bullet in bullets)
        {
            var match = Regex.Match(bullet, @"^- \*\*V(\d+)\*\*");
            Assert.True(match.Success, $"rollback bullet does not open with \"- **V<N>**\": {bullet}");
            var rung = int.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture);
            Assert.True(rung >= 1 && rung <= top, $"rollback bullet names V{rung}, but the ladder's top rung is V{top}: {bullet}");
        }
    }
}
