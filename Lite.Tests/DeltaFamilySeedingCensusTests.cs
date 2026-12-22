/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using Lite.Tests;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #3540 A4, the measurement contract's rule 7: <b>a host restart seeds EVERY delta family, keys and pass
/// window, and an unseeded family is a census failure.</b>
///
/// <para>The defect this keeps closed: the two seeders covered four of ten families for a year, and nothing
/// said so. Each family that was not seeded took the first-sighting path after every restart or deploy and
/// stored one interval of fabricated quiet per restart — and the per-group pass window that the #2235
/// series-age rescue reads was never seeded at all, so the rescue was inert on exactly the cycle it exists
/// for. Both were invisible to every test that exercised a seeded family, which is all of them.</para>
///
/// <para>The census is read from the two hosts' SOURCES rather than from their types, the way the twinned
/// pins in this project read a surface that exists once per SKU: Lite.Tests cannot reference the Darling
/// service assembly, and a census that enumerated Lite alone would certify half the product (a lesson this
/// campaign has already paid for once). What it asserts, per family in
/// <see cref="CollectorDeltaCalculator.DeltaFamilyCollectors"/> and per host that monitors it: a seed read
/// over the family's table, reached through the per-family guard. Until Darling V128 / Lite v61 one family could not be key-seeded and was named here
/// with the store fact that made it so; that fact died with the rung, the exemption set is EMPTY, and the
/// record of why it existed stays below so the next family that cannot be seeded has the idiom to
/// follow.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DeltaFamilySeedingCensusTests
{
    private const string LiteSeeder = "Lite/Services/DeltaCalculator.cs";
    private const string DarlingSeeder = "Darling/PerformanceMonitor.Darling.Service/DarlingDeltaCalculator.cs";

    /// <summary>
    /// Families whose KEYS the store cannot reproduce, so the host seeds their pass window only. EMPTY since
    /// Darling V128 / Lite v61 (#3540): <c>query_stats</c> sat here from #3614 until then, because its delta
    /// key is <c>sql_handle:statement_start_offset:statement_end_offset:plan_handle</c> and the store
    /// persisted neither offset; the exemption was asserted against the catalog so the rung that added them
    /// would turn it red and demand the key seed — which is exactly what happened. The set is kept, empty,
    /// because the census arms below are the idiom a future un-seedable family would use, and because an
    /// empty exemption list is itself the claim: every delta family on both hosts is key-seeded.
    /// </summary>
    private static readonly HashSet<string> PassWindowOnly = new(StringComparer.Ordinal);

    private static readonly Regex s_seedFamilyCall = new(@"SeedFamilyAsync\(\s*""([^""]+)""\s*,", RegexOptions.Compiled);
    private static readonly Regex s_seedSqlConst = new(@"public const string (\w+SeedSql) = @""([^""]*)"";", RegexOptions.Compiled | RegexOptions.Singleline);

    private sealed record Host(string Label, string Source, Func<ICollectorSchemaInfo, bool> Monitors);

    private static IEnumerable<Host> Hosts()
    {
        /* Lite stores exactly the SQL Server collectors — DuckDbSchemaGenerator's own table set, which is
           why its DuckDB has no pg_* tables to seed from. Darling's central store carries every family. */
        var liteTables = DuckDbSchemaGenerator.CollectorTableNames().ToHashSet(StringComparer.Ordinal);
        yield return new Host("Lite", ReadRepoFile(LiteSeeder), d => liteTables.Contains(d.TargetTable));
        yield return new Host("Darling", ReadRepoFile(DarlingSeeder), _ => true);
    }

    private static IReadOnlyList<ICollectorSchemaInfo> Families() =>
        CollectorDeltaCalculator.DeltaFamilyCollectors
            .OrderBy(f => f, StringComparer.Ordinal)
            .Select(f =>
            {
                var d = CollectorCatalog.Find(f);
                Assert.True(d is not null, $"delta family '{f}' has no catalog definition — the census cannot inspect it");
                return d!;
            })
            .ToList();

    /// <summary>
    /// THE census. Every family a host monitors is routed through that host's per-family guard, has a seed
    /// read over its own table (or, for the named pass-window-only family, a pass read over it and NO key
    /// read), and nothing is routed that is not a family — both directions, so an eleventh family cannot
    /// ship unseeded and a retired one cannot linger.
    /// </summary>
    [Fact]
    public void EveryDeltaFamily_IsSeededByEveryHostThatMonitorsIt()
    {
        var families = Families();
        Assert.Equal(11, families.Count); /* the floor that makes the equalities below mean something */

        foreach (var host in Hosts())
        {
            var monitored = families.Where(host.Monitors).Select(d => d.Name).OrderBy(n => n, StringComparer.Ordinal).ToList();
            Assert.NotEmpty(monitored);

            var routed = s_seedFamilyCall.Matches(host.Source).Select(m => m.Groups[1].Value).OrderBy(n => n, StringComparer.Ordinal).ToList();
            Assert.True(
                monitored.SequenceEqual(routed, StringComparer.Ordinal),
                $"{host.Label}: the families routed through SeedFamilyAsync are [{string.Join(", ", routed)}] but the delta families it monitors are [{string.Join(", ", monitored)}] — an unseeded family fabricates one interval of quiet after every restart (#3540 A4)");

            var consts = s_seedSqlConst.Matches(host.Source).ToDictionary(m => m.Groups[1].Value, m => m.Groups[2].Value, StringComparer.Ordinal);

            foreach (var family in families.Where(host.Monitors))
            {
                var pascal = Pascal(family.Name);

                if (PassWindowOnly.Contains(family.Name))
                {
                    Assert.True(consts.TryGetValue(pascal + "PassSeedSql", out var passSql),
                        $"{host.Label}: '{family.Name}' is pass-window-only and must declare {pascal}PassSeedSql");
                    Assert.Contains($"FROM {family.TargetTable}", passSql, StringComparison.Ordinal);
                    Assert.Contains("GROUP BY server_id, collection_time", passSql, StringComparison.Ordinal);
                    Assert.False(consts.ContainsKey(pascal + "SeedSql"),
                        $"{host.Label}: '{family.Name}' now has a key seed — remove it from PassWindowOnly so the census describes the product");
                    continue;
                }

                Assert.True(consts.TryGetValue(pascal + "SeedSql", out var sql),
                    $"{host.Label}: delta family '{family.Name}' has no {pascal}SeedSql — its keys are not restored on restart");
                Assert.Contains($"FROM {family.TargetTable}", sql, StringComparison.Ordinal);
                /* Every seed read is bounded to the cutoff — the #1772 rule, in whichever shape. */
                Assert.Contains("collection_time >= $1", sql, StringComparison.Ordinal);
                /* And selects the timestamp, so the gap policy can judge the restored baseline. */
                Assert.Contains("collection_time", sql[..sql.IndexOf("FROM", StringComparison.Ordinal)], StringComparison.Ordinal);
            }
        }
    }

    /* ---------------- helpers ---------------- */

    /// <summary><c>pg_statement_stats</c> → <c>PgStatementStats</c>: the naming both hosts use for their constants.</summary>
    private static string Pascal(string snake) =>
        string.Concat(snake.Split('_').Select(p => char.ToUpperInvariant(p[0]) + p[1..]));

    /// <summary>Reads a repo file with CRLF normalised, so multi-line regexes here read the same on every
    /// checkout. The root is the tracked solution file, a marker that survives a git worktree (whose
    /// <c>.git</c> is a file) — the RepoFile idiom Darling.Tests consolidated on.</summary>
    private static string ReadRepoFile(string relative) =>
        SplitRepoFile.ReadAllText(Path.Combine(RepoRoot(), relative.Replace('/', Path.DirectorySeparatorChar))).Replace("\r\n", "\n", StringComparison.Ordinal);

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile);
        while (dir is not null && !File.Exists(Path.Combine(dir, "PerformanceMonitor.sln")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.True(dir is not null, $"PerformanceMonitor.sln not found walking up from {thisFile}");
        return dir!;
    }
}
