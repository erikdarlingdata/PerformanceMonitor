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
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #2545: the extension capability axis. The assertions are about the DISTINCTIONS the collector has to
/// draw — four states rather than a boolean, and the two catalogs' different scopes — not about wording.
/// </summary>
public class PgExtensionAvailabilityCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static string Sql()
        => PgExtensionAvailabilityCollector.Instance.BuildQuery(new CollectorContext
        {
            ServerId = 42,
            ServerName = "pg-target",
            CollectionTime = new DateTime(2026, 8, 25, 12, 0, 0, DateTimeKind.Utc),
            Deltas = s_deltas,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 17,
            },
            ExcludedDatabases = Array.Empty<string>(),
        }).Text;

    /// <summary>
    /// <c>outdated</c> must be decided by comparing the installed version against the server's default, and
    /// by EQUALITY only. Extension versions are free-form strings, so ordering them needs a parser this has
    /// no business carrying — and the server already names which one is default.
    /// </summary>
    [Fact]
    public void Outdated_ComparesVersionsForInequality_NeverOrdersThem()
    {
        var sql = Sql();

        Assert.Matches(new Regex(@"installed_version\s*<>\s*p?\.?default_version"), sql);
        Assert.DoesNotMatch(new Regex(@"installed_version\s*[<>]\s*(?!>)"), sql.Replace("<>", "!="));
    }

    /// <summary>
    /// A FULL OUTER join, not an inner or a left one. An extension installed in this database but no longer
    /// offered by the server (a downgraded binary, a dropped contrib package) has a row in one catalog and
    /// not the other, and dropping it would hide the case most worth seeing.
    /// </summary>
    [Fact]
    public void TheCatalogsAreFullOuterJoined_SoNeitherSideIsLost()
        => Assert.Equal(2, Regex.Matches(Sql(), @"FULL OUTER JOIN").Count);

    [Fact]
    public void AppliesTo_EveryPostgresTarget()
    {
        foreach (var major in new[] { 13, 14, 16, 17, 18 })
        {
            Assert.True(PgExtensionAvailabilityCollector.Instance.AppliesTo(
                new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major }));
        }
    }

    /// <summary>One SELECT alias per payload column, in order — a mismatch is a silently shifted binary
    /// COPY, which writes every value into the wrong column rather than failing.</summary>
    [Fact]
    public void SelectAliases_MatchThePayloadOrder()
    {
        var expected = PgExtensionAvailabilityCollector.Instance.PayloadColumns.Select(c => c.Name).ToArray();

        /* Scoped to the OUTER select. The CTEs above it alias their own columns with the same keyword, so
           scanning the whole query collects three extra names and reads as an ordering bug in the collector
           rather than as the test looking in the wrong place. The outer SELECT is the only one at column
           zero, which is what this finds. */
        var lines = Sql().Split('\n');
        var outerSelect = Array.FindLastIndex(lines, l => l.TrimEnd() == "SELECT");

        Assert.True(outerSelect >= 0, "the outer SELECT is no longer where this test looks for it");

        var selected = lines
            .Skip(outerSelect)
            .Where(line => !line.TrimStart().StartsWith("FROM", StringComparison.Ordinal)
                        && !line.TrimStart().StartsWith("FULL OUTER JOIN", StringComparison.Ordinal))
            .Select(line => Regex.Match(line, @"\bAS\s+([a-z_]+),?\s*$"))
            .Where(m => m.Success)
            .Select(m => m.Groups[1].Value)
            .ToArray();

        Assert.Equal(expected, selected);
    }
}
