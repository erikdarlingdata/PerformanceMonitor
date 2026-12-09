/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3928: the PostgreSQL target's five reads of the newest <c>pg_server_config</c> snapshot (the config, posture,
/// blocking-settings and memory families' and the baseline clock's) bound both the snapshot's
/// <c>MAX(collection_time)</c> and the row scan from below by the day before the window's end, and fall back to every
/// retained snapshot only when the day found nothing (<see cref="PgTargetFactCollector.ConfigSnapshotLowerBounds"/>).
/// The table keeps a year of hourly snapshots in one-day chunks. Unbounded, TimescaleDB planned every chunk on each
/// read: 2.5-4.9 s a read at 366 chunks on the CI-sized rig, against about a millisecond bounded.
///
/// <para>The answer is pinned not to move. The fallback keeps "the newest snapshot however old", so a target whose
/// config collector went dark still states its config, and a historical window still reads the snapshot that applied
/// at its own end.</para>
/// </summary>
public sealed class PgTargetConfigSnapshotBoundTests
{
    /// <summary>The six statements: the const, the file that executes it, and the parameter its lower bound takes.</summary>
    private static readonly (string Name, string File, string LowerBound)[] s_reads =
    {
        (nameof(PgTargetFactCollector.PgTargetConfigSnapshotSql), "PgTargetFactCollector.Config.cs", "$3"),
        (nameof(PgTargetFactCollector.PgTargetPostureSql), "PgTargetFactCollector.Posture.cs", "$2"),
        (nameof(PgTargetFactCollector.PgTargetBlockingSettingsSql), "PgTargetFactCollector.Blocking.cs", "$3"),
        (nameof(PgTargetFactCollector.PgTargetMemoryConfigSql), "PgTargetFactCollector.Memory.cs", "$3"),
        (nameof(PgTargetBaselineProvider.PgTargetClockSql), "PgTargetBaselineProvider.Clock.cs", "$3"),
        (nameof(PgTargetFactCollector.StatementsMaxEntriesSql), "PgTargetStatementsEvictionRead.cs", "$3"),
    };

    public static TheoryData<string, string> Statements()
    {
        var data = new TheoryData<string, string>();
        foreach (var (name, _, lowerBound) in s_reads) data.Add(name, lowerBound);
        return data;
    }

    public static TheoryData<string, string> CallSites()
    {
        var data = new TheoryData<string, string>();
        foreach (var (name, file, _) in s_reads) data.Add(name, file);
        return data;
    }

    /// <summary>
    /// Both scans carry the bound. The anchor's <c>MAX</c> alone is not enough: the outer
    /// <c>c.collection_time = (…)</c> can exclude chunks only at run time, so on the rig a read bounded only inside
    /// still planned all 366 chunks.
    /// </summary>
    [Theory]
    [MemberData(nameof(Statements))]
    public void EachRead_BoundsTheAnchorAndTheRowScan_FromBelow(string name, string lowerBound)
    {
        var sql = StripComments(SqlFor(name));
        var bound = Regex.Escape(lowerBound);

        Assert.Equal(2, Regex.Matches(sql, @"collection_time >= " + bound + @"(?!\d)").Count);
        Assert.Matches(new Regex(@"\bc\.collection_time >= " + bound + @"(?!\d)"), sql);
        Assert.Matches(
            new Regex(@"SELECT MAX\(collection_time\)\s+FROM pg_server_config\s+WHERE server_id = \$1\s+AND\s+collection_time >= " + bound + @"(?!\d)"),
            sql);
    }

    /// <summary>
    /// Every call site runs the day first and the fallback second, binding the bound it is on. The loop is the whole
    /// of the semantics: without it the bound would drop a dark target's config instead of only planning less.
    /// </summary>
    [Theory]
    [MemberData(nameof(CallSites))]
    public void EachCallSite_RunsTheDayFirst_AndEveryRetainedSnapshotOnlyWhenThatFoundNothing(string name, string file)
    {
        var code =CSharpSourceWalker.StripCommentsAndStrings(RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Analysis", file));

        Assert.Single(Regex.Matches(code, @"foreach \(var lowerBound in (?:PgTargetFactCollector\.)?ConfigSnapshotLowerBounds\("));
        Assert.Single(Regex.Matches(code, @"new NpgsqlCommand\(" + name + @", connection\)"));
        Assert.Single(Regex.Matches(code, @"cmd\.Parameters\.AddWithValue\(lowerBound\);"));
    }

    /// <summary>
    /// The census that makes the theory above complete: the five files are the only analysis code that reads the
    /// table, and the fact collector's statements over it are exactly the four the theory names. A sixth read joins
    /// the theory, or this reds.
    /// </summary>
    [Fact]
    public void TheFiveReads_AreEveryAnalysisReadOfTheTable()
    {
        var analysisDir = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Analysis");
        var readers = Directory.GetFiles(analysisDir, "*.cs", SearchOption.AllDirectories)
            .Where(path => !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                           && !path.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            .Where(path => File.ReadAllText(path).Contains("FROM pg_server_config", StringComparison.Ordinal))
            .Select(Path.GetFileName)
            .OrderBy(f => f, StringComparer.Ordinal)
            .ToArray();

        var expectedFiles = s_reads.Select(read => read.File).OrderBy(f => f, StringComparer.Ordinal).ToArray();
        Assert.Equal(expectedFiles, readers);

        var factReads = typeof(PgTargetFactCollector)
            .GetFields(BindingFlags.Public | BindingFlags.Static)
            .Where(f => f.IsLiteral && f.Name.EndsWith("Sql", StringComparison.Ordinal)
                        && ((string)f.GetRawConstantValue()!).Contains("FROM pg_server_config", StringComparison.Ordinal))
            .Select(f => f.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();
        var expectedReads = s_reads.Select(read => read.Name)
            .Where(n => n != nameof(PgTargetBaselineProvider.PgTargetClockSql))
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();
        Assert.Equal(expectedReads, factReads);
    }

    /// <summary>The day before the window's end, naive for the <c>timestamp</c> column, then no bound at all.</summary>
    [Fact]
    public void TheBounds_AreTheDayBeforeTheWindowsEnd_ThenNone()
    {
        var bounds = PgTargetFactCollector.ConfigSnapshotLowerBounds(new DateTime(2026, 9, 22, 12, 0, 0, DateTimeKind.Utc));

        Assert.Equal(2, bounds.Length);
        Assert.Equal(new DateTime(2026, 9, 21, 12, 0, 0), bounds[0]);
        Assert.Equal(DateTimeKind.Unspecified, bounds[0].Kind);
        Assert.Equal(TimeSpan.FromHours(24), AnalysisContext.LatestValueLookback);
        Assert.Equal(DateTime.MinValue, bounds[1]);
    }

    internal static string SqlFor(string name)
    {
        var field = typeof(PgTargetFactCollector).GetField(name, BindingFlags.Public | BindingFlags.Static)
                    ?? typeof(PgTargetBaselineProvider).GetField(name, BindingFlags.NonPublic | BindingFlags.Static);
        Assert.NotNull(field);
        return (string)field!.GetRawConstantValue()!;
    }

    private static string StripComments(string sql) =>
        Regex.Replace(sql, @"/\*.*?\*/", " ", RegexOptions.Singleline);
}
