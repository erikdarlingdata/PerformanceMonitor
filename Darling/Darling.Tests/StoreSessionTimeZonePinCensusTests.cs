/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4277: every STORE connection string is pinned to session <c>timezone = 'UTC'</c>
/// (<c>PerformanceMonitor.Darling.Storage.DarlingStoreConnection.PinSessionTimeZoneUtc</c>) at the moment the
/// Npgsql connection or data source is built from it, and no MONITORED-target connection string is — a
/// monitored target's own session zone is read on purpose (see <c>PgTargetBaselineProvider.Clock.cs</c>). A
/// source scan rather than a live probe, because every developer and CI store runs UTC, so a missed call site
/// is invisible there — the same reasoning <see cref="StoreSqlClockDisciplineTests"/> gives for scanning
/// source instead of trusting a green suite.
///
/// <para>Found by a full-repo grep for the four ways this codebase opens an Npgsql connection —
/// <c>NpgsqlDataSource.Create(</c>, <c>new NpgsqlDataSourceBuilder(</c>, <c>new NpgsqlConnection(</c> and the
/// fully qualified <c>new Npgsql.NpgsqlConnection(</c> — the same list #4277's own PR body used to find the 25
/// STORE and 4 MONITORED-target call sites this test holds to a floor.</para>
///
/// <para><b>Every pin is direct, on the call line itself.</b> Every call site passes
/// <c>DarlingStoreConnection.PinSessionTimeZoneUtc(...)</c> straight into the constructor argument, which the
/// scan finds textually. Round-1 review on #4285's PR found that an earlier version of this scan also
/// accepted an INDIRECT pin — a bare identifier argument counted as pinned if it was assigned from a
/// <c>PinSessionTimeZoneUtc(...)</c> call anywhere else in the same file, which let an unrelated unpinned
/// reassignment or a second same-named variable pass on trust (<c>DarlingWorker.cs</c> has two
/// <c>storeConnectionString</c> variables). <c>DarlingWorker.RunCollectionLoopAsync</c> now writes the pin
/// inline on the <c>NpgsqlDataSource.Create(...)</c> line itself, so every STORE site the scan finds must show
/// the pin on its own line, with no indirection rule left to fool.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class StoreSessionTimeZonePinCensusTests
{
    /* Measured on dev at #4277: 562 .cs files across the four store-side projects, 29 call sites (25 STORE,
       4 MONITORED-target). Floored well below both so ordinary file churn does not trip them, but a broken
       glob or a desynchronised regex fails loudly instead of reporting a vacuous clean bill of health. */
    private const int MinimumFilesScanned = 400;
    private const int MinimumCallSitesFound = 40;

    /// <summary>
    /// MONITORED-target call sites, named and reasoned — every one connects to a server this service WATCHES,
    /// not to the store, so its own session zone is read on purpose and pinning it would make that read
    /// wrong. Keyed <c>file:member</c>, the same key <see cref="StoreSqlClockDisciplineTests"/>'s own waiver
    /// list uses.
    /// </summary>
    private static readonly HashSet<string> MonitoredTargetSites = new(StringComparer.Ordinal)
    {
        /* #6143: the unpooled data source without type loading that the MonitoredServer connect-and-probe
           (DarlingServerConnector.ConnectPostgresAsync) and the RDS endpoint check's login
           (RdsEndpointVerifier.ProbeLoginAsync) open: both to a MONITORED target, never the store. */
        "DarlingServerConnector.cs:OpenWithoutTypeLoading",

        /* #6143: the per-connection-string data source behind PostgresTargetProvider.CreateConnection (every
           PostgreSQL collector's connection) and CreatePinnedConnection (DarlingWorker's statement-text fetch and
           hypothetical-index experiment, both on runtime.ConnectionString): always a MONITORED target. */
        "PostgresTargetProvider.cs:BuildDataSource",

        /* #10242: the connection PostgresRemediationExecutor signs in with on a MONITORED target to end a backend. The entry point of
           PostgresConnectionOpen that takes a connection string makes it, so the second open of a sign-in that lost its reply is built
           from the string the executor built. Never the store. */
        "PostgresConnectionOpen.cs:OpenAsync",
    };

    [Fact]
    public void EveryStoreConnectionStringSourcePinsItsSessionTimeZoneToUtc()
    {
        var scan = Scan();

        Assert.True(
            scan.FilesScanned >= MinimumFilesScanned,
            $"scanned only {scan.FilesScanned} store-side source files (floor {MinimumFilesScanned}) — the "
            + "scan would pass vacuously. Check the roots in StoreSourceFiles.");
        Assert.True(
            scan.Sites.Count >= MinimumCallSitesFound,
            $"found only {scan.Sites.Count} Npgsql connection call sites (floor {MinimumCallSitesFound}) — "
            + "check the four patterns in CallSiteRegex.");

        var offenders = UnpinnedStoreSites(scan.Sites);

        Assert.True(
            offenders.Count == 0,
            "a STORE connection string is not pinned to session timezone UTC:" + Environment.NewLine
            + string.Join(Environment.NewLine, offenders) + Environment.NewLine
            + "Route it through DarlingStoreConnection.PinSessionTimeZoneUtc(...) — or, if it truly connects "
            + "to a MONITORED target, add its file:member key to MonitoredTargetSites with the reason.");
    }

    [Fact]
    public void NoMonitoredTargetConnectionStringIsPinned()
    {
        var scan = Scan();
        var byKey = scan.Sites.ToLookup(s => s.Key);

        var missing = MonitoredTargetSites.Where(key => !byKey.Contains(key)).ToList();

        Assert.True(
            missing.Count == 0,
            "a listed MONITORED-target site was not found by the scan (renamed, removed, or moved) — update "
            + "MonitoredTargetSites: " + string.Join(", ", missing));

        var wronglyPinned = PinnedTargetSites(scan.Sites);

        Assert.True(
            wronglyPinned.Count == 0,
            "a MONITORED-target connection string is pinned to UTC — its own session zone must be read on "
            + "purpose (see PgTargetBaselineProvider.Clock.cs), so pinning it makes that read wrong: "
            + string.Join(", ", wronglyPinned));
    }

    private static string MemberSource(string call, string member = "M") =>
        "namespace N\n{\n    public class A\n    {\n        public void " + member + "(string cs)\n        {\n            " + call + ";\n        }\n    }\n}\n";

    /// <summary>
    /// #10270: the store sites sit behind <c>PostgresTlsChainPolicy</c>, so the scan reads its three calls as well as the raw
    /// constructions. The red proof that the new spelling is held as strictly as the old one: each factory call that drops the
    /// inline pin is an offender, each that keeps it is not, a raw construction is still found, and the scan sees all of them.
    /// </summary>
    [Fact]
    public void AFactoryCallThatDropsTheInlinePin_IsAnOffender_AsARawConstructionIs()
    {
        var calls = new[]
        {
            "var c = PostgresTlsChainPolicy.CreateConnection({0})",
            "var d = PostgresTlsChainPolicy.CreateDataSource({0})",
            "var b = PostgresTlsChainPolicy.CreateDataSourceBuilder({0})",
            "var r = new NpgsqlConnection({0})",
        };

        foreach (var call in calls)
        {
            var dropped = SitesIn("A.cs", MemberSource(string.Format(call, "cs")));
            Assert.Single(dropped);
            Assert.Single(UnpinnedStoreSites(dropped));

            var kept = SitesIn("A.cs", MemberSource(string.Format(call, "DarlingStoreConnection.PinSessionTimeZoneUtc(cs)")));
            Assert.Single(kept);
            Assert.Empty(UnpinnedStoreSites(kept));
        }

        /* A pin written only in a neighbouring statement is no pin: the rule reads the call's own arguments. */
        var elsewhere = SitesIn("A.cs", MemberSource("var p = DarlingStoreConnection.PinSessionTimeZoneUtc(cs); var c = PostgresTlsChainPolicy.CreateConnection(p)"));
        Assert.Single(UnpinnedStoreSites(elsewhere));
    }

    /// <summary>
    /// #10270: the two named MONITORED-target keys still bind through the factory calls. The unpinned target call is accepted, a
    /// pinned one is reported, and the key is the same <c>file:member</c> the raw construction had.
    /// </summary>
    [Fact]
    public void ATargetFactoryCall_IsKeyedByFileAndMember_AndIsReportedWhenItIsPinned()
    {
        var unpinnedBuilder = SitesIn("PostgresTargetProvider.cs", MemberSource("var b = PostgresTlsChainPolicy.CreateDataSourceBuilder(connectionString)", "BuildDataSource"));
        Assert.Equal("PostgresTargetProvider.cs:BuildDataSource", Assert.Single(unpinnedBuilder).Key);
        Assert.Empty(UnpinnedStoreSites(unpinnedBuilder));
        Assert.Empty(PinnedTargetSites(unpinnedBuilder));

        var pinnedBuilder = SitesIn("DarlingServerConnector.cs", MemberSource("var b = PostgresTlsChainPolicy.CreateDataSourceBuilder(DarlingStoreConnection.PinSessionTimeZoneUtc(cs))", "OpenWithoutTypeLoading"));
        Assert.Equal("DarlingServerConnector.cs:OpenWithoutTypeLoading", Assert.Single(pinnedBuilder).Key);
        Assert.Single(PinnedTargetSites(pinnedBuilder));
    }

    /* ---------------- scan ---------------- */

    private readonly record struct CallSite(string Key, string File, int Line, string Argument, bool Pinned);

    private readonly record struct CensusScan(int FilesScanned, IReadOnlyList<CallSite> Sites);

    /// <summary>The four raw ways this codebase opens an Npgsql connection, and the three calls of
    /// <c>PostgresTlsChainPolicy</c> (#10270), the one place the raw constructions now live. A site is a site whichever
    /// way it is spelled, so a raw construction that returns outside the shared file is still found and must still carry
    /// its pin, and a factory call is held to the same pin and the same two target keys the raw construction was.</summary>
    private static readonly Regex CallSiteRegex = new(
        @"NpgsqlDataSource\.Create\(|new\s+NpgsqlDataSourceBuilder\(|new\s+NpgsqlConnection\(|new\s+Npgsql\.NpgsqlConnection\("
        + @"|PostgresTlsChainPolicy\.Create(?:Connection|DataSource|DataSourceBuilder)\(",
        RegexOptions.Compiled);

    /// <summary>The file that holds the raw constructions: its factory methods pass the caller's already pinned string through,
    /// so the pin rule is judged at each caller, not here.</summary>
    private const string SharedPolicyFile = "PostgresTlsChainPolicy.cs";

    private static CensusScan Scan([CallerFilePath] string thisFile = "")
    {
        var files = 0;
        var sites = new List<CallSite>();

        foreach (var path in StoreSourceFiles(thisFile))
        {
            files++;
            sites.AddRange(SitesIn(Path.GetFileName(path), File.ReadAllText(path)));
        }

        return new CensusScan(files, sites);
    }

    /// <summary>Every call site in one file's <paramref name="text"/>, keyed <c>file:member</c>.</summary>
    private static List<CallSite> SitesIn(string name, string text)
    {
        var sites = new List<CallSite>();
        CSharpMemberMap.MemberMap? members = null;

        foreach (Match match in CallSiteRegex.Matches(text))
        {
            var openParen = match.Index + match.Length - 1;
            var argument = ArgumentSpan(text, openParen)
                ?? throw new InvalidOperationException($"{name}: unterminated call at offset {match.Index}");

            members ??= CSharpMemberMap.Of(text);
            var member = CSharpMemberMap.EnclosingMember(members, match.Index);
            var line = CSharpMemberMap.LineOf(text, match.Index);

            sites.Add(new CallSite(
                name + ":" + member,
                name,
                line,
                Collapse(argument),
                ArgumentIsPinned(argument)));
        }

        return sites;
    }

    /// <summary>The sites that are neither pinned nor named in <see cref="MonitoredTargetSites"/>.</summary>
    private static List<string> UnpinnedStoreSites(IEnumerable<CallSite> sites) =>
        sites
            .Where(s => !s.Pinned && !MonitoredTargetSites.Contains(s.Key))
            .Select(s => $"{s.Key} ({s.File}:{s.Line}) — {s.Argument}")
            .ToList();

    /// <summary>The named MONITORED-target sites that are pinned.</summary>
    private static List<string> PinnedTargetSites(IEnumerable<CallSite> sites) =>
        sites
            .Where(s => MonitoredTargetSites.Contains(s.Key) && s.Pinned)
            .Select(s => $"{s.Key} ({s.File}:{s.Line})")
            .ToList();

    /// <summary>Whether <paramref name="argument"/> (the balanced-paren span passed to the connection
    /// constructor) is pinned — DIRECTLY, by calling <c>PinSessionTimeZoneUtc</c> inline on the same call. No
    /// indirect form counts (round-1 review on #4285's PR): a bare identifier used to pass if it was assigned
    /// from a pin call anywhere else in the file, which couldn't tell that assignment apart from an unrelated
    /// same-named variable or a later unpinned reassignment of the same one.</summary>
    private static bool ArgumentIsPinned(string argument)
    {
        return argument.Contains("PinSessionTimeZoneUtc", StringComparison.Ordinal);
    }

    /// <summary>The balanced-paren span starting at <paramref name="openParen"/> (which must hold <c>(</c>),
    /// through its matching close — the connection constructor's whole argument list, however many calls are
    /// nested inside it.</summary>
    private static string? ArgumentSpan(string text, int openParen)
    {
        var depth = 0;

        for (var i = openParen; i < text.Length; i++)
        {
            if (text[i] == '(')
            {
                depth++;
            }
            else if (text[i] == ')')
            {
                depth--;

                if (depth == 0)
                {
                    return text[openParen..(i + 1)];
                }
            }
        }

        return null;
    }

    private static string Collapse(string span)
    {
        var one = Regex.Replace(span.Trim(), @"\s+", " ");

        return one.Length <= 160 ? one : one[..160] + "…";
    }

    /// <summary>The store-side projects that can open an Npgsql connection: the storage helpers, the service
    /// (worker, MCP/web hosts, CLI verbs, managed-runtime bootstrap), the analysis project, and the viewer.
    /// Lite is excluded — it has no Npgsql dependency at all (DuckDB), see the Lite check in #4277's PR
    /// body.</summary>
    private static IEnumerable<string> StoreSourceFiles(string thisFile)
    {
        var darlingDir = Path.GetFullPath(Path.Combine(Path.GetDirectoryName(thisFile)!, ".."));

        var roots = new[]
        {
            Path.Combine(darlingDir, "PerformanceMonitor.Darling.Storage"),
            Path.Combine(darlingDir, "PerformanceMonitor.Darling.Service"),
            Path.Combine(darlingDir, "PerformanceMonitor.Darling.Viewer"),
            Path.Combine(darlingDir, "PerformanceMonitor.Darling.Analysis"),
        };

        foreach (var root in roots)
        {
            foreach (var path in Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories))
            {
                if (path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                    || path.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                    || Path.GetFileName(path) == SharedPolicyFile)
                {
                    continue;
                }

                yield return path;
            }
        }
    }
}
