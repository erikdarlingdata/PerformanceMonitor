/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Cross-SKU parity guard for the QUERY_HIGH_DOP staleness cross-check: #2705's guard, spliced from
/// <c>PerformanceMonitor.Common.QueryHighDopSignature</c> into both stores' reads (#8471). Built to the shape
/// <c>ParameterSensitivityFiringSignatureParityTests</c> established in #2998, because this is the defect
/// that guard exists to catch and did not cover.
///
/// <para><b>What the cross-check is.</b> <c>max_dop</c> on <c>v_query_stats</c> is
/// <c>sys.dm_exec_query_stats</c>' LIFETIME max for the plan's time in cache, so a plan compiled before
/// <c>max degree of parallelism</c> was lowered keeps reporting the old higher DOP until it is evicted or
/// recompiled. A reading that EXCEEDS what the server's current MAXDOP can produce is impossible under
/// today's configuration, so it provably predates the change that set it and must not be counted. Each
/// store's fact collector therefore resolves the server's current MAXDOP in a <c>current_maxdop</c> CTE
/// and cross-checks the per-query reading against it. One copy per SKU, two in total.</para>
///
/// <para><b>Why it matters more than a noisy finding.</b> Lowering MAXDOP is the ordinary remediation FOR
/// this finding. Without the cross-check the finding keeps firing from plans cached before the change, so
/// its own remediation does not make it stop, and the advice it drives is to do what has already been
/// done.</para>
///
/// <para><b>The two carve-outs are load-bearing in the OTHER direction.</b> A <c>current_maxdop</c> of 0
/// (unlimited) and an absent config row both make no configuration claim, so both must leave the count
/// ALONE. Getting either backwards suppresses the finding entirely, which is worse than over-reporting
/// because nothing then surfaces it — <see cref="EveryHighDopCount_CarriesTheStalenessCrossCheck"/> and
/// <see cref="TheNullSafeJoin_IsPinnedInBothStores"/> are what hold that shape.</para>
///
/// <para><b>Scope: the predicate, not the text.</b> The two stores' SQL diverges legitimately and
/// permanently — Darling reads <c>server_config</c> directly because its store has no <c>v_</c> views,
/// where Lite must read <c>v_server_config</c> (its <c>v_</c> views union the live tables with archived
/// Parquet, and <c>Lite.Tests.AnalysisDataSpanTests.AnalysisPipeline_NeverReadsAnArchivableTableRaw</c>
/// positively REQUIRES that form under Lite's analysis tree). The config SOURCE is therefore declared per
/// file and pinned per store, while the cross-check predicate itself is dialect-free and pinned
/// identically.</para>
///
/// <para><b>Where the halves live.</b> This file does the cross-store work because <c>build.yml</c>'s
/// <c>darling</c> path filter covers the whole Darling tree AND every Lite <c>.cs</c> file, so it runs on
/// an edit to either analysis tree. Lite's twin,
/// <c>Lite.Tests.QueryHighDopStaleMaxDopParityTests</c>, declares Lite's own half and meta-pins
/// <see cref="LiteGuardCopies"/> and <see cref="CanonicalStaleMaxDopGuard"/> out of this file, so raising
/// a number or retuning a literal in one guard without the other fails. Its filter, <c>lite</c>, covers
/// Darling's test tree — exactly the edits that could weaken this file.</para>
/// </summary>
public sealed class QueryHighDopStaleMaxDopParityTests
{
    /// <summary>
    /// The cross-check, normalized: runs of whitespace collapsed to single spaces. Every copy in either
    /// store reduces to exactly this, which is the parity claim in one line. Lite's twin declares the
    /// identical literal and its meta-pin compares the two, so the floor and the unlimited sentinel
    /// cannot be retuned on one side alone.
    ///
    /// <para>Written as a concatenation of plain string segments, none containing a quote or a backslash,
    /// because Lite's meta-pin reconstructs it by reading THIS FILE as source — no test project
    /// references both SKUs' assemblies. That parser is self-validated against an in-memory copy of the
    /// same literal on both sides, so a parser bug fails loudly instead of green-washing drift.</para>
    /// </summary>
    internal const string CanonicalStaleMaxDopGuard =
        "COUNT(DISTINCT CASE WHEN v.max_dop > 8 " +
        "AND (m.value_in_use IS NULL OR m.value_in_use = 0 OR v.max_dop <= m.value_in_use) " +
        "THEN COALESCE(v.database_name, '') || '/' || COALESCE(v.query_hash, '') END) AS high_dop_queries";


    /// <summary>
    /// Copies of the cross-check in LITE's analysis tree. Lite's twin declares the same number for its
    /// own half and reads this constant back out of this file, so neither side can be raised alone.
    /// </summary>
    internal const int LiteGuardCopies = 1;

    /// <summary>
    /// The cross-check, per file, across BOTH stores — a floor and a ceiling — with the config source
    /// each store legitimately reads. Naming the count per file is what makes a copy silently dropped
    /// from one SKU fail: a bare total would let a Darling copy move to Lite and still add up.
    /// </summary>
    private static readonly (string RelativePath, int Copies, string ConfigSource)[] ExpectedCopies =
    [
        ("Darling/PerformanceMonitor.Darling.Analysis/PgFactCollector.QueryPerf.cs", 1, "server_config"),
        ("Lite/Analysis/DuckDbFactCollector.QueryPerf.cs", 1, "v_server_config"),
    ];

    /// <summary>
    /// Every read that COUNTS high-DOP queries at all, guarded or not. This is the census the cross-check
    /// has to cover: the floor and its operator are captured so a retuned copy is still FOUND and then
    /// reported as a wrong value rather than vanishing. Deliberately looser than
    /// <see cref="StaleMaxDopGuard"/> — the whole point is that a count WITHOUT the cross-check still
    /// lands here.
    /// </summary>
    private static readonly Regex HighDopCount = new(
        @"COUNT\([ \t]*(?:DISTINCT[ \t]+)?CASE[ \t]+WHEN[ \t]+(?:[A-Za-z_]\w*\.)?max_dop[ \t]*(?<floorOp>>=?)[ \t]*(?<floor>\d+)",
        RegexOptions.IgnoreCase);

    /// <summary>
    /// The cross-check as a shape: every token pinned literally EXCEPT the DOP floor and the unlimited
    /// sentinel, which are captured so a skewed copy is still found and reported as a wrong value.
    /// Adjacency is pinned with <c>[ \t]</c> rather than <c>\s</c> so a blank line or a reordering cannot
    /// slide past.
    /// </summary>
    private static readonly Regex StaleMaxDopGuard = new(
        @"COUNT\([ \t]*DISTINCT[ \t]+CASE[ \t]+WHEN[ \t]+v\.max_dop[ \t]*(?<floorOp>>=?)[ \t]*(?<floor>\d+)[ \t]*\r?\n"
        + @"[ \t]*AND[ \t]+\([ \t]*m\.value_in_use[ \t]+IS[ \t]+NULL[ \t]+OR[ \t]+"
        + @"m\.value_in_use[ \t]*=[ \t]*(?<unlimited>\d+)[ \t]+OR[ \t]+"
        + @"v\.max_dop[ \t]*<=[ \t]*m\.value_in_use[ \t]*\)[ \t]*\r?\n"
        + @"[ \t]*THEN[ \t]+COALESCE\(v\.database_name,[ \t]*''\)[ \t]*\|\|[ \t]*'/'[ \t]*\|\|[ \t]*COALESCE\(v\.query_hash,[ \t]*''\)"
        + @"[ \t]+END\)[ \t]+AS[ \t]+high_dop_queries",
        RegexOptions.IgnoreCase);

    /// <summary>
    /// The CTE that resolves the server's CURRENT MAXDOP. The config source is captured because it is the
    /// one part that legitimately differs by store; everything that decides WHICH row wins is pinned,
    /// because a copy that reads the oldest capture, or an unrelated setting, would cross-check against a
    /// number that means nothing.
    /// </summary>
    private static readonly Regex CurrentMaxDopCte = new(
        @"WITH[ \t]+current_maxdop[ \t]+AS[ \t]*\r?\n"
        + @"[ \t]*\([ \t]*\r?\n"
        + @"[ \t]*SELECT[ \t]+value_in_use[ \t]*\r?\n"
        + @"[ \t]*FROM[ \t]+(?<source>v_server_config|server_config)[ \t]*\r?\n"
        + @"[ \t]*WHERE[ \t]+server_id[ \t]*=[ \t]*\$\d+[ \t]*\r?\n"
        + @"[ \t]*AND[ \t]+configuration_name[ \t]*=[ \t]*'max degree of parallelism'[ \t]*\r?\n"
        + @"[ \t]*AND[ \t]+capture_time[ \t]*<=[ \t]*\$\d+[ \t]*\r?\n"
        + @"[ \t]*ORDER[ \t]+BY[ \t]+capture_time[ \t]+DESC[ \t]*\r?\n"
        + @"[ \t]*LIMIT[ \t]+1[ \t]*\r?\n"
        + @"[ \t]*\)",
        RegexOptions.IgnoreCase);

    /// <summary>
    /// The NULL-safe join. <c>LEFT JOIN ... ON true</c> against a one-row CTE is what makes an absent
    /// config row arrive as NULL and take the leave-the-count-alone arm. An inner join instead would
    /// return NO ROWS at all on a server with no collected config, so QUERY_HIGH_DOP — and every other
    /// fact this read emits — would silently vanish rather than being over-reported.
    /// </summary>
    private static readonly Regex NullSafeJoin = new(
        @"LEFT[ \t]+JOIN[ \t]+current_maxdop[ \t]+AS[ \t]+m[ \t]+ON[ \t]+true",
        RegexOptions.IgnoreCase);








    /// <summary>
    /// The discriminators, pinned in BOTH directions against literals written for the purpose. A scan
    /// whose pattern has quietly stopped matching reports a clean bill of health, which is worse than no
    /// scan — so every negative claim above is backed by a positive control through the identical regex.
    /// </summary>
    [Fact]
    public void TheDiscriminators_MatchTheShippedForms_AndSkew_ButNotABareProjection()
    {
        /* The shipped layout, in both line endings: the committed blobs are pure LF while the working
           tree is CRLF, so both have to reduce to one answer. */
        string[] shipped =
        [
            "    COUNT(DISTINCT CASE WHEN v.max_dop > 8\r\n"
            + "                AND (m.value_in_use IS NULL OR m.value_in_use = 0 OR v.max_dop <= m.value_in_use)\r\n"
            + "               THEN COALESCE(v.database_name, '') || '/' || COALESCE(v.query_hash, '') END) AS high_dop_queries,\r\n",

            "    COUNT(DISTINCT CASE WHEN v.max_dop > 8\n"
            + "                AND (m.value_in_use IS NULL OR m.value_in_use = 0 OR v.max_dop <= m.value_in_use)\n"
            + "               THEN COALESCE(v.database_name, '') || '/' || COALESCE(v.query_hash, '') END) AS high_dop_queries,\n",
        ];

        foreach (var sql in shipped)
        {
            var m = StaleMaxDopGuard.Match(sql);
            Assert.True(m.Success, "the discriminator missed a shipped cross-check form");
            Assert.Equal(CanonicalStaleMaxDopGuard, Normalize(m.Value));
            Assert.True(HighDopCount.IsMatch(sql), "the census pattern missed a shipped high-DOP count");
        }

        /* THE DEFECT ITSELF — #2999's Lite read as it stood. It must land in the CENSUS and must NOT
           match the guard, or EveryHighDopCount_CarriesTheStalenessCrossCheck cannot see it. */
        const string unguarded = "    COUNT(CASE WHEN max_dop > 8 THEN 1 END) AS high_dop_queries,\r\n";
        Assert.True(
            HighDopCount.IsMatch(unguarded),
            "the census pattern does not see an UNGUARDED high-DOP count — the #2999 defect would pass");
        Assert.False(
            StaleMaxDopGuard.IsMatch(unguarded),
            "the guard pattern matched an unguarded high-DOP count");

        /* SKEW — each must still MATCH, so it lands in the census and is reported as a wrong value, and
           must NOT reduce to the canonical cross-check. */
        (string Sql, string What)[] skews =
        [
            (shipped[0].Replace("max_dop > 8", "max_dop > 16", StringComparison.Ordinal), "DOP floor raised"),
            (shipped[0].Replace("max_dop > 8", "max_dop >= 8", StringComparison.Ordinal), "DOP floor operator loosened"),
            (shipped[0].Replace("value_in_use = 0", "value_in_use = 1", StringComparison.Ordinal), "unlimited sentinel changed"),
        ];

        foreach (var (sql, what) in skews)
        {
            var m = StaleMaxDopGuard.Match(sql);
            Assert.True(
                m.Success,
                $"the discriminator stopped matching a skewed copy ({what}) — it would be reported as a "
                + "missing copy rather than a skewed literal");
            Assert.NotEqual(CanonicalStaleMaxDopGuard, Normalize(m.Value));
        }

        /* CARVE-OUTS DROPPED. Either one alone inverts the fix: without the NULL arm a server with no
           collected config stops reporting, without the zero arm an unlimited server does. Both must
           leave the census — the copy is no longer the cross-check — while still being counted as a
           high-DOP read, so the pairing assertion is what reports them. */
        (string Sql, string What)[] mutilated =
        [
            (shipped[0].Replace("m.value_in_use IS NULL OR ", "", StringComparison.Ordinal), "NULL carve-out dropped"),
            (shipped[0].Replace("m.value_in_use = 0 OR ", "", StringComparison.Ordinal), "unlimited carve-out dropped"),
            (shipped[0].Replace(" OR v.max_dop <= m.value_in_use", "", StringComparison.Ordinal), "ceiling test dropped"),
        ];

        foreach (var (sql, what) in mutilated)
        {
            Assert.False(
                StaleMaxDopGuard.IsMatch(sql),
                $"the guard pattern matched a cross-check with the {what}");
            Assert.True(
                HighDopCount.IsMatch(sql),
                $"the census pattern lost sight of the read when the {what} — it would be reported as a "
                + "deleted read rather than an unguarded one");
        }

        /* BARE PROJECTIONS — real lines from this corpus. max_dop is projected by both stores'
           drill-downs and activity reads; a pattern keyed on the column rather than on the COUNT would
           flag every one of them. */
        string[] benign =
        [
            "       MAX(max_dop) AS max_dop,",
            "    MAX(max_dop) AS max_dop",
            "    MAX(dop) AS max_dop,",
            "                max_dop = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),",
            "                        [\"max_dop\"] = maxDop",
            /* And a genuinely unrelated COUNT(CASE WHEN ...) from the same read. */
            "    COUNT(CASE WHEN v.delta_spills > 0 THEN 1 END) AS spilling_queries,",
        ];

        foreach (var sql in benign)
        {
            Assert.False(HighDopCount.IsMatch(sql), $"the census pattern dragged in a benign form: {sql}");
            Assert.False(StaleMaxDopGuard.IsMatch(sql), $"the guard pattern dragged in a benign form: {sql}");
        }

        /* The CTE and join discriminators need their own positive control, for the same reason. */
        const string shippedCte =
            "WITH current_maxdop AS\r\n"
            + "(\r\n"
            + "    SELECT value_in_use\r\n"
            + "    FROM v_server_config\r\n"
            + "    WHERE server_id = $1\r\n"
            + "    AND   configuration_name = 'max degree of parallelism'\r\n"
            + "    AND   capture_time <= $3\r\n"
            + "    ORDER BY capture_time DESC\r\n"
            + "    LIMIT 1\r\n"
            + ")\r\n";

        var cte = CurrentMaxDopCte.Match(shippedCte);
        Assert.True(cte.Success, "the CTE discriminator missed a shipped current_maxdop CTE");
        Assert.Equal("v_server_config", cte.Groups["source"].Value);

        Assert.False(
            CurrentMaxDopCte.IsMatch(
                shippedCte.Replace("capture_time DESC", "capture_time ASC", StringComparison.Ordinal)),
            "the CTE discriminator accepted the OLDEST config capture");
        Assert.False(
            CurrentMaxDopCte.IsMatch(
                shippedCte.Replace(
                    "'max degree of parallelism'",
                    "'cost threshold for parallelism'",
                    StringComparison.Ordinal)),
            "the CTE discriminator accepted an unrelated configuration setting");
        Assert.False(
            CurrentMaxDopCte.IsMatch(
                shippedCte.Replace("    AND   capture_time <= $3\r\n", "", StringComparison.Ordinal)),
            "the CTE discriminator accepted a capture stored after the window's end");

        Assert.Matches(NullSafeJoin, "LEFT JOIN current_maxdop AS m ON true\r\n");
        Assert.False(
            NullSafeJoin.IsMatch("INNER JOIN current_maxdop AS m ON true\r\n"),
            "the join discriminator accepted an inner join");
        Assert.False(
            NullSafeJoin.IsMatch("JOIN current_maxdop AS m ON true\r\n"),
            "the join discriminator accepted a bare (inner) join");
    }



    /// <summary>
    /// Reconstructs a <c>CanonicalStaleMaxDopGuard</c> declaration from C# source, for the half of the
    /// pair that cannot reference the other SKU's assembly.
    /// </summary>
    internal static string ParseCanonicalCrossCheck(string source, string label)
    {
        var start = source.IndexOf("CanonicalStaleMaxDopGuard =", StringComparison.Ordinal);
        Assert.True(start >= 0, $"{label} no longer declares CanonicalStaleMaxDopGuard.");

        var end = source.IndexOf(';', start);
        Assert.True(end > start, $"{label}'s CanonicalStaleMaxDopGuard declaration is unterminated.");

        var declaration = source[start..end];

        /* The literal is deliberately escape-free on both sides, so the segment pattern below is exact
           rather than approximate. A backslash appearing here means the declaration changed shape and the
           parser is no longer reading what it thinks it is. */
        Assert.DoesNotContain("\\", declaration, StringComparison.Ordinal);

        var segments = Regex.Matches(declaration, "\"(?<s>[^\"]*)\"")
            .Select(m => m.Groups["s"].Value)
            .ToList();

        Assert.True(segments.Count > 0, $"{label}'s CanonicalStaleMaxDopGuard parsed to nothing.");

        return string.Concat(segments);
    }

    /// <summary>Collapses runs of whitespace to single spaces.</summary>
    private static string Normalize(string block) => Regex.Replace(block, @"\s+", " ").Trim();


    /* -- Source location. Resolved by walking up from this file, the way the sibling scans do. -- */



}
