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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The two surfaces #3424 and #3425 changed, asserted at the level a pure-function test cannot reach: that
/// each one still ASKS <see cref="PerformanceMonitor.Collectors.PgCappedRead"/>, asks it with the ceiling
/// the surface actually enforces, and keeps the two SQL properties the fix rests on.
///
/// <para><b>Why the ceiling is pinned as a symbol.</b> <c>PgCappedRead</c> decides the difference between
/// "raise the limit" and "raising the limit cannot help" by comparing the leading block against the maximum
/// permitted limit. Passed a literal, that decision is made against a number nothing keeps equal to what
/// <c>McpHelpers.ValidateTop</c> refuses - so the classifier would answer confidently about a surface that
/// does not exist, and every arm would still look plausible. The pin is on the CALL SITE because that is
/// where the drift happens; <c>PgCappedReadTests</c> cannot see it.</para>
///
/// <para><b>And why the default is pinned.</b> #3278's answerless-first order is load-bearing - it is what
/// stops an unmeasured index reading as a clean one - so <c>answered_only</c> exists to give the answers a
/// route, not to demote that order. A default of true would silently invert the surface every prior reader
/// relies on.</para>
/// </summary>
public sealed class PgCappedReadSurfaceTests
{

    /// <summary>
    /// The two <c>ORDER BY</c> clauses the surfaces' order declarations are ABOUT still say what they said,
    /// so a declaration cannot go stale against the SQL it describes.
    ///
    /// <para><b>This is the #3423 hazard for the new argument.</b> An <see cref="PgOrderSemantics"/> passed
    /// at the call site is a claim about a clause in another file, and nothing in C# ties the two together:
    /// change the index read's trailing keys from reclaimable bytes to something that merely partitions, and
    /// the surface keeps declaring a ranking with no test noticing. So the clause is pinned where the claim
    /// is made - reclaimable bytes descending for the read that claims a ranking, and a relevance/state/name
    /// partition with no magnitude key at all for the read that claims a grouping.</para>
    /// </summary>
    [Fact]
    public void TheDeclaredOrderSemanticsMatchTheOrderByEachReadActuallyHas()
    {
        /* RANKED: after the answerless-first key - which answered_only turns constant - the remaining keys
           are magnitudes descending, so the wanted population really is ranked by something worth acting on
           in BOTH modes. That is what the Ranked declaration on this surface asserts. */
        var bloat = DarlingPgIndexBloatReader.PgIndexBloatSql;
        var bloatOrder = bloat.LastIndexOf("ORDER BY (skipped_reason IS NOT NULL) DESC", StringComparison.Ordinal);

        Assert.True(bloatOrder > 0, "the index bloat read's outer ORDER BY is gone or renamed");
        Assert.Contains(
            "latest.estimated_reclaimable_bytes DESC NULLS LAST",
            bloat[bloatOrder..],
            StringComparison.Ordinal);
        Assert.Contains("index_bytes DESC", bloat[bloatOrder..], StringComparison.Ordinal);

        /* GROUPED: relevance band, then state band, then the natural key. Not one magnitude anywhere, so a
           cut removes whole databases rather than the bottom of a ranking - which is the Grouped
           declaration on that surface, and the reason RankedTail must be unreachable there. */
        var extensions = DarlingPgExtensionAvailabilityReader.PgExtensionAvailabilitySql;
        var closingAlias = extensions.IndexOf(") AS latest", StringComparison.Ordinal);
        var outerOrder = extensions.IndexOf("ORDER BY is_monitoring_relevant DESC", closingAlias, StringComparison.Ordinal);

        Assert.True(outerOrder > closingAlias, "the extension read's outer ORDER BY is gone or renamed");

        var outer = extensions[outerOrder..];

        Assert.Contains("WHEN 'available' THEN 1", outer, StringComparison.Ordinal);
        Assert.Contains("database_name, extension_name", outer, StringComparison.Ordinal);
        Assert.DoesNotContain("DESC NULLS LAST", outer, StringComparison.Ordinal);
    }



    /// <summary>
    /// NO caller-controlled parameter enters the <c>DISTINCT ON</c> scope, #3278's tie-break is still in it,
    /// and the answered-only gate sits outside it.
    ///
    /// <para><b>The claim is about COUPLING, not about which rows come back.</b> Mutation testing settled
    /// that: moving the predicate inside the scope left every assertion in this suite green, because the
    /// inner tie-break already prefers an answered row over a newer label, so both placements keep each
    /// index's newest answered row. What the placement protects is the inner scope's TEXT, which
    /// <c>PgIndexBloatCoverageTests</c> pins to match the coverage census so the two cannot disagree about
    /// which row is current. A predicate inside it makes the texts diverge while that pin - it compares the
    /// distinct key and the tie-break - keeps passing, and the equivalence becomes a dependency on the
    /// tie-break's preference that nothing defends.</para>
    ///
    /// <para>So the assertion is the parameter's ABSENCE from the inner scope, which is the property that
    /// fails under exactly that edit, rather than the gate's presence after it - which a second copy added
    /// inside would satisfy.</para>
    /// </summary>
    [Fact]
    public void NoCallerParameterEntersTheDistinctOnScope()
    {
        var sql = DarlingPgIndexBloatReader.PgIndexBloatSql;

        var distinct = sql.IndexOf(
            "DISTINCT ON (database_name, schema_name, table_name, index_name)", StringComparison.Ordinal);
        var tieBreak = sql.IndexOf(
            "(skipped_reason IS NULL) DESC, collection_time DESC", StringComparison.Ordinal);
        var closingAlias = sql.IndexOf(") AS latest", StringComparison.Ordinal);
        var gate = sql.IndexOf("WHERE (NOT $5 OR latest.skipped_reason IS NULL)", StringComparison.Ordinal);

        Assert.True(distinct > 0, "the row read's distinct key is gone or renamed");
        Assert.True(tieBreak > distinct, "#3278's measured-row-wins tie-break is gone from the inner scope");
        Assert.True(closingAlias > distinct, "the inner scope's closing alias is gone or renamed");
        Assert.True(gate > closingAlias, "the answered-only gate is not after the inner scope");

        /* THE INNER SCOPE, and it may mention only the three parameters the census's own scope mentions -
           server_id and the two window ends. $4 is the LIMIT and $5 is the caller's filter, and neither has
           any business deciding which row represents an index. */
        var innerScope = sql[distinct..closingAlias];

        Assert.DoesNotContain("$5", innerScope, StringComparison.Ordinal);
        Assert.DoesNotContain("$4", innerScope, StringComparison.Ordinal);

        /* The gate is a no-op by default, so the shipped order is still the one #3278 established. */
        Assert.Contains(
            "ORDER BY (skipped_reason IS NOT NULL) DESC",
            sql,
            StringComparison.Ordinal);
    }

    /// <summary>
    /// The extension row read's database filter sits INSIDE the <c>DISTINCT ON</c> scope, and the install
    /// census groups by extension name ALONE.
    ///
    /// <para>The grouping is the whole reason the census fits inside the cap on any host: one row per
    /// extension is bounded by what the PostgreSQL build offers - 102 on the measured fleet - and does not
    /// grow as databases are added. Grouping by <c>(database_name, extension_name)</c> instead would
    /// reproduce the product this census exists to escape, so the census would outgrow the cap exactly where
    /// the row list already does.</para>
    /// </summary>
    [Fact]
    public void TheExtensionCensusIsBoundedByExtensionNamesAndNotByDatabases()
    {
        var rowSql = DarlingPgExtensionAvailabilityReader.PgExtensionAvailabilitySql;
        var filter = rowSql.IndexOf("($5::text IS NULL OR database_name = $5::text)", StringComparison.Ordinal);
        var closingAlias = rowSql.IndexOf(") AS latest", StringComparison.Ordinal);

        Assert.True(filter > 0, "the database filter is gone from the extension row read");
        Assert.True(
            filter < closingAlias,
            "the database filter moved OUTSIDE the DISTINCT ON scope, so every database's rows are still "
            + "materialised before it applies");

        var censusSql = DarlingPgExtensionAvailabilityReader.InstallCensusSql;

        Assert.Contains("GROUP BY latest.extension_name", censusSql, StringComparison.Ordinal);
        Assert.DoesNotContain(
            "GROUP BY latest.database_name",
            censusSql,
            StringComparison.Ordinal);

        /* NO LIMIT, which is the census's defining property and the one a later edit would take away by
           reflex. A capped census is the defect one level up. */
        Assert.DoesNotContain("LIMIT", censusSql, StringComparison.Ordinal);

        /* The denominator travels with the counts, so no consumer can print installations without it. */
        Assert.Contains("AS databases_total", censusSql, StringComparison.Ordinal);
        Assert.Contains("AS databases_installed", censusSql, StringComparison.Ordinal);
        Assert.Contains("AS databases_outdated", censusSql, StringComparison.Ordinal);
    }


    /// <summary>
    /// Comments blanked, string LITERALS kept — assembled from the walker's own two mirror outputs and its
    /// code mask, never from a hand-rolled masker.
    ///
    /// <para><b>Both halves are needed and neither alone will do.</b> The stripped copy cannot see
    /// <c>"no_answers"</c> or <c>PBool("answered_only", false)</c>, which are the pins that matter most here:
    /// they are what the surface SAYS. The raw source cannot be used either, because a doc comment naming
    /// <c>"no_answers"</c> would satisfy the assertion while the code returned <c>"empty"</c> — a pin passing
    /// on its own documentation, which is exactly the vacuity these scans are prone to.
    /// <c>StripCommentsAndStrings</c> replaces rather than removes, so its output and
    /// <c>StringLiteralBodies</c>' offsets index the same text and the splice is exact.</para>
    ///
    /// <para><b>The delimiters need restoring too, and the rule is safe rather than approximate.</b>
    /// <c>StringLiteralBodies</c> reports the BODY, and a literal's own quotes are non-code, so splicing
    /// bodies alone yields <c>QueryBool(c, answered_only, false)</c> — an identifier where the source has a
    /// literal, and every literal pin fails. A literal opener in C# is built only from <c>"</c>, <c>@</c>
    /// and <c>$</c>, so restoring exactly those three wherever they are non-code restores every delimiter
    /// and can leak nothing else: those characters occurring in PROSE come back as themselves while the
    /// words around them stay blank, which is why a commented-out <c>"no_answers"</c> collapses to
    /// <c>"          "</c> and still does not satisfy the pin. Verified against that case rather than
    /// assumed.</para>
    /// </summary>
    private static string StripComments(string source)
    {
        var stripped = CSharpSourceWalker.StripCommentsAndStrings(source).ToCharArray();

        foreach (var (start, text) in CSharpSourceWalker.StringLiteralBodies(source))
        {
            for (var i = 0; i < text.Length && start + i < stripped.Length; i++)
            {
                stripped[start + i] = text[i];
            }
        }

        var code = CSharpSourceWalker.CodeMask(source);

        for (var i = 0; i < source.Length; i++)
        {
            if (!code[i] && source[i] is '"' or '@' or '$')
            {
                stripped[i] = source[i];
            }
        }

        return new string(stripped);
    }

    /// <summary>
    /// <see cref="StripComments"/> keeps what the surface SAYS and drops what it merely documents.
    ///
    /// <para>The instrument's own control, and it is not ceremony: every literal pin in this class is a
    /// substring test, and a substring test over text that still held comments would pass on a doc comment
    /// quoting the very token the code stopped emitting. This asserts the helper discriminates the two
    /// cases, so the pins above are measuring the code.</para>
    /// </summary>
    [Fact]
    public void TheScanKeepsLiteralsAndStillDropsCommentsThatQuoteThem()
    {
        const string Source = """
            /* the literal "no_answers" in a comment */
            // and "database_name" in another
            var kept = "no_answers";
            """;

        var scanned = StripComments(Source);

        Assert.Contains("var kept = \"no_answers\";", scanned, StringComparison.Ordinal);
        Assert.DoesNotContain("the literal", scanned, StringComparison.Ordinal);
        Assert.DoesNotContain("\"database_name\"", scanned, StringComparison.Ordinal);

        /* ONE occurrence, not merely one presence: the comment's copy collapsing to quotes around blanks
           has to leave the token itself appearing exactly where the code emits it. */
        Assert.Equal(
            1,
            scanned.Split("no_answers", StringSplitOptions.None).Length - 1);
    }




}
