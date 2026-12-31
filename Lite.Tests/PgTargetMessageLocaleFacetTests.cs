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
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #3061: the <c>message_locale</c> facet on <c>pg_plan_capture_readiness</c>.
///
/// <para><b>What this is defending.</b> Four target-side readers match PostgreSQL's ENGLISH message text in
/// a customer-owned instance's server log. PostgreSQL translates its own messages under <c>lc_messages</c>,
/// the severity label included, so on a target running any other locale they go blind — and for
/// <c>pg_deadlocks</c> the blind state and the healthy state are the same empty result. The facet turns that
/// silent zero into a named unmet precondition. Making the parsers locale-aware was explicitly NOT the
/// scope; saying the precondition is unmet is the honest alternative to pretending to read.</para>
///
/// <para><b>Why the assertions look like this.</b> The issue's own standard: a pin that merely checks the
/// English tokens are still present cannot see this class of defect at all. So the locale predicate is
/// EXTRACTED FROM THE SHIPPED QUERY and evaluated against real locale names, rather than retyped here —
/// a retyped copy proves the transcription works, which is not the claim. PostgreSQL cannot be run on the
/// development host, so those patterns are evaluated with .NET's engine. They use only syntax
/// whose meaning is identical in PostgreSQL's ARE and in .NET. That is the honest limit of what is provable
/// here, and it is stated rather than implied.</para>
/// </summary>
public sealed class PgTargetMessageLocaleFacetTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static string Sql()
        => PgPlanCaptureReadinessCollector.Instance.BuildQuery(new CollectorContext
        {
            ServerId = 42,
            ServerName = "pg-target",
            CollectionTime = new DateTime(2026, 9, 5, 12, 0, 0, DateTimeKind.Utc),
            Deltas = s_deltas,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 16,
            },
            ExcludedDatabases = Array.Empty<string>(),
        }).Text;

    /* Both halves of the locale test, lifted out of the SHIPPED query with the operator that carries their
       case sensitivity: `~` is case-sensitive and `~*` is not, and which one each pattern gets is
       load-bearing rather than incidental. Anchored on the coalesce over message_locale so this cannot
       accidentally pick up the shared_preload_libraries regex, which is the only other one in the file. */
    private static List<(string Pattern, bool CaseSensitive)> ExtractLocalePredicate(string sql)
        => Regex.Matches(sql, @"message_locale, ''\)\s*(~\*?)\s*'([^']*)'")
                .Select(m => (m.Groups[2].Value, m.Groups[1].Value == "~"))
                .ToList();

    private static bool IsSatisfied(string sql, string localeValue)
        => ExtractLocalePredicate(sql)
           .Any(p => Regex.IsMatch(
                         localeValue,
                         p.Pattern,
                         p.CaseSensitive ? RegexOptions.None : RegexOptions.IgnoreCase));

    /// <summary>
    /// The assertion the issue asked for, stated as the RELATION rather than as either side: the locales the
    /// facet calls satisfied are exactly the ones under which PostgreSQL leaves its message catalogue
    /// untranslated, so a target running anything else FAILS TO BE SATISFIED rather than silently missing.
    ///
    /// <para><b>The adversarial values are the point of this test</b>, and one of them was found by
    /// mutating the shipped predicate rather than by reasoning about it. The mistake that matters is
    /// DROPPING THE ANCHOR: <c>Czech_Czech Republic.1250</c> and <c>Chinese (Simplified)_China.936</c> are
    /// real Windows locale names that begin with a literal upper-case <c>C</c>, so an unanchored
    /// <c>^C</c> reports both as the C locale — a translated catalogue declared readable, which is the exact
    /// answer this facet exists to prevent. Neither is visible to a test built only from plausible values.
    /// </para>
    ///
    /// <para><b>What is NOT load-bearing, established by mutation and recorded so nobody re-adds it:</b>
    /// case sensitivity on the C family. <c>ca_ES</c> (Catalan) and <c>cs_CZ</c> (Czech) are kept below
    /// because they are the obvious near-misses, but the ANCHOR rejects them however case is treated — a
    /// case-insensitive C test was mutated in and every assertion here still passed. So the predicate
    /// matches case-insensitively on purpose: no language has the ISO code <c>c</c>, and
    /// <c>posix</c>/<c>POSIX</c> spelling variation is real. <c>posix</c> below is what fails if someone
    /// tightens it back.</para>
    /// </summary>
    [Theory]
    // The C family: no catalogue to load, so nothing to translate.
    [InlineData("C", true)]
    [InlineData("C.UTF-8", true)]
    [InlineData("C.utf8", true)]
    [InlineData("POSIX", true)]
    // Case-insensitively, on purpose - see the type comment. This is what a tightened C test breaks.
    [InlineData("posix", true)]
    [InlineData("POSIX.UTF-8", true)]
    // The catalogue's own source language: gettext hands back the msgid unchanged.
    [InlineData("en_US.UTF-8", true)]
    [InlineData("en_US.utf8", true)]
    [InlineData("en_GB.UTF-8", true)]
    [InlineData("en_AU", true)]
    [InlineData("en", true)]
    // The Windows form of the same.
    [InlineData("English_United States.1252", true)]
    // Translated catalogues, which is the whole exposure.
    [InlineData("de_DE.UTF-8", false)]
    [InlineData("de_DE", false)]
    [InlineData("fr_FR.UTF-8", false)]
    [InlineData("ja_JP.UTF-8", false)]
    [InlineData("ru_RU.UTF-8", false)]
    [InlineData("zh_CN.UTF-8", false)]
    [InlineData("pt_BR.UTF-8", false)]
    [InlineData("es_ES.UTF-8", false)]
    // ADVERSARIAL - the case-sensitivity mistake.
    [InlineData("ca_ES.UTF-8", false)]
    [InlineData("ca_ES@valencia", false)]
    [InlineData("cs_CZ.UTF-8", false)]
    // ADVERSARIAL - the anchoring mistake, in the Windows naming form.
    [InlineData("Czech_Czech Republic.1250", false)]
    [InlineData("Chinese (Simplified)_China.936", false)]
    public void TheSatisfiedSet_IsOnlyLocalesPostgresLeavesUntranslated(string locale, bool expected)
    {
        var actual = IsSatisfied(Sql(), locale);

        Assert.True(
            actual == expected,
            expected
                ? $"lc_messages = '{locale}' leaves PostgreSQL's messages in English, but the facet reports "
                  + "it UNSATISFIED - so a target that this product can read is being told it cannot be."
                : $"lc_messages = '{locale}' makes PostgreSQL TRANSLATE its own messages, severity label "
                  + "included, but the facet reports it SATISFIED - so every log read on this target finds "
                  + "nothing while the facet says the precondition is met. For pg_deadlocks that is "
                  + "indistinguishable from a server that did not deadlock, which is the #3030 failure "
                  + "shape this facet exists to prevent.");
    }

    /// <summary>
    /// An EMPTY <c>lc_messages</c> is a third state, and it resolves to UNSATISFIED. PostgreSQL then takes
    /// its message language from the server process's own environment, which no SQL read can see — so this
    /// is UNKNOWN, not English. Unsatisfied is the direction the reader already takes for a NULL
    /// (<c>DarlingPgPlanCaptureReadinessReader</c>: claiming readiness we cannot prove is the failure that
    /// matters), and the detail arm carries the difference so the row does not overclaim the other way
    /// either — the <c>extension_available</c> convention, where a negative is inconclusive and says so.
    /// </summary>
    [Fact]
    public void AnEmptyLocale_IsUnsatisfied_ButItsDetailSaysUnknownRatherThanTranslated()
    {
        var sql = Sql();

        Assert.False(
            IsSatisfied(sql, string.Empty),
            "an empty lc_messages reports SATISFIED. The server takes its message language from its own "
            + "environment there, which no query can see, so this is a precondition that cannot be proven "
            + "and must not read as met.");

        /* And the is_satisfied COLUMN is that predicate and nothing else. The check above evaluates the
           extracted patterns, so on its own it cannot see the facet's verdict being widened downstream -
           `p.english_messages OR p.locale_unset` would leave every pattern untouched and turn unknown into
           satisfied, which is the precise inversion this facet exists to prevent. */
        var branchStart = sql.IndexOf("'message_locale'::text", StringComparison.Ordinal);
        var satisfiedAt = sql.IndexOf("p.english_messages", branchStart, StringComparison.Ordinal);
        var afterSatisfied = satisfiedAt + "p.english_messages".Length;
        var verdictLine = sql[satisfiedAt..sql.IndexOf("CASE", afterSatisfied, StringComparison.Ordinal)];

        Assert.True(
            verdictLine.Trim() == "p.english_messages,",
            "the message_locale verdict is not the derived predicate alone - it reads "
            + $"'{verdictLine.Trim()}'. Anything ORed or ANDed on here changes what SATISFIED means without "
            + "touching the predicate the rest of this class checks.");

        /* Its own flag, so it gets its own arm rather than being folded into the translated case. */
        Assert.Contains("AS locale_unset", sql, StringComparison.Ordinal);
        Assert.Contains("WHEN p.locale_unset", sql, StringComparison.Ordinal);

        /* Anchored on the arm's own opening text rather than on a newline: the query is a verbatim string,
           so its line endings are the source file's CRLF on every platform and Environment.NewLine would
           disagree with them on the Linux build. */
        var branch = sql[sql.IndexOf("'message_locale'::text", StringComparison.Ordinal)..];
        var unsetArm = branch[branch.IndexOf("THEN 'lc_messages is EMPTY", StringComparison.Ordinal)..];
        unsetArm = unsetArm[..unsetArm.IndexOf("WHEN p.english_messages", StringComparison.Ordinal)];

        /* The distinction a reader acts on: unknown, not wrong. */
        Assert.Contains("UNKNOWN", unsetArm, StringComparison.Ordinal);
        Assert.DoesNotContain("TRANSLATES", unsetArm, StringComparison.Ordinal);

        /* And it must still say the empty result means nothing, or "unknown" reads as "probably fine". */
        Assert.Contains("unknown meaning", unsetArm, StringComparison.Ordinal);
    }


}
