/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The gate of the estimated-plan collector (#12361): which stored statement texts reach <c>EXPLAIN (GENERIC_PLAN)</c>. A text that fails it is counted and
/// never sent, because the text is from the target's own <c>pg_stat_statements</c> and EXPLAIN without ANALYZE is what keeps it from running.
/// </summary>
public class PgGenericPlanGateTests
{
    private const int DefaultQuerySize = 1024;

    [Theory]
    [InlineData("SELECT 1")]
    [InlineData("select * from t where a = $1")]
    [InlineData("INSERT INTO t VALUES ($1)")]
    [InlineData("UPDATE t SET a = $1")]
    [InlineData("DELETE FROM t WHERE a = $1")]
    [InlineData("MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE")]
    [InlineData("WITH x AS (SELECT 1) SELECT * FROM x")]
    [InlineData("  \n\t SELECT 1;")]
    [InlineData("/* app */ SELECT 1")]
    [InlineData("-- app\nSELECT 1")]
    [InlineData("/* a /* nested */ still comment */ -- x\n  update t set a = 1")]
    public void A_statement_that_is_one_of_the_six_kinds_runs(string text) =>
        Assert.Equal(PgGenericPlanVerdict.Run, PgGenericPlanGate.Classify(text, DefaultQuerySize));

    [Theory]
    [InlineData("CREATE TABLE t (a int)")]
    [InlineData("ALTER TABLE t ADD COLUMN b int")]
    [InlineData("DROP TABLE t")]
    [InlineData("VACUUM t")]
    [InlineData("COPY t TO STDOUT")]
    [InlineData("SET search_path = x")]
    [InlineData("SHOW all")]
    [InlineData("CALL p()")]
    [InlineData("EXPLAIN SELECT 1")]
    [InlineData("(SELECT 1) UNION (SELECT 2)")]
    [InlineData("/* SELECT */ TRUNCATE t")]
    [InlineData("-- SELECT\nDROP TABLE t")]
    [InlineData("SELECTED 1")]
    [InlineData("")]
    [InlineData("   ")]
    public void A_utility_or_empty_text_is_not_explained(string text) =>
        Assert.Equal(PgGenericPlanVerdict.NotExplainable, PgGenericPlanGate.Classify(text, DefaultQuerySize));

    [Fact]
    public void A_text_as_long_as_the_setting_allows_was_cut_short()
    {
        var atLimit = "SELECT " + new string('a', DefaultQuerySize - 1 - "SELECT ".Length);
        var below = "SELECT " + new string('a', DefaultQuerySize - 2 - "SELECT ".Length);

        Assert.Equal(PgGenericPlanVerdict.Truncated, PgGenericPlanGate.Classify(atLimit, DefaultQuerySize));
        Assert.Equal(PgGenericPlanVerdict.Run, PgGenericPlanGate.Classify(below, DefaultQuerySize));
    }

    [Fact]
    public void Truncation_counts_bytes_not_characters()
    {
        // 600 two-byte characters are 1,200 bytes: over a 1,024 byte setting although only about 600 characters long.
        var text = "SELECT '" + new string('\u00e9', 600) + "'";

        Assert.Equal(PgGenericPlanVerdict.Truncated, PgGenericPlanGate.Classify(text, DefaultQuerySize));
        Assert.Equal(PgGenericPlanVerdict.Run, PgGenericPlanGate.Classify(text, 4096));
    }

    [Theory]
    [InlineData("SELECT 1; DROP TABLE t")]
    [InlineData("SELECT 1;SELECT 2")]
    [InlineData("WITH x AS (SELECT 1) SELECT 1; DELETE FROM t")]
    public void A_text_with_a_second_statement_is_not_sent(string text) =>
        Assert.Equal(PgGenericPlanVerdict.MultipleStatements, PgGenericPlanGate.Classify(text, DefaultQuerySize));

    [Fact]
    public void The_command_never_analyzes()
    {
        var command = PgGenericPlanGate.ExplainCommand("SELECT 1");

        Assert.Equal("EXPLAIN (GENERIC_PLAN, FORMAT JSON) SELECT 1", command);
        Assert.DoesNotContain("ANALYZE", command, System.StringComparison.OrdinalIgnoreCase);
    }
}
