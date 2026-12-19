/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The log tail's pick of the current file when two files carry the same modification instant (#4719).
///
/// <para><c>pg_ls_logdir()</c>'s <c>modification</c> is a stat mtime in whole seconds. A rotation by size or by
/// age puts the outgoing file's last write and the incoming file's first write in the same second, so the two
/// files tie, and <c>ORDER BY modification DESC LIMIT 1</c> alone may return the OUTGOING one. The tail then
/// treats the old file as current, reads nothing new, and stays there until the new file's mtime moves to a
/// later second. Measured in CI: the resume marker named the older file
/// (<c>postgresql-..._060231.log</c>) while the awaited line was in the newer one, and 54 attempts over 30 s
/// found 0 rows. All six <c>newest</c> CTEs — the stderr, csvlog and jsonlog routes, each with a text-read
/// and a binary-read constant — now order by <c>modification DESC, name DESC</c>.</para>
///
/// <para>#12102 puts the server's own answer (<c>pg_current_logfile</c>) ahead of this order in every variant, so the pin allows that one
/// leading term and still holds the tiebreak behind it.</para>
///
/// <para>This class is the text pin: it reads each constant's <c>newest</c> CTE and asserts its order. The
/// behaviour pin is <see cref="PgServerLogTailNewestTiebreakLivePostgresTests"/>.</para>
/// </summary>
public sealed class PgServerLogTailNewestTiebreakTests
{
    /// <summary>
    /// The <c>newest</c> CTE as every variant spells it, with the order captured. Whitespace-tolerant so a
    /// re-indented CTE still matches; the order clause itself must match exactly.
    /// </summary>
    internal static readonly Regex NewestCte = new(
        @"newest AS \(\s*SELECT name, size, modification\s+FROM listing\s+ORDER BY (?:\(name IS NOT DISTINCT FROM \(SELECT c\.name FROM cur AS c\)\) DESC, )?(?<order>[^\n]+?)\s+LIMIT 1\s*\)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    internal static string Lf(string sql) => sql.Replace("\r\n", "\n", StringComparison.Ordinal);

    /// <summary>The six variants by constant name, with the suffix of the files each one lists.</summary>
    internal static (string Sql, string Suffix) Variant(string constantName) => constantName switch
    {
        nameof(PgServerLogTail.TailCteSql) => (PgServerLogTail.TailCteSql, "log"),
        nameof(PgServerLogTail.TailCteBinarySql) => (PgServerLogTail.TailCteBinarySql, "log"),
        nameof(PgServerLogTail.TailCsvCteSql) => (PgServerLogTail.TailCsvCteSql, "csv"),
        nameof(PgServerLogTail.TailCsvCteBinarySql) => (PgServerLogTail.TailCsvCteBinarySql, "csv"),
        nameof(PgServerLogTail.TailJsonCteSql) => (PgServerLogTail.TailJsonCteSql, "json"),
        nameof(PgServerLogTail.TailJsonCteBinarySql) => (PgServerLogTail.TailJsonCteBinarySql, "json"),
        _ => throw new ArgumentOutOfRangeException(nameof(constantName)),
    };

    [Theory]
    [InlineData(nameof(PgServerLogTail.TailCteSql))]
    [InlineData(nameof(PgServerLogTail.TailCteBinarySql))]
    [InlineData(nameof(PgServerLogTail.TailCsvCteSql))]
    [InlineData(nameof(PgServerLogTail.TailCsvCteBinarySql))]
    [InlineData(nameof(PgServerLogTail.TailJsonCteSql))]
    [InlineData(nameof(PgServerLogTail.TailJsonCteBinarySql))]
    public void EveryNewestCte_OrdersByModification_ThenByNameDescending(string constantName)
    {
        var sql = Lf(Variant(constantName).Sql);
        var matches = NewestCte.Matches(sql);

        var newest = Assert.Single(matches);
        Assert.Equal("modification DESC, name DESC", newest.Groups["order"].Value);
    }
}
