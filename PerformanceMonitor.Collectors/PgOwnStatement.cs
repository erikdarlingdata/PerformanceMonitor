/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The marker that tells the service's own statements from the application's in <c>pg_stat_statements</c> (#7567).
///
/// <para>Own-ness is per entry, not per queryid: an entry is <c>(userid, dbid, queryid, toplevel)</c> and keeps the
/// first call's text. The hourly text fetch (<c>PgStatementText</c>) finds entries ending with <see cref="Marker"/>,
/// stored as <c>{"u": user_id, "d": database_id}</c> pairs (<c>pg_statement_text.own_entries</c>, an object because
/// array containment ignores order). Not <c>userid</c> alone: that would hide application statements under a shared
/// login.</para>
///
/// <para>The marker trails, before the semicolon, because <c>pg_stat_statements</c> cuts a leading comment.</para>
///
/// <para>Unmarked older entries (#7681) keep their <c>queryid</c>, so the fetch also counts the fetching login's
/// unmarked entries whose shape (<see cref="PgStatementShape"/>) matches a statement sent through <see cref="Mark"/>
/// or <see cref="MarkBatch"/>, one statement at a time.</para>
///
/// <para>Limits. With a shared login, a statement the service ran first after a <c>pg_stat_statements_reset()</c>
/// carries the marker, so the application's calls are left out of Analysis. The shape match has the same limit, and
/// below PostgreSQL 18 a different-length <c>IN</c> list is a separate entry. A statement shows until its text is
/// read. <see cref="RegisterKnown"/> registers known shapes at startup, target-dependent texts on first send. The
/// store keeps a learned pair while the entry stays unmarked. Anything not known to be the service's is shown.</para>
/// </summary>
public static class PgOwnStatement
{
    /// <summary>The marker comment. One constant, used by every statement the PostgreSQL collectors send.</summary>
    public const string Marker = "/* PerformanceMonitor Darling */";

    /// <summary>
    /// The shapes (<see cref="PgStatementShape.Key"/>) of the statements this process has marked (#7681), so a
    /// statement whose literals change per call is one key. The cap bounds a statement built with a variable
    /// number of fragments (a VALUES list per batch size).
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte> ServiceShapes = new(StringComparer.Ordinal);

    private const int MaxServiceShapes = 4096;

    /// <summary>
    /// The texts already registered, so a statement sent on every collector pass is tokenized once, not on every
    /// <see cref="Mark"/> (#7681). Same cap pattern as the shapes.
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte> RegisteredTexts = new(StringComparer.Ordinal);

    private const int MaxRegisteredTexts = 1024;

    /// <summary>
    /// Registers the shape of each statement in <paramref name="statementWithoutMarker"/>, split at its semicolons,
    /// because <c>pg_stat_statements</c> stores each statement of a multi-statement string on its own.
    /// </summary>
    private static void Register(string statementWithoutMarker)
    {
        if (RegisteredTexts.ContainsKey(statementWithoutMarker))
        {
            return;
        }

        foreach (var key in PgStatementShape.Keys(statementWithoutMarker))
        {
            if (!ServiceShapes.ContainsKey(key) && ServiceShapes.Count < MaxServiceShapes)
            {
                ServiceShapes.TryAdd(key, 0);
            }
        }

        if (RegisteredTexts.Count < MaxRegisteredTexts)
        {
            RegisteredTexts.TryAdd(statementWithoutMarker, 0);
        }
    }

    /// <summary>
    /// Registers the shape of a statement the service sends, at startup (#7681). The first hourly text fetch rides the
    /// first statement-statistics run, so a statement of a collector that has not run yet (a daily one) is otherwise
    /// unknown to it. Takes the text without the marker.
    /// </summary>
    public static void RegisterKnown(string statementWithoutMarker)
    {
        ArgumentNullException.ThrowIfNull(statementWithoutMarker);
        var body = statementWithoutMarker.TrimEnd();
        if (body.EndsWith(';'))
        {
            body = body[..^1].TrimEnd();
        }

        Register(body);
    }

    /// <summary>
    /// Whether every statement of <paramref name="statements"/> (one or several, as a collector sends them) has a registered shape.
    /// A multi-statement text is stored by <c>pg_stat_statements</c> one statement at a time, so it is checked that way.
    /// </summary>
    internal static bool IsRegistered(string statements)
    {
        var keys = PgStatementShape.Keys(statements);
        return keys.Count > 0 && keys.TrueForAll(key => ServiceShapes.ContainsKey(key));
    }

    /// <summary>Empties the registered shapes, as a service restart does. For tests.</summary>
    internal static void ResetRegistryForTests()
    {
        ServiceShapes.Clear();
        RegisteredTexts.Clear();
    }

    /// <summary>
    /// Whether <paramref name="storedText"/>, the text <c>pg_stat_statements</c> stored for an entry, has the shape of a statement
    /// this process has marked (#7681). How the fetch recognizes an entry the OLD, unmarked statement created.
    /// </summary>
    public static bool IsServiceStatementText(string? storedText) =>
        !string.IsNullOrWhiteSpace(storedText) && ServiceShapes.ContainsKey(PgStatementShape.Key(storedText));

    /// <summary>
    /// A SQL predicate, true when the <c>pg_statement_stats</c> row is NOT one of the service's own entries: its
    /// <c>(user_id, database_id)</c> is not in the <c>own_entries</c> list stored for its queryid. A row with no stored
    /// text or no own entries counts as not ours. Splice it into a <c>WHERE</c> over an unaliased <c>pg_statement_stats</c>.
    /// </summary>
    public const string NotOwnOnStats =
        "NOT EXISTS (SELECT 1 FROM pg_statement_text AS own WHERE own.server_id = pg_statement_stats.server_id "
        + "AND own.queryid = pg_statement_stats.queryid AND jsonb_contains(own.own_entries, "
        + "jsonb_build_array(jsonb_build_object('u', pg_statement_stats.user_id, 'd', pg_statement_stats.database_id))))";

    /// <summary>
    /// A SQL boolean expression, true when the statement text <paramref name="textExpression"/> carries the marker.
    /// Used by the text fetch, on the monitored server, to find the service's own entries.
    /// </summary>
    public static string IsOwnSql(string textExpression)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(textExpression);
        return "coalesce(right(" + textExpression + ", " + Marker.Length.ToString(System.Globalization.CultureInfo.InvariantCulture)
            + ") = '" + Marker + "', false)";
    }

    /// <summary>Whether stored statement text carries the marker.</summary>
    public static bool IsOwn(string? statementText) =>
        statementText != null && statementText.EndsWith(Marker, StringComparison.Ordinal);

    /// <summary>The characters that may follow the marker in Performance Insights' tokenized text (#12293): space, tab, carriage return, line feed and form feed. <see cref="TrailingWhiteSpaceSql"/> is the same set.</summary>
    private static readonly char[] TrailingWhiteSpace = [' ', '\t', '\r', '\n', '\f'];

    /// <summary>The set of <see cref="TrailingWhiteSpace"/> as a PostgreSQL escape string literal.</summary>
    public const string TrailingWhiteSpaceSql = @"E' \t\r\n\f'";

    /// <summary>Whether tokenized statement text is one of the service's own (#12293): the marker ends it once trailing white space is cut. Null text is not.</summary>
    public static bool IsOwnTrimmed(string? statementText) =>
        statementText != null && statementText.TrimEnd(TrailingWhiteSpace).EndsWith(Marker, StringComparison.Ordinal);

    /// <summary>The SQL twin of <see cref="IsOwnTrimmed"/> over <paramref name="textExpression"/>: true only when the text is not NULL and its marker ends it after the same trailing white space.</summary>
    public static string IsOwnTrimmedSql(string textExpression)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(textExpression);
        return IsOwnSql("rtrim(" + textExpression + ", " + TrailingWhiteSpaceSql + ")");
    }

    /// <summary>
    /// Marks <paramref name="sql"/>: the marker goes on its own line after the last token, before a trailing
    /// semicolon. Idempotent, so a batch whose builder marked each statement is left as built.
    /// </summary>
    public static string Mark(string sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        var body = sql.TrimEnd();
        var semicolon = body.EndsWith(';');
        if (semicolon)
        {
            body = body[..^1].TrimEnd();
        }

        if (body.EndsWith(Marker, StringComparison.Ordinal))
        {
            Register(body[..^Marker.Length]);
            return sql;
        }

        Register(body);
        return body + "\n" + Marker + (semicolon ? ";" : string.Empty);
    }

    /// <summary>
    /// Marks every statement of a batch: each fragment is marked on its own, then joined with newlines. The caller
    /// passes the statements without their semicolons.
    /// </summary>
    public static string MarkBatch(System.Collections.Generic.IEnumerable<string> statements)
    {
        ArgumentNullException.ThrowIfNull(statements);
        var sb = new System.Text.StringBuilder();
        foreach (var statement in statements)
        {
            sb.Append(Mark(statement.TrimEnd().TrimEnd(';') + ";")).Append('\n');
        }

        return sb.ToString().TrimEnd('\n');
    }
}
