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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The Long-Running Query alert's opt-out knob (#3653): sessions matching <see cref="ProgramNamePrefixes"/> or
/// <see cref="Logins"/> are not read, counted, fingerprinted or rendered, unlike a mute rule.
/// <list type="bullet">
/// <item><description>Default-excluded: SQL Agent job-step programs by prefix, and <c>NT AUTHORITY\SYSTEM</c> and
/// <c>NETWORK SERVICE</c> logins. Admin and named logins are not: real long-runners arrive under them.</description></item>
/// </list>
/// <para>Defaults apply only when the settings key is absent. A present but empty list stays cleared.</para>
/// <para>Programs match by literal prefix, logins exactly, both case-insensitive. Empty entries are dropped, since an
/// empty prefix matches everything. Null or empty session values match nothing.</para>
/// <para>Applied in the read before the row cap, as is <c>excludedDatabases</c> (#3742), or the excluded sessions,
/// longest by construction, would fill the cap and hide real ones. The PostgreSQL-target read applies its list after
/// its cap (#3743). <see cref="BuildSqlPredicates(string, string, int)"/> is shared by both stores and
/// <see cref="Classify"/> is the C# form.</para>
/// <para>Counts are sessions, and one matching both arms counts under the program prefix.</para>
/// </summary>
/// <param name="ProgramNamePrefixes">Normalised <c>program_name</c> prefixes (see <see cref="Normalize"/>).</param>
/// <param name="Logins">Normalised exact <c>login_name</c> values.</param>
public sealed record LongRunningQueryExclusions(IReadOnlyList<string> ProgramNamePrefixes, IReadOnlyList<string> Logins)
{
    /// <summary>The seeded program-name prefix: SQL Agent T-SQL job steps (class 1 of the production read).
    /// The full value is <c>SQLAgent - TSQL JobStep (Job 0x… : Step N)</c>, which is why this is a prefix.</summary>
    public const string DefaultProgramNamePrefix = "SQLAgent - TSQL JobStep";

    /// <summary>The seeded logins (class 2 of the production read): the two Windows service principals that carry
    /// the permanent multi-day background population. Exact matches, case-insensitive.</summary>
    public const string DefaultLoginSystem = @"NT AUTHORITY\SYSTEM";

    /// <inheritdoc cref="DefaultLoginSystem"/>
    public const string DefaultLoginNetworkService = @"NT AUTHORITY\NETWORK SERVICE";

    /// <summary>The seeded <see cref="ProgramNamePrefixes"/> — what an install that has never set the knob evaluates with.</summary>
    public static readonly IReadOnlyList<string> DefaultProgramNamePrefixes = new[] { DefaultProgramNamePrefix };

    /// <summary>The seeded <see cref="Logins"/> — what an install that has never set the knob evaluates with.</summary>
    public static readonly IReadOnlyList<string> DefaultLogins = new[] { DefaultLoginSystem, DefaultLoginNetworkService };

    /// <summary>The knob as seeded: both default lists. What both SKUs evaluate with until an operator changes it.</summary>
    public static readonly LongRunningQueryExclusions Defaults = new(DefaultProgramNamePrefixes, DefaultLogins);

    /// <summary>The empty knob — every session is evaluated. What every pre-#3653 caller and the High CPU
    /// card's maintenance probe pass: the probe wants exactly the population an operator would exclude here.</summary>
    public static readonly LongRunningQueryExclusions None = new(Array.Empty<string>(), Array.Empty<string>());

    /// <summary>True when neither list has an entry, so the read can skip the predicate entirely and stay
    /// byte-identical to its pre-knob shape, and the card can omit the knob item.</summary>
    public bool IsEmpty => ProgramNamePrefixes.Count == 0 && Logins.Count == 0;

    /// <summary>Builds the knob from raw settings values, normalising both lists.</summary>
    public static LongRunningQueryExclusions From(IEnumerable<string>? programNamePrefixes, IEnumerable<string>? logins) =>
        new(Normalize(programNamePrefixes), Normalize(logins));

    /// <summary>Most entries one list takes from a write that arrives as a whole.</summary>
    public const int MaxEntries = 256;

    /// <summary>The refusal text for a write that arrives as a whole (the MCP and web writes), or null when the list is
    /// acceptable. Each entry becomes a condition of the alert's read, so the list is bounded as the other exclusion lists are.</summary>
    public static string? Refusal(IEnumerable<string>? raw, string field) =>
        raw is not null && raw.Skip(MaxEntries).Any() ? $"'{field}' holds more than {MaxEntries} entries." : null;

    /// <summary>
    /// Trims, drops blanks and de-duplicates case-insensitively, keeping first-seen order, as <c>excludedDatabases</c> gets
    /// on its way into the store, so <c>"HammerDB, hammerdb , "</c> typed in a Settings window and a JSON array through MCP
    /// mean the same. A blank is dropped because an empty prefix would match every program.
    /// </summary>
    public static IReadOnlyList<string> Normalize(IEnumerable<string>? raw)
    {
        if (raw is null)
        {
            return Array.Empty<string>();
        }

        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var result = new List<string>();
        foreach (var entry in raw)
        {
            var trimmed = entry?.Trim() ?? "";
            if (trimmed.Length == 0)
            {
                continue;
            }

            if (seen.Add(trimmed))
            {
                result.Add(trimmed);
            }
        }

        return result;
    }

    /// <summary>The program arm's rule in C#: <paramref name="value"/> starts with any prefix, case-insensitively.
    /// Null/empty values match nothing.</summary>
    public static bool MatchesPrefix(string? value, IReadOnlyList<string> prefixes)
    {
        if (string.IsNullOrEmpty(value) || prefixes.Count == 0)
        {
            return false;
        }

        foreach (var prefix in prefixes)
        {
            if (prefix.Length > 0 && value.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The login arm's rule in C#: <paramref name="value"/> equals any entry, case-insensitively.
    /// Null/empty values match nothing.</summary>
    public static bool MatchesExact(string? value, IReadOnlyList<string> values)
    {
        if (string.IsNullOrEmpty(value) || values.Count == 0)
        {
            return false;
        }

        foreach (var candidate in values)
        {
            if (string.Equals(value, candidate, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Which arm removes a session, if any: the C# spelling of the read's two flags with the counts-once rule. A session
    /// matching both arms is <see cref="LongRunningQueryExclusionArm.ProgramPrefix"/>, never
    /// <see cref="LongRunningQueryExclusionArm.Login"/>, so fakes and in-memory hosts get counts that sum as the SQL's do.
    /// </summary>
    public LongRunningQueryExclusionArm Classify(string? programName, string? loginName)
    {
        if (MatchesPrefix(programName, ProgramNamePrefixes))
        {
            return LongRunningQueryExclusionArm.ProgramPrefix;
        }

        return MatchesExact(loginName, Logins) ? LongRunningQueryExclusionArm.Login : LongRunningQueryExclusionArm.None;
    }

    /// <summary>True when the session is excluded by EITHER arm.</summary>
    public bool Excludes(string? programName, string? loginName) =>
        Classify(programName, loginName) != LongRunningQueryExclusionArm.None;

    /// <summary>
    /// A prefix as a <c>LIKE</c> operand for <c>ESCAPE '\'</c>: the literal with <c>\</c>, <c>%</c> and <c>_</c> escaped
    /// (backslash first, or the escapes' own backslashes get escaped again), then the trailing <c>%</c> of the prefix rule.
    /// The <c>%</c> is appended here, never by an operator.
    /// </summary>
    public static string ToPrefixLikeOperand(string prefix) => EscapeLike(prefix) + "%";

    /// <summary>An exact value as a <c>LIKE</c> operand for <c>ESCAPE '\'</c>: the literal, escaped, with no
    /// wildcard — <c>LIKE</c> is used only so the match is case-insensitive (<c>ILIKE</c>) on both stores.</summary>
    public static string ToExactLikeOperand(string value) => EscapeLike(value);

    /// <summary>A database entry as a <c>LIKE</c> operand for <c>ESCAPE ''</c> (#9050): an exact name as
    /// <see cref="ToExactLikeOperand"/> writes it, and an entry holding <c>*</c> with each <c>*</c> as <c>%</c> and
    /// every other character literal, the rule <see cref="DatabaseNamePattern"/> matches in C#. <c>[</c> is not
    /// escaped: neither PostgreSQL's nor DuckDB's LIKE reads it as a class, and DuckDB refuses an escape before a
    /// character that is not special.</summary>
    public static string ToDatabaseLikeOperand(string entry) =>
        DatabaseNamePattern.ToLikePattern(entry, escapeBracket: false);

    private static string EscapeLike(string literal) =>
        literal
            .Replace("\\", "\\\\", StringComparison.Ordinal)
            .Replace("%", "\\%", StringComparison.Ordinal)
            .Replace("_", "\\_", StringComparison.Ordinal);

    /// <summary>
    /// The two arms as SQL over the two columns, operands bound from <paramref name="firstParameterOrdinal"/> (programs,
    /// then logins). Same text on DuckDB and PostgreSQL. An empty arm is <c>FALSE</c>.
    /// <para>Callers filter on <c>NOT (program OR login)</c> and count login <c>AND NOT</c> program.
    /// <c>COALESCE(col, '')</c> keeps NULL from making the OR unknown.</para>
    /// </summary>
    /// <param name="programNameColumn">The SQL expression for <c>program_name</c>.</param>
    /// <param name="loginNameColumn">The SQL expression for <c>login_name</c>.</param>
    /// <param name="firstParameterOrdinal">The <c>$n</c> the first operand binds as.</param>
    public LongRunningQueryExclusionSql BuildSqlPredicates(string programNameColumn, string loginNameColumn, int firstParameterOrdinal) =>
        BuildSqlPredicates(programNameColumn, loginNameColumn, databaseNameColumn: null, excludedDatabases: null, firstParameterOrdinal);

    /// <summary>
    /// <see cref="BuildSqlPredicates(string, string, int)"/> plus the <c>excludedDatabases</c> arm
    /// <see cref="LongRunningQueryExclusionSql.DatabasePredicate"/> (#3742), case-insensitive. Database operands bind after
    /// logins so no ordinal moves (#3736). An entry holding <c>*</c> is a pattern (<see cref="ToDatabaseLikeOperand"/>,
    /// #9050), others exact (<see cref="ToExactLikeOperand"/>).
    /// <para>A row with no database name is kept, which is why the list is normalised: a blank entry would match it.</para>
    /// <para>Count order is program, login, then database, so the three counts sum to the sessions removed.</para>
    /// </summary>
    /// <param name="programNameColumn">The SQL expression for <c>program_name</c>.</param>
    /// <param name="loginNameColumn">The SQL expression for <c>login_name</c>.</param>
    /// <param name="databaseNameColumn">The SQL expression for <c>database_name</c>, or null for no database arm.</param>
    /// <param name="excludedDatabases">The shared setting, raw, normalised here. Null or empty gives <c>FALSE</c>.</param>
    /// <param name="firstParameterOrdinal">The <c>$n</c> the first operand binds as, in program, login, database order.</param>
    public LongRunningQueryExclusionSql BuildSqlPredicates(
        string programNameColumn, string loginNameColumn, string? databaseNameColumn,
        IReadOnlyList<string>? excludedDatabases, int firstParameterOrdinal)
    {
        var operands = new List<string>();
        var ordinal = firstParameterOrdinal;

        var programTerms = new List<string>();
        foreach (var prefix in ProgramNamePrefixes)
        {
            programTerms.Add($"COALESCE({programNameColumn}, '') ILIKE ${ordinal++} ESCAPE '\\'");
            operands.Add(ToPrefixLikeOperand(prefix));
        }

        var loginTerms = new List<string>();
        foreach (var login in Logins)
        {
            loginTerms.Add($"COALESCE({loginNameColumn}, '') ILIKE ${ordinal++} ESCAPE '\\'");
            operands.Add(ToExactLikeOperand(login));
        }

        var databaseTerms = new List<string>();
        if (databaseNameColumn is not null)
        {
            foreach (var database in Normalize(excludedDatabases))
            {
                /* An entry made only of * is ignored everywhere else (#9050); here it would be LIKE '%'. */
                if (DatabaseNamePattern.IsMatchAll(database))
                {
                    continue;
                }

                databaseTerms.Add($"COALESCE({databaseNameColumn}, '') ILIKE ${ordinal++} ESCAPE '\\'");
                operands.Add(ToDatabaseLikeOperand(database));
            }
        }

        return new LongRunningQueryExclusionSql(
            programTerms.Count == 0 ? "FALSE" : "(" + string.Join(" OR ", programTerms) + ")",
            loginTerms.Count == 0 ? "FALSE" : "(" + string.Join(" OR ", loginTerms) + ")",
            databaseTerms.Count == 0 ? "FALSE" : "(" + string.Join(" OR ", databaseTerms) + ")",
            operands);
    }
}

/// <summary>Which arm of the <see cref="LongRunningQueryExclusions"/> knob removed a session — see
/// <see cref="LongRunningQueryExclusions.Classify"/> for the counts-once rule.</summary>
public enum LongRunningQueryExclusionArm
{
    /// <summary>Neither arm: the session is evaluated.</summary>
    None,

    /// <summary>The <c>program_name</c> prefix arm — also the answer when both arms match.</summary>
    ProgramPrefix,

    /// <summary>The exact <c>login_name</c> arm, and the program arm did not match.</summary>
    Login
}

/// <summary>
/// The knob arms and the <c>excludedDatabases</c> list (#3742) as SQL, with operands in program, login, database order.
/// An arm with no entries is <c>FALSE</c>.
/// </summary>
/// <param name="ProgramPrefixPredicate">True when <c>program_name</c> starts with a configured prefix.</param>
/// <param name="LoginPredicate">True when <c>login_name</c> equals a configured login.</param>
/// <param name="DatabasePredicate">True when <c>database_name</c> equals an excluded database or matches a
/// <c>*</c> pattern (#9050), case-insensitively. No database name never matches.</param>
/// <param name="Operands">The <c>LIKE</c> operands, in <c>$n</c> order.</param>
public sealed record LongRunningQueryExclusionSql(string ProgramPrefixPredicate, string LoginPredicate, string DatabasePredicate, IReadOnlyList<string> Operands);

/// <summary>
/// What the Long-Running Query read returns (#3653): the evaluated sessions and how many were removed ahead of the row
/// cap, where the engine cannot see them. <see cref="ExcludedByDatabase"/> (#3742) counts only sessions neither knob arm
/// had, and <see cref="ExcludedCount"/> stays the knob's two arms.
/// </summary>
/// <param name="Sessions">Evaluated sessions, longest first, capped.</param>
/// <param name="ExcludedByProgramPrefix">Distinct sessions removed by prefix, including ones also matching a login.</param>
/// <param name="ExcludedByLogin">Distinct sessions removed by login only.</param>
/// <param name="ExcludedByDatabase">Distinct sessions removed by the database list only. Zero on the
/// PostgreSQL-target read (#3743).</param>
public sealed record LongRunningQueryReadResult(List<LongRunningQueryInfo> Sessions, int ExcludedByProgramPrefix, int ExcludedByLogin, int ExcludedByDatabase)
{
    /// <summary>Sessions removed by either KNOB arm — the two knob counts' sum, exact because a session is counted
    /// under one arm only. Does NOT include <see cref="ExcludedByDatabase"/>: that is a different setting's
    /// receipt (see the type summary).</summary>
    public int ExcludedCount => ExcludedByProgramPrefix + ExcludedByLogin;

    /// <summary>No sessions, nothing excluded — the shape every pre-knob empty read had.</summary>
    public static LongRunningQueryReadResult Empty => new(new List<LongRunningQueryInfo>(), 0, 0, 0);
}
