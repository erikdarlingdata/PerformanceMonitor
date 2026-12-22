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
/// The Long-Running Query alert's opt-out (#3653): sessions matching a program-name prefix or exact login are not
/// evaluated. Mute rules instead silence a fire already decided.
/// <para>Defaults are SQL Agent job steps (a prefix, since the name embeds job id and step) and the SYSTEM and
/// NETWORK SERVICE logins. The application's admin login and named humans are never default-excluded. Defaults
/// apply only when the key is absent: a present empty list excludes nothing.</para>
/// <para>Match is case-insensitive: programs by literal prefix (no wildcards), logins exactly, so <c>svc</c> cannot
/// swallow <c>svc_owner</c>. Empty entries are dropped.</para>
/// <para>Applied in the read before the row cap, on both SKUs (also <c>excludedDatabases</c> on the SQL Server
/// reads, #3742): excluded sessions are the longest running and would fill the cap. The PostgreSQL-target read
/// still applies it after (#3743). <see cref="Classify"/> is the same rule in C#. A session matching both arms
/// counts once, under the program prefix.</para>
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
    /// The program and login arms as SQL, with positional operands numbered from
    /// <paramref name="firstParameterOrdinal"/>. One text serves DuckDB and PostgreSQL. An empty arm is <c>FALSE</c>.
    /// Login is counted <c>AND NOT</c> program, and <c>COALESCE</c> keeps a NULL column from making the OR unknown.
    /// </summary>
    /// <param name="programNameColumn">The SQL expression for <c>program_name</c>, e.g. <c>r.program_name</c>.</param>
    /// <param name="loginNameColumn">The SQL expression for <c>login_name</c>.</param>
    /// <param name="firstParameterOrdinal">The <c>$n</c> the first operand binds as; operands are returned in binding order.</param>
    public LongRunningQueryExclusionSql BuildSqlPredicates(string programNameColumn, string loginNameColumn, int firstParameterOrdinal) =>
        BuildSqlPredicates(programNameColumn, loginNameColumn, databaseNameColumn: null, excludedDatabases: null, firstParameterOrdinal);

    /// <summary>
    /// The three arms including <c>excludedDatabases</c> (#3742). Database operands bind after the logins, so no
    /// existing ordinal moves (#3736). An entry holding <c>*</c> is a pattern (#9050), else exact and case-insensitive.
    /// A row with no database name is kept, so blank entries are normalised away. The database count excludes rows the
    /// program or login arm already removed.
    /// </summary>
    /// <param name="programNameColumn">The SQL expression for <c>program_name</c>, e.g. <c>r.program_name</c>.</param>
    /// <param name="loginNameColumn">The SQL expression for <c>login_name</c>.</param>
    /// <param name="databaseNameColumn">The SQL expression for <c>database_name</c>. Null means no database arm and
    /// <paramref name="excludedDatabases"/> is ignored.</param>
    /// <param name="excludedDatabases">The raw <c>excludedDatabases</c> setting. Null or empty spells the arm
    /// <c>FALSE</c>.</param>
    /// <param name="firstParameterOrdinal">The <c>$n</c> the first operand binds as. Order: program prefixes, logins,
    /// databases.</param>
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
/// The exclusion arms as SQL booleans (<c>FALSE</c> when empty) with operands in binding order, from
/// <see cref="LongRunningQueryExclusions.BuildSqlPredicates(string, string, string, IReadOnlyList{string}, int)"/>.
/// </summary>
/// <param name="ProgramPrefixPredicate">True for a row whose <c>program_name</c> starts with any configured prefix.</param>
/// <param name="LoginPredicate">True for a row whose <c>login_name</c> equals any configured login.</param>
/// <param name="DatabasePredicate">True for a row whose <c>database_name</c> equals an excluded database or matches a
/// pattern (#9050), case-insensitively. No database name never matches.</param>
/// <param name="Operands">The <c>LIKE</c> operands, in <c>$n</c> order.</param>
public sealed record LongRunningQueryExclusionSql(string ProgramPrefixPredicate, string LoginPredicate, string DatabasePredicate, IReadOnlyList<string> Operands);

/// <summary>
/// The sessions the alert evaluates and how many each arm removed before the row cap (#3653, #3742). Counts come
/// from the read since the engine cannot see removed rows. The three sum to the total removed.
/// </summary>
/// <param name="Sessions">The evaluated sessions, longest elapsed first, capped at the configured maximum.</param>
/// <param name="ExcludedByProgramPrefix">Distinct sessions removed by a program prefix, including ones that also
/// matched a login.</param>
/// <param name="ExcludedByLogin">Distinct sessions removed by login that matched no prefix.</param>
/// <param name="ExcludedByDatabase">Distinct sessions removed only by <c>excludedDatabases</c> (#3742). Zero for a
/// read with no database arm (#3743).</param>
public sealed record LongRunningQueryReadResult(List<LongRunningQueryInfo> Sessions, int ExcludedByProgramPrefix, int ExcludedByLogin, int ExcludedByDatabase)
{
    /// <summary>Sessions removed by either KNOB arm — the two knob counts' sum, exact because a session is counted
    /// under one arm only. Does NOT include <see cref="ExcludedByDatabase"/>: that is a different setting's
    /// receipt (see the type summary).</summary>
    public int ExcludedCount => ExcludedByProgramPrefix + ExcludedByLogin;

    /// <summary>No sessions, nothing excluded — the shape every pre-knob empty read had.</summary>
    public static LongRunningQueryReadResult Empty => new(new List<LongRunningQueryInfo>(), 0, 0, 0);
}
