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
/// The Long-Running Query alert's opt-out knob (#3653): sessions whose <c>program_name</c> starts with an entry of
/// <see cref="ProgramNamePrefixes"/> or whose <c>login_name</c> equals an entry of <see cref="Logins"/> are not
/// evaluated: not read, not counted toward the fire, not fingerprinted, not rendered. A mute rule, by contrast,
/// silences a fire the engine already decided.
/// <para>A knob and not a persistence gate: permanent background requests stay over any duration threshold forever,
/// and which sessions are background is per-estate knowledge, so it is a setting.</para>
/// <para>Defaults by class of long session:</para>
/// <list type="number">
/// <item><description>SQL Agent job-step programs, <c>program_name</c> starting <c>SQLAgent - TSQL JobStep</c> (the rest
/// embeds the job id and step, so only a prefix names the class). Default-excluded by prefix. A job that should still
/// page is #3497's business (the card names the job).</description></item>
/// <item><description><c>NT AUTHORITY\SYSTEM</c> and <c>NT AUTHORITY\NETWORK SERVICE</c> logins: the permanent
/// multi-day background population (CDC-capture shaped). Default-excluded by login, exactly.</description></item>
/// <item><description>The application's admin login: not excluded. Real ad-hoc long-runners arrive under it, so
/// excluding it would blind the alert, and the job-step prefix already removes its job share.</description></item>
/// <item><description>Named humans: never default-excluded, they are what the page is for.</description></item>
/// </list>
/// <para>The seeds are defaults. <see cref="DefaultProgramNamePrefixes"/> and <see cref="DefaultLogins"/> apply to a
/// fresh install and a settings store that never held the key. An operator may add, replace or clear a list, and an
/// empty list excludes nothing on that arm. A key present and empty is a decision, a key absent is not, and each host's
/// settings reader tells them apart, so a cleared knob stays cleared across restarts.</para>
/// <para>Match rule: programs match by prefix, case-insensitively, as the literal prefix with no wildcard grammar (a
/// <c>*</c> is a character, <c>%</c> and <c>_</c> are escaped before <c>LIKE</c>). Logins match exactly,
/// case-insensitively, since a prefix would let <c>svc</c> swallow <c>svc_owner</c>. A null or empty session value
/// matches nothing. An empty entry is dropped on the way in, since an empty prefix would match every program.</para>
/// <para>Applied in the read, before the row cap, on both SKUs, and so is <c>excludedDatabases</c> on the two SQL Server
/// reads (#3742). The read is <c>ORDER BY total_elapsed_time_ms DESC LIMIT maxResults</c>, and the excluded sessions are
/// the longest-running by construction, so a post-read filter would let them fill the cap every sweep and hide the real
/// long-running query. The database list rides in the same CTE as a third flag through the five-argument
/// <see cref="BuildSqlPredicates(string, string, string, IReadOnlyList{string}, int)"/>. The PostgreSQL-target read
/// (<c>DarlingPgSessionStatesReader</c>) still applies its list after its cap (#3743). <see cref="BuildSqlPredicates(string, string, int)"/>
/// is the shared translation to <c>LIKE</c> predicates, so Lite's DuckDB read and Darling's PostgreSQL read agree on what an
/// entry means. <see cref="Classify"/> is the same rule in C# for fakes and hosts that filter rows they hold.</para>
/// <para>Counts: the read reports <c>excluded_by_program_prefix</c> and <c>excluded_by_login</c> in sessions (distinct
/// <c>session_id</c> within the one snapshot, so a MARS session with two request rows is one). A session matching both
/// arms counts once, under the program prefix, so the counts sum to the sessions removed. The card shows both.</para>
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
    /// The two arms as two SQL boolean expressions over the two columns, with operands as positional parameters numbered
    /// from <paramref name="firstParameterOrdinal"/> (program operands first, then logins, in list order). The text is the
    /// same on DuckDB and PostgreSQL, both of which speak <c>ILIKE ... ESCAPE '\'</c>. An arm with no entries is the literal
    /// <c>FALSE</c>, so a read splices both expressions unconditionally.
    /// <para>Each arm is the positive match (<c>col ILIKE $n OR ...</c>), so a caller can filter on <c>NOT (program OR login)</c>
    /// and count on each flag. The login count is taken <c>AND NOT</c> the program one so a session matching both counts once.
    /// <c>COALESCE(col, '')</c> keeps a NULL column from making an OR unknown, and an empty string matches no non-empty operand
    /// (null matches nothing).</para>
    /// </summary>
    /// <param name="programNameColumn">The SQL expression for <c>program_name</c>, e.g. <c>r.program_name</c>.</param>
    /// <param name="loginNameColumn">The SQL expression for <c>login_name</c>.</param>
    /// <param name="firstParameterOrdinal">The <c>$n</c> the first operand binds as; operands are returned in binding order.</param>
    public LongRunningQueryExclusionSql BuildSqlPredicates(string programNameColumn, string loginNameColumn, int firstParameterOrdinal) =>
        BuildSqlPredicates(programNameColumn, loginNameColumn, databaseNameColumn: null, excludedDatabases: null, firstParameterOrdinal);

    /// <summary>
    /// The two knob arms and the shared <c>excludedDatabases</c> list as three SQL boolean expressions (#3742): everything
    /// <see cref="BuildSqlPredicates(string, string, int)"/> returns, plus <see cref="LongRunningQueryExclusionSql.DatabasePredicate"/>,
    /// true for a row whose <c>database_name</c> equals any excluded database, case-insensitively. Database operands bind after
    /// the login operands, so a read already binding the knob's operands gains the database arm by appending and no ordinal
    /// moves (the #3736 trap).
    /// <para>The database list rides this builder because both are applied in the read ahead of the row cap, bind positional
    /// operands into the same <c>candidates</c> CTE, and must mean the same on two stores. One builder returning one operand
    /// list in one binding order stops a read binding the three predicates' operands in two orders. An entry holding <c>*</c>
    /// is a pattern, written by <see cref="ToDatabaseLikeOperand"/> (#9050). Any other entry is exact and case-insensitive,
    /// one <c>COALESCE(col, '') ILIKE $n ESCAPE '\'</c> term each with <see cref="ToExactLikeOperand"/> as the operand. That is
    /// the text both stores already run for the knob, with no array parameter type and no <c>= ANY</c>/<c>list_contains</c>
    /// dialect fork.</para>
    /// <para>A row with no database name is kept: <c>COALESCE(col, '')</c> matches no non-empty operand. The list goes through
    /// <see cref="Normalize"/> so that holds, since a blank entry would bind as <c>''</c> and match exactly those rows.</para>
    /// <para>Counting once, three arms: program prefix first, login <c>AND NOT</c> program, and the database count
    /// <c>excluded_by_database AND NOT (program OR login)</c>. Database is last, so a session the knob would remove anyway
    /// is the knob's, and the three counts sum to the sessions removed. The knob is the more specific instrument and
    /// lists its entries on the card, while <c>excludedDatabases</c> is the shared list the blocking and deadlock arms also
    /// honour.</para>
    /// </summary>
    /// <param name="programNameColumn">The SQL expression for <c>program_name</c>, e.g. <c>r.program_name</c>.</param>
    /// <param name="loginNameColumn">The SQL expression for <c>login_name</c>.</param>
    /// <param name="databaseNameColumn">The SQL expression for <c>database_name</c>; null when the read has no
    /// database arm (the three-argument overload), in which case <paramref name="excludedDatabases"/> is ignored.</param>
    /// <param name="excludedDatabases">The shared <c>excludedDatabases</c> setting, raw; normalised here. Null or
    /// empty spells the arm as the literal <c>FALSE</c>.</param>
    /// <param name="firstParameterOrdinal">The <c>$n</c> the first operand binds as; operands are returned in
    /// binding order: program prefixes, then logins, then databases.</param>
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
/// The two knob arms and the shared <c>excludedDatabases</c> list (#3742) as SQL, from
/// <see cref="LongRunningQueryExclusions.BuildSqlPredicates(string, string, string, IReadOnlyList{string}, int)"/>: each a
/// boolean expression (the literal <c>FALSE</c> for an arm with no entries, and always for the database arm through the
/// three-argument overload), plus every operand in binding order: program, then logins, then databases.
/// </summary>
/// <param name="ProgramPrefixPredicate">True for a row whose <c>program_name</c> starts with any configured prefix.</param>
/// <param name="LoginPredicate">True for a row whose <c>login_name</c> equals any configured login.</param>
/// <param name="DatabasePredicate">True for a row whose <c>database_name</c> equals any excluded database, or matches
/// an excluded pattern (an entry holding <c>*</c>, #9050), case-insensitively; a row with no database name never matches.</param>
/// <param name="Operands">The <c>LIKE</c> operands, in <c>$n</c> order.</param>
public sealed record LongRunningQueryExclusionSql(string ProgramPrefixPredicate, string LoginPredicate, string DatabasePredicate, IReadOnlyList<string> Operands);

/// <summary>
/// What the Long-Running Query read returns (#3653): the sessions the alert evaluates, and how many the
/// <see cref="LongRunningQueryExclusions"/> knob removed from the same candidate set before the row cap, split by arm.
/// The counts come from the read because the exclusion is applied there, ahead of the cap, where the engine cannot see
/// the removed rows. They let the fire payload show the knob working and which default did the work.
/// <para>#3742 adds the shared <c>excludedDatabases</c> list's count, applied in the same CTE ahead of the same cap.
/// <see cref="ExcludedByDatabase"/> counts sessions the database list removed that neither knob arm had, so the three
/// counts sum to the sessions removed. <see cref="ExcludedCount"/> stays the knob's two-arm sum. The database count has
/// its own field and card item because the two settings have different owners.</para>
/// </summary>
/// <param name="Sessions">The evaluated sessions, longest elapsed first, capped at the configured maximum.</param>
/// <param name="ExcludedByProgramPrefix">Distinct sessions over the threshold in the same snapshot whose
/// <c>program_name</c> matched a configured prefix, including any that also matched a login (counted once, here).</param>
/// <param name="ExcludedByLogin">Distinct sessions over the threshold in the same snapshot whose <c>login_name</c>
/// matched a configured login and whose program did not match a prefix.</param>
/// <param name="ExcludedByDatabase">Distinct sessions over the threshold in the same snapshot whose
/// <c>database_name</c> is on <c>excludedDatabases</c> and that neither knob arm matched (#3742). Zero from a
/// read with no database arm (the PostgreSQL-target read, #3743).</param>
public sealed record LongRunningQueryReadResult(List<LongRunningQueryInfo> Sessions, int ExcludedByProgramPrefix, int ExcludedByLogin, int ExcludedByDatabase)
{
    /// <summary>Sessions removed by either KNOB arm — the two knob counts' sum, exact because a session is counted
    /// under one arm only. Does NOT include <see cref="ExcludedByDatabase"/>: that is a different setting's
    /// receipt (see the type summary).</summary>
    public int ExcludedCount => ExcludedByProgramPrefix + ExcludedByLogin;

    /// <summary>No sessions, nothing excluded — the shape every pre-knob empty read had.</summary>
    public static LongRunningQueryReadResult Empty => new(new List<LongRunningQueryInfo>(), 0, 0, 0);
}
