/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Xml;
using System.Xml.Linq;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Whether a query MODIFIES data, the safety gate on "Get Actual Plan" (which RE-EXECUTES the query and
/// re-applies any writes). One implementation for Lite, the deprecated Dashboard and the Darling viewer.
/// The plan XML's <c>StatementType</c> attribute is authoritative. When the XML is missing or unparseable a
/// conservative text fallback marks the result <see cref="QueryModificationInfo.IsUncertain"/>, and an
/// uncertain result ALWAYS reports <see cref="QueryModificationInfo.ModifiesData"/> = true (fail safe).
/// </summary>
public static partial class QueryModificationDetector
{
    /// <summary>
    /// The statement-type prefixes that WRITE data or schema, matched case-insensitively against the leading
    /// token so <c>INSERT</c> covers "INSERT EXEC" and <c>UPDATE</c> covers "UPDATE STATISTICS".
    /// <c>SELECT INTO</c> is handled explicitly. Over-flagging is the safe direction for a re-execution gate.
    /// </summary>
    private static readonly string[] s_modifyingPrefixes =
    {
        "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "DROP", "ALTER", "CREATE", "GRANT", "REVOKE", "DENY",
    };

    /// <summary>The keywords the text fallback scans for (display only — an uncertain result is modifying regardless).</summary>
    private static readonly string[] s_textKeywords =
    {
        "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "DROP", "ALTER", "CREATE",
    };

    /// <summary>
    /// Whether the query modifies data. Prefers the plan XML's <c>StatementType</c> declarations, else a
    /// conservative text scan marked uncertain (modifying) when the plan is missing, unparseable, or has none.
    /// </summary>
    public static QueryModificationInfo Detect(string? planXml, string? queryText)
    {
        if (!string.IsNullOrWhiteSpace(planXml))
        {
            var types = TryReadStatementTypesFromPlan(planXml);
            if (types is { Count: > 0 })
            {
                var modifies = types.Any(IsModifyingStatementType);
                if (!modifies && (types.Any(IsExecuteStatementType) || TextRunsCodeThePlanDoesNotShow(queryText)))
                {
                    /* #5639: an EXEC/EXECUTE statement runs code the plan's StatementType does not describe, and
                       OPENQUERY / OPENROWSET / OPENDATASOURCE send text to another server. Either can write data
                       while the plan reads SELECT, so these get the "could not be analyzed" warning instead of a
                       clean pass. A plan statement of type EXECUTE (EXECUTE PROC) is that same case whatever the
                       text says: a call with no EXEC keyword (a procedure name that starts the batch, sp_executesql)
                       still runs code the plan does not show. Only those cases: what a function or procedure does is
                       not analyzed. */
                    return new QueryModificationInfo(ModifiesData: true, types, IsUncertain: true);
                }

                return new QueryModificationInfo(modifies, types, IsUncertain: false);
            }
        }

        /* No plan, unparseable plan, or a plan with no declared statement type: fall back to a best-effort
           text scan for DISPLAY, but treat the result as MODIFYING because we could not prove otherwise. */
        return new QueryModificationInfo(ModifiesData: true, ScanTextForStatementTypes(queryText), IsUncertain: true);
    }

    /// <summary>
    /// True when the query text has an EXEC / EXECUTE statement or uses OPENQUERY, OPENROWSET or OPENDATASOURCE.
    /// A match inside a comment or string literal counts too: the safe direction for a re-execution gate.
    /// </summary>
    private static bool TextRunsCodeThePlanDoesNotShow(string? queryText)
        => !string.IsNullOrWhiteSpace(queryText)
           && (HasExecKeyword(queryText)
               || PlanRegex.IsMatch(s_remoteRowset, queryText, "remote rowset functions in the query text", onTimeout: true));

    /// <summary>True when a Showplan <c>StatementType</c> is an EXECUTE one (<c>EXECUTE PROC</c>).</summary>
    private static bool IsExecuteStatementType(string? statementType)
        => statementType is not null && statementType.TrimStart().StartsWith("EXECUTE", StringComparison.OrdinalIgnoreCase);

    /* EXEC or EXECUTE as a word of its own: not part of a longer name (dm_exec_requests, execution_count), not a
       column reached through a dot or a variable or temp-table name. A closing bracket or quote right before it
       (`[a]EXEC dbo.p`) or a quote right after it (`EXEC"dbo"."p"`) is NOT a reason to skip it; only a match that
       is fully wrapped in a matching pair (`[exec]`, `"exec"`) is an identifier. */
    private static readonly Regex s_execStatement = new(
        @"(?<![\w@#$.])EXEC(?:UTE)?(?!\w)",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant | RegexOptions.Compiled,
        PlanRegex.DefaultTimeout);

    /// <summary>True when the text has an EXEC / EXECUTE keyword that is not a bracketed or double-quoted identifier.</summary>
    private static bool HasExecKeyword(string queryText)
    {
        var statements = PlanRegex.Matches(s_execStatement, queryText, "EXEC keyword in the query text");
        foreach (Match match in statements)
        {
            var before = match.Index > 0 ? queryText[match.Index - 1] : '\0';
            var afterIndex = match.Index + match.Length;
            var after = afterIndex < queryText.Length ? queryText[afterIndex] : '\0';
            var wrapped = (before == '[' && after == ']') || (before == '"' && after == '"');
            if (!wrapped)
            {
                return true;
            }
        }

        // A pass cut short cannot rule EXEC out: the re-execution gate takes the safe direction.
        return statements.Incomplete;
    }

    private static readonly Regex s_remoteRowset = new(
        @"\b(?:OPENQUERY|OPENROWSET|OPENDATASOURCE)\b",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant | RegexOptions.Compiled,
        PlanRegex.DefaultTimeout);

    /// <summary>
    /// True when a Showplan <c>StatementType</c> value denotes a data- or schema-modifying statement. Public so
    /// callers/tests and <see cref="BuildConsentWarning"/> can filter a mixed statement list down to the writers.
    /// </summary>
    public static bool IsModifyingStatementType(string? statementType)
    {
        if (string.IsNullOrWhiteSpace(statementType))
        {
            return false;
        }

        var upper = statementType.Trim().ToUpperInvariant();
        if (upper == "SELECT INTO")
        {
            return true;
        }

        foreach (var prefix in s_modifyingPrefixes)
        {
            if (upper.StartsWith(prefix, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The distinct <c>StatementType</c> values anywhere in the plan (StmtSimple, StmtCond blocks, StmtCursor).
    /// Null when the XML cannot be parsed (the caller's fail-safe trigger), empty when it declares none.
    /// </summary>
    private static List<string>? TryReadStatementTypesFromPlan(string planXml)
    {
        try
        {
            var doc = XDocument.Parse(planXml);

            /* StatementType is an unqualified attribute, so match it regardless of the element's namespace —
               robust to the showplan namespace and to any fragment/stripped-namespace plan XML. */
            return doc.Descendants()
                .Select(e => e.Attribute("StatementType")?.Value)
                .Where(v => !string.IsNullOrWhiteSpace(v))
                .Select(v => v!.Trim())
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .OrderBy(v => v, StringComparer.OrdinalIgnoreCase)
                .ToList();
        }
        catch (XmlException)
        {
            return null;
        }
    }

    /// <summary>
    /// A best-effort keyword scan of the query text — used ONLY for the uncertain fallback's DISPLAY (the
    /// modification verdict is already "modifying" in that case). Returns the distinct DML/DDL keywords present.
    /// </summary>
    private static IReadOnlyList<string> ScanTextForStatementTypes(string? queryText)
    {
        if (string.IsNullOrWhiteSpace(queryText))
        {
            return Array.Empty<string>();
        }

        var found = new List<string>();
        foreach (var keyword in s_textKeywords)
        {
            // Display only: a keyword that cannot be checked in time is listed, the safe direction.
            if (PlanRegex.IsMatch(queryText, $@"\b{keyword}\b", RegexOptions.IgnoreCase, "statement keyword scan", onTimeout: true))
            {
                found.Add(keyword);
            }
        }

        return found;
    }

    /// <summary>
    /// The sentence every "run this captured query" confirmation shows: the text came from the monitored
    /// server and any user there may have written it, so the operator reads it first.
    /// </summary>
    public const string CapturedQueryNotice =
        "This query text was captured from the monitored server, and any user of that server may have written it, so read it before you allow the run.";

    /// <summary>
    /// The caption of every "run this captured query" confirmation. It says when the run will change data
    /// or when that could not be ruled out. Shared with <see cref="BuildConsentWarning"/>.
    /// </summary>
    public static string BuildConsentTitle(QueryModificationInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return info.ModifiesData
            ? "Get Actual Plan (re-run): DATA WILL BE MODIFIED"
            : "Get Actual Plan (re-run)";
    }

    /// <summary>The most query text a consent prompt shows.</summary>
    public const int ConsentQueryTextLimit = 1000;

    /// <summary>
    /// The server and database a "run this captured query" confirmation names: <c>server [X], database [Y]</c>.
    /// A blank database reads as the default database, a blank server as unknown, so the prompt never hides that.
    /// </summary>
    public static string BuildConsentTarget(string? serverName, string? databaseName)
    {
        var server = string.IsNullOrWhiteSpace(serverName) ? "[unknown]" : $"[{serverName.Trim()}]";
        var database = string.IsNullOrWhiteSpace(databaseName) ? "the default database" : $"[{databaseName.Trim()}]";
        return $"server {server}, database {database}";
    }

    /// <summary>
    /// The sentence a confirmation adds when the FinOps High Impact row's figures are summed across several databases
    /// (#7695): the run goes to the one that did the most CPU, so the operator sees the others exist. Empty for one database.
    /// </summary>
    public static string BuildOtherDatabasesNote(int databaseCount)
    {
        if (databaseCount <= 1) return "";
        var others = databaseCount - 1;
        return others == 1 ? "This query also ran in 1 other database." : $"This query also ran in {others} other databases.";
    }

    /// <summary>The most lines of query text a consent prompt shows (#5639), so a text of many lines cannot grow the box past the screen.</summary>
    public const int ConsentQueryTextLineLimit = 40;

    /// <summary>
    /// What stands in for a character the prompt will not draw as itself. U+00B7 (a middle dot) is visible in every
    /// font the message box uses and is not a character query text normally holds; "?" would read as SQL.
    /// </summary>
    private const char ConsentUnprintableMarker = (char)0x00B7;

    /// <summary>
    /// The query text a confirmation shows, a DISPLAY copy only: the text that runs and the text the
    /// modification check reads are the full original. The header gives the full length BEFORE the text,
    /// each shown line starts with "| " so query text cannot pass for prompt wording, a run of blank lines
    /// shows as one, control characters (tab excepted) and Unicode format characters (bidi controls,
    /// zero-width characters) show as a middle dot, and at most <see cref="ConsentQueryTextLineLimit"/> lines
    /// show. What is not shown is counted in "(N more characters not shown)".
    /// </summary>
    public static string BuildConsentQueryText(string? queryText)
    {
        var text = queryText ?? string.Empty;
        var shown = text.Length <= ConsentQueryTextLimit ? text : text[..ConsentQueryTextLimit];
        if (shown.Length > 0 && shown.Length < text.Length && char.IsHighSurrogate(shown[^1]))
        {
            shown = shown[..^1];
        }

        var lines = new List<string>();
        var consumed = 0;
        var lastWasBlank = false;
        var position = 0;
        while (position < shown.Length)
        {
            var end = shown.IndexOfAny(['\r', '\n'], position);
            var lineEnd = end < 0 ? shown.Length : end;
            var next = lineEnd;
            if (end >= 0)
            {
                next = shown[end] == '\r' && end + 1 < shown.Length && shown[end + 1] == '\n' ? end + 2 : end + 1;
            }

            var line = MakeVisible(shown.Substring(position, lineEnd - position));
            var blank = string.IsNullOrWhiteSpace(line);
            if (!(blank && lastWasBlank))
            {
                if (lines.Count == ConsentQueryTextLineLimit)
                {
                    break;
                }

                lines.Add("| " + line);
            }

            lastWasBlank = blank;
            consumed = next;
            position = next;
        }

        var sb = new StringBuilder();
        sb.Append("Query text that will run (");
        if (shown.Length < text.Length)
        {
            sb.Append("first ").Append(ConsentQueryTextLimit.ToString("N0", CultureInfo.InvariantCulture)).Append(" of ");
        }

        sb.Append(text.Length.ToString("N0", CultureInfo.InvariantCulture)).AppendLine(" characters):");
        foreach (var line in lines)
        {
            sb.AppendLine(line);
        }

        if (consumed < text.Length)
        {
            sb.AppendLine($"({(text.Length - consumed).ToString("N0", CultureInfo.InvariantCulture)} more characters not shown)");
        }

        return sb.ToString();
    }

    /// <summary>One line of query text with each control character (tab excepted), format character (bidi controls, zero-width characters), line or paragraph separator and unpaired surrogate replaced by <see cref="ConsentUnprintableMarker"/>.</summary>
    private static string MakeVisible(string line)
    {
        var sb = new StringBuilder(line.Length);
        for (var i = 0; i < line.Length; i++)
        {
            var c = line[i];
            var category = CharUnicodeInfo.GetUnicodeCategory(line, i);
            if (char.IsHighSurrogate(c) && i + 1 < line.Length && char.IsLowSurrogate(line[i + 1]))
            {
                if (category == UnicodeCategory.Format || category == UnicodeCategory.Control)
                {
                    sb.Append(ConsentUnprintableMarker);
                }
                else
                {
                    sb.Append(c).Append(line[i + 1]);
                }

                i++;
            }
            else if (c == '\t')
            {
                sb.Append(c);
            }
            else if (char.IsControl(c) || char.IsSurrogate(c) || category is UnicodeCategory.Format
                or UnicodeCategory.LineSeparator or UnicodeCategory.ParagraphSeparator)
            {
                sb.Append(ConsentUnprintableMarker);
            }
            else
            {
                sb.Append(c);
            }
        }

        return sb.ToString();
    }

    /// <summary>
    /// True when a query hash can look up the stored plan behind the modification check. An empty or
    /// all-zero hash (with or without 0x) stands for no particular query, so the caller treats it as "no plan".
    /// </summary>
    public static bool IsUsableQueryHash(string? queryHash)
    {
        if (string.IsNullOrWhiteSpace(queryHash))
        {
            return false;
        }

        var hash = queryHash.Trim();
        if (hash.StartsWith("0x", StringComparison.OrdinalIgnoreCase))
        {
            hash = hash[2..];
        }

        return hash.Length > 0 && hash.Any(c => c != '0');
    }

    /// <summary>
    /// Builds the PROMINENT data-modification warning block for a consent dialog, empty when the query does
    /// not modify data. Names the statement types and says re-executing RE-APPLIES those writes.
    /// </summary>
    public static string BuildConsentWarning(QueryModificationInfo info, string? databaseName)
    {
        ArgumentNullException.ThrowIfNull(info);
        if (!info.ModifiesData)
        {
            return string.Empty;
        }

        var db = string.IsNullOrWhiteSpace(databaseName) ? "the target database" : $"[{databaseName}]";
        var sb = new StringBuilder();
        sb.AppendLine("⚠  DATA-MODIFICATION WARNING  ⚠");
        sb.AppendLine();

        if (info.IsUncertain)
        {
            sb.AppendLine(
                "The execution plan for this query could not be analyzed, so it is being treated as " +
                "DATA-MODIFYING to be safe.");
            sb.AppendLine();
            sb.AppendLine(
                $"Re-executing it may INSERT, UPDATE, DELETE, or MERGE data in {db}. Only continue if you are " +
                "certain the query is safe to run again.");
        }
        else
        {
            var writers = info.StatementTypes.Where(IsModifyingStatementType).ToList();
            var typeList = writers.Count > 0 ? string.Join(", ", writers) : string.Join(", ", info.StatementTypes);
            sb.AppendLine($"This query MODIFIES DATA. Statement type(s): {typeList}.");
            sb.AppendLine();
            sb.AppendLine(
                $"Getting the actual plan RE-EXECUTES the query, which will RE-APPLY those {typeList} changes to " +
                $"{db}. This is NOT a read-only operation.");
        }

        return sb.ToString();
    }
}

/// <summary>
/// The result of a data-modification check. <see cref="ModifiesData"/> is the gate signal and is ALWAYS
/// true when <see cref="IsUncertain"/>. <see cref="StatementTypes"/> is the distinct set found (from the
/// plan when certain, a text scan when uncertain), shown in the consent dialog.
/// </summary>
public sealed record QueryModificationInfo(
    bool ModifiesData,
    IReadOnlyList<string> StatementTypes,
    bool IsUncertain);
