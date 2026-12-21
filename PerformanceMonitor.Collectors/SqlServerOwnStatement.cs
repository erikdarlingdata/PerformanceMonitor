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
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #7730: the monitor's own statements that builds before #7463 sent to a user database WITHOUT the marker
/// (<see cref="QueryStoreCollector.SelfQueryMarker"/>), as one closed list. A text recorded before the upgrade, or sent by an older
/// build that still polls the server, has no marker, so every rule that hides the monitor's own statements reads this list as
/// well: the collector's drop (<see cref="QueryStoreCollector"/>), Darling's key trigger and backfill, and Lite.
///
/// <para>The match is the whole text with every whitespace character removed, equal to an entry. Nothing looser, so a person's
/// query that only resembles one stays listed. The text SQL Server keeps starts at the statement (a batch comment above it is not
/// part of it) and ends before its semicolon, and a database with PARAMETERIZATION FORCED stores a normalized text that is not on
/// this list. Whitespace is the six ASCII characters so the Postgres test (<see cref="WhitespaceClassForPostgres"/>) and this one
/// agree.</para>
///
/// <para>Each entry is the text as <c>git show 661e6bf47^</c> sends it, with run-time values written out. A statement with a
/// run-time list is not a closed text and is not here.</para>
///
/// <para>Only these five: every other statement #7463 changed already began <c>SELECT /* PerformanceMonitorLite */</c> with the
/// comment INSIDE the statement, so <see cref="IsOwnStatement"/> recognizes it by the marker. Only statements that began with
/// <c>IF</c>, or <c>SELECT</c> or <c>UPDATE</c> with no comment, needed an entry.</para>
/// </summary>
public static class SqlServerOwnStatement
{
    /// <summary>The plan-correction collector's readable-secondary gate (a leading batch comment is not part of the statement).</summary>
    private const string PlanCorrectionReplicaGate = @"
IF EXISTS
(
    SELECT
        1
    FROM sys.database_query_store_options
    WHERE readonly_reason & 8 = 8
)";

    /// <summary>The Query Store and forced-plans collectors' eligibility gate.</summary>
    private const string EligibilityGate = @"
IF NOT EXISTS
(
    SELECT
        1
    FROM sys.database_query_store_options
    WHERE actual_state IN (1, 2, 4)
    AND   readonly_reason & 8 = 0
)";

    private const string ForcedPlansReadHead = @"
SELECT TOP (500)
    plan_id = qsp.plan_id,
    query_id = qsp.query_id,
    object_id = CONVERT(bigint, NULL),
    query_plan_hash = CONVERT(varchar(64), qsp.query_plan_hash, 1),
";

    private const string ForcedPlansReadTail = @"
    force_failure_count = CONVERT(bigint, qsp.force_failure_count),
    last_force_failure_reason = NULLIF(qsp.last_force_failure_reason_desc, N'NONE'),
    last_execution_time = CONVERT(datetime2, qsp.last_execution_time AT TIME ZONE 'UTC'),
    last_compile_start_time = CONVERT(datetime2, qsp.last_compile_start_time AT TIME ZONE 'UTC')
INTO #pm_forced_plans
FROM sys.query_store_plan AS qsp
WHERE qsp.is_forced_plan = 1
ORDER BY qsp.plan_id
OPTION(RECOMPILE)";

    private const string ForcedPlansObjectIdUpdate = @"
UPDATE f
SET f.object_id = CONVERT(bigint, qsq.object_id)
FROM #pm_forced_plans AS f
JOIN sys.query_store_query AS qsq
    ON qsq.query_id = f.query_id
OPTION(RECOMPILE)";

    /// <summary>The closed list: the old texts exactly as the builds before #7463 sent them.</summary>
    public static IReadOnlyList<string> OldTexts { get; } =
    [
        PlanCorrectionReplicaGate,
        EligibilityGate,
        ForcedPlansReadHead + "    plan_forcing_type = qsp.plan_forcing_type_desc," + ForcedPlansReadTail,
        ForcedPlansReadHead + "    plan_forcing_type = CONVERT(nvarchar(60), NULL)," + ForcedPlansReadTail,
        ForcedPlansObjectIdUpdate,
    ];

    /// <summary>
    /// The cheap test in front of the whole-text test (#7749): every entry reads a <c>sys.query_store_*</c> or
    /// <c>sys.database_query_store_options</c> view, so a text without this word is not an old statement. The Postgres test
    /// (<c>QueryStoreSelfStatement.SelfOrOldOfText</c>) applies it first with <c>strpos</c>, so the trigger and backfill run the
    /// regular expression and hash only over texts that name a Query Store view. <see cref="IsOldStatement"/> applies it too.
    /// </summary>
    public const string RawPrefilter = "query_store";

    /// <summary>The Postgres regex class that matches exactly the characters <see cref="StripWhitespace"/> removes.</summary>
    public const string WhitespaceClassForPostgres = @"[ \t\n\r\f\v]";

    private static readonly string[] s_stripped = OldTexts.Select(StripWhitespace).ToArray();

    /// <summary>Each entry with its whitespace removed.</summary>
    public static IReadOnlyList<string> StrippedTexts => s_stripped;

    /// <summary>The longest entry, whitespace removed, in characters.</summary>
    public static int LongestStrippedLength { get; } = s_stripped.Max(t => t.Length);

    /// <summary>
    /// A text longer than this cannot be an old statement: it would hold more than seven times its own length in whitespace. The
    /// Postgres test applies the same bound first.
    /// </summary>
    public static int MaxRawLength => LongestStrippedLength * 8;

    /// <summary>The lowercase hex SHA-256 of each stripped entry (UTF-8). The Postgres test compares digests, so the statements that
    /// carry it stay a few hundred bytes (<c>encode(sha256(convert_to(...)), 'hex')</c>), while the match is still of the whole text.</summary>
    public static IReadOnlyList<string> StrippedDigests { get; } = s_stripped.Select(Digest).ToArray();

    /// <summary>The text with every ASCII whitespace character removed.</summary>
    public static string StripWhitespace(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        var builder = new StringBuilder(text.Length);
        foreach (var c in text)
        {
            if (!IsWhitespace(c))
            {
                builder.Append(c);
            }
        }

        return builder.ToString();
    }

    /// <summary>True when <paramref name="text"/> is, whitespace aside, one of <see cref="OldTexts"/>.</summary>
    public static bool IsOldStatement(string? text)
    {
        if (string.IsNullOrEmpty(text) || text.Length > MaxRawLength || !text.Contains(RawPrefilter, StringComparison.Ordinal))
        {
            return false;
        }

        var stripped = StripWhitespace(text);
        foreach (var entry in s_stripped)
        {
            if (string.Equals(stripped, entry, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>True for a text that carries the marker, or is an old statement.</summary>
    public static bool IsOwnStatement(string? text) =>
        text is not null && (text.Contains(QueryStoreCollector.SelfQueryMarker, StringComparison.Ordinal) || IsOldStatement(text));

    private static bool IsWhitespace(char c) => c is ' ' or '\t' or '\n' or '\r' or '\f' or '\v';

    private static string Digest(string stripped) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(stripped))).ToLowerInvariant();
}
