/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Text.RegularExpressions;

namespace PerformanceMonitor.Common;

/// <summary>
/// SQL Server's own housekeeping statements (#6548): change tracking cleanup (<c>delete top(@batch_size) from sys.change_tracking_&lt;id&gt;</c>,
/// <c>sp_flush_commit_table</c>) and change data capture cleanup (<c>sp_cdc_cleanup_change_table</c>). They cannot be forced or
/// tuned and must not lead regression targets or plan-regression findings.
/// <para>The collectors do not collect <c>is_internal_query</c>, so the rule is a text match on the engine's own wording.
/// A DMV read such as <c>sys.change_tracking_tables</c> does not match.</para>
/// </summary>
public static class InternalStatements
{
    /// <summary>
    /// One pattern for the lower-cased statement text, shared as a .NET, PostgreSQL (<c>lower(text) ~ pattern</c>) and DuckDB
    /// (<c>regexp_matches</c>) regex. A constant so it can be spliced into SQL. The <c>@</c> of <c>@batch_size</c> is <c>\W</c>
    /// because the PostgreSQL SQL has no named parameters and the dialect guard in <c>PgFactCollectorTests</c> rejects an <c>@</c>.
    /// SQL Server brackets the side-table name (<c>sys.[change_tracking_1228027148]</c>), so the <c>[</c> is optional.
    /// </summary>
    public const string LowerTextPattern =
        @"delete\s+top\s*\(\s*\Wbatch_size\s*\)\s+from\s+sys\.\[?change_tracking_|sp_flush_commit_table|sp_cdc_cleanup_change_table";

    private static readonly Regex Matcher = new(LowerTextPattern, RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>True when <paramref name="statementText"/> is one of SQL Server's own housekeeping statements.</summary>
    public static bool IsInternal(string? statementText) =>
        !string.IsNullOrEmpty(statementText) && Matcher.IsMatch(statementText);
}
