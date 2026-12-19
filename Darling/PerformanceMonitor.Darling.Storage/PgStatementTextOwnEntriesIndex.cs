/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V371 (#12091): a partial index on <c>collect.pg_statement_text (server_id, queryid) WHERE own_entries IS NOT NULL</c>, for the
/// sampler-sleep filter (#12088, <c>PgWaitSamplingCollector.NotSamplerSleepOnStats</c>). The filter anti-joins each statement row to the
/// text row of the same <c>(server_id, queryid)</c> and keeps the row unless the text row's <c>own_entries</c> holds a sampler sleep. Only a
/// text row with <c>own_entries</c> set can ever match, and fewer than one text row in a thousand has it. Without this index the planner
/// either probes the primary key once per statement row (reading the heap to throw the row away on <c>own_entries IS NOT NULL</c>) or builds the
/// hash side with a scan of the whole text table. The filter already carries <c>own_entries IS NOT NULL</c>, so the planner proves the index
/// predicate with no change to any read.
///
/// <para><b>Why a rung, and why a plain index.</b> The rung's statement is <c>CREATE INDEX IF NOT EXISTS</c>, idempotent. <c>MigrateAsync</c> runs
/// every rung in one transaction, where <c>CREATE INDEX CONCURRENTLY</c> is refused (25001), so the build takes a ShareLock that blocks writers to
/// the table (the hourly text upsert) for one read of the heap, and not readers. Only the few rows with <c>own_entries</c> are written to the index.
/// <c>collect.pg_statement_text</c> is a plain table on every store, so the build is allowed. The text table's other read index
/// (<c>ix_pg_statement_text_server_last_seen</c>) is built in the background instead, because it indexes every row.</para>
///
/// <para><b>The sentinel</b> for the viewer probe is <see cref="IndexName"/>, found by name in the catalog.</para>
///
/// <para><b>Rolling back.</b> An index changes no read result. An older build never names it, and the planner is free to ignore it.</para>
/// </summary>
public static class PgStatementTextOwnEntriesIndex
{
    /// <summary>The rung that creates the index.</summary>
    public const int Version = 371;

    /// <summary>The index, and the viewer probe's sentinel.</summary>
    public const string IndexName = "idx_pg_statement_text_own_entries";

    /// <summary>The rung's text.</summary>
    public const string MigrationSql = @"
CREATE INDEX IF NOT EXISTS idx_pg_statement_text_own_entries
    ON collect.pg_statement_text (server_id, queryid)
    WHERE own_entries IS NOT NULL;";
}
