/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Gives the statement-statistics reads on a PostgreSQL target enough <c>work_mem</c> to keep their result in memory (#9062).
///
/// <para><c>pg_stat_statements(...)</c> and <c>aurora_stat_statements(...)</c> are functions in FROM. The executor stores
/// the whole function result in a tuplestore that <c>work_mem</c> caps, so at the default 4 MB a target holding about 9,600
/// entries spilled a temp file on every call. The hourly text fetch spills the same way.</para>
///
/// <para>The read is sent as two statements in ONE command: a <c>set_config('work_mem', ..., true)</c> first, the read after
/// it. Npgsql sends a multi-statement command as one extended-protocol batch with one Sync, which PostgreSQL runs as one
/// implicit transaction, so the local setting ends with the read, nothing reaches the pooled connection, and no BEGIN or
/// COMMIT shows in the target's statement statistics. The hourly text fetch carries a positional parameter, which Npgsql
/// does not split on, so it sets the value in a transaction of its own. The caller moves past the first result with
/// <c>NextResultAsync</c>.</para>
///
/// <para>The value is sized in the same statement from the target's <c>pg_stat_statements.max</c>, so it costs no extra
/// round trip and needs no per-server state. Measured on PostgreSQL 18 with about 4,900 entries: the plain read stopped
/// spilling between 2.1 and 2.2 MB (about 450 bytes an entry), and the text read needed about 3 KB an entry with 2 KB
/// statements. The per-entry sizes leave headroom. The floor keeps a small <c>max</c> at the size the issue proved. The
/// ceiling stays under work_mem's own limit (2047 MB). <c>work_mem</c> is a ceiling, not an allocation.</para>
/// </summary>
internal static class PgReadWorkMem
{
    /// <summary>Bytes an entry for the text fetch (query text, sort, windows). Measured about 3,000 with 2 KB statements.</summary>
    internal const int StatementTextBytesPerEntry = 4096;

    /// <summary>The least work_mem the read sets, in MB.</summary>
    internal const int FloorMegabytes = 16;

    /// <summary>The most work_mem the read sets, in MB.</summary>
    internal const int CeilingMegabytes = 512;

    /// <summary><c>pg_stat_statements.max</c>'s own default, used when the setting is not visible (an Aurora target that reads
    /// its own function without the module loaded).</summary>
    internal const int DefaultMaxEntries = 5000;

    /// <summary>The statement that sets the local work_mem for <paramref name="bytesPerEntry"/>, without its marker.</summary>
    internal static string SetSql(int bytesPerEntry) =>
        "SELECT pg_catalog.set_config('work_mem', (least("
        + CeilingMegabytes.ToString(CultureInfo.InvariantCulture)
        + ", greatest("
        + FloorMegabytes.ToString(CultureInfo.InvariantCulture)
        + ", pg_catalog.ceil(coalesce(nullif(pg_catalog.current_setting('pg_stat_statements.max', true), '')::numeric, "
        + DefaultMaxEntries.ToString(CultureInfo.InvariantCulture)
        + ") * "
        + bytesPerEntry.ToString(CultureInfo.InvariantCulture)
        + " / 1048576.0)))::integer)::text || 'MB', true)";

    /// <summary>
    /// <paramref name="markedReadSql"/> (already marked) behind the work_mem statement. The result has two result sets; the
    /// first is the setting and the caller moves past it with <c>NextResultAsync</c>.
    /// </summary>
    internal static string Wrap(string markedReadSql, int bytesPerEntry) =>
        PgOwnStatement.Mark(SetSql(bytesPerEntry)) + ";\n" + markedReadSql;

    /// <summary>
    /// Puts the work_mem statement in front of <paramref name="command"/>'s read when the definition asks for it
    /// (<paramref name="bytesPerEntry"/> is its <c>ReadWorkMemBytesPerEntry</c>) and the command is a PostgreSQL one. Returns
    /// whether it did, so the caller knows to call <see cref="SkipSettingResultAsync"/>.
    /// </summary>
    internal static bool ApplyTo(DbCommand command, int? bytesPerEntry)
    {
        if (bytesPerEntry is not { } bytes || command is not Npgsql.NpgsqlCommand)
        {
            return false;
        }

        command.CommandText = Wrap(command.CommandText, bytes);
        return true;
    }

    /// <summary>
    /// Moves a reader opened on a command <see cref="ApplyTo"/> changed past the setting's result. The read's own error (a
    /// missing extension, a timeout) arrives here, not at the open, so a failure closes the reader before it propagates.
    /// </summary>
    internal static async Task SkipSettingResultAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        try
        {
            await reader.NextResultAsync(cancellationToken);
        }
        catch
        {
            await reader.DisposeAsync();
            throw;
        }
    }
}
