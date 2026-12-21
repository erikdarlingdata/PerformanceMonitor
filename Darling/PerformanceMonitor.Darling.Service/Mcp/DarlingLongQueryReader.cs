/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side read for the long-query completion MCP tool (<see cref="DarlingMcpLongQueryTools"/>), the same data as the viewer's
/// <c>ViewerDataService.LongQueries.cs</c>, adapted so the MCP host never references the WPF viewer project (#1496). A stored read
/// windowed on the event's naive-UTC <c>event_time</c> (#7900) with the <see cref="EventWindowFloor"/> as a <c>collection_time</c>
/// bound ($7), over the base <c>long_query_completions</c> table (no <c>v_*</c> view). Ordered by duration DESC, NULLS LAST so attentions follow.
/// The SQL is a public const so Darling.Tests can pin it. $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 the chosen databases
/// (#5244: one text[], NULL for all). $6 include_monitor: false leaves out rows whose <c>client_app_name</c> starts with the monitor's
/// program name prefix (#7416), a prefix match so a user's application that merely contains the words is kept.
/// </summary>
internal static class DarlingLongQueryReader
{
    /// <summary>One long-query completion row — a completed rpc/batch (runtime, CPU, I/O, rows, result) or an
    /// attention (cancel/timeout; duration NULL).</summary>
    public sealed class LongQueryReadRow
    {
        public DateTime? EventTime { get; set; }
        public string? EventType { get; set; }
        public string? DatabaseName { get; set; }
        public int? SessionId { get; set; }
        public string? ClientAppName { get; set; }
        public int? ClientPid { get; set; }
        public string? NtUserName { get; set; }
        public string? ServerPrincipalName { get; set; }
        /// <summary>The stored <c>query_hash</c>, or NULL when the engine gave none (#5711: the trace's batch-level events
        /// carry 0, which is "unknown", never one shared query).</summary>
        public string? QueryHash { get; set; }
        /// <summary>#5711: the key a caller groups by: the real hash, else a fingerprint of the scrubbed statement text,
        /// else NULL (such a row joins no group).</summary>
        public string? QueryIdentity => QueryHashIdentity.Identity(QueryHash, StatementText);
        public long? EventSequence { get; set; }
        public long? DurationMicroseconds { get; set; }
        public long? CpuTimeMicroseconds { get; set; }
        public long? PhysicalReads { get; set; }
        public long? LogicalReads { get; set; }
        public long? Writes { get; set; }
        public long? RowCount { get; set; }
        public string? Result { get; set; }
        public string? StatementText { get; set; }
        public string? ObjectName { get; set; }
    }

    public static readonly string LongQueryCompletionsSql = $$"""
        SELECT
            event_time,
            event_type,
            database_name,
            session_id,
            client_app_name,
            client_pid,
            nt_username,
            server_principal_name,
            query_hash,
            event_sequence,
            duration_microseconds,
            cpu_time_microseconds,
            physical_reads,
            logical_reads,
            writes,
            row_count,
            result,
            statement_text,
            object_name
        FROM long_query_completions
        WHERE server_id = $1
        /* #7900: the window is on the event's own time, when it happened, as get_blocking and get_deadlocks window theirs. $7 is
           the EventWindowFloor for $2, a partition-column bound with no upper limit, so the hypertable excludes its older chunks
           and an event collected after the window's end, or late after an outage, still lists. */
        AND   event_time > $2
        AND   event_time <= $3
        AND   collection_time >= $7
        AND   ($5::text[] IS NULL OR database_name = ANY($5))
        AND   ($6::boolean OR client_app_name IS NULL OR client_app_name NOT ILIKE '{{PerformanceMonitor.Common.MonitorApplicationNames.SqlProgramNameLikePattern}}')
        /*TAG:hash:query_hash*/
        ORDER BY duration_microseconds DESC NULLS LAST, event_time DESC
        LIMIT $4
        """;

    /// <summary>
    /// The <paramref name="cap"/> slowest completions over the window (attentions, whose duration is NULL, sort last).
    /// Callers detecting truncation pass <c>limit + 1</c> and read the extra row as the signal.
    /// <para>The cap is a parameter (#3541). The ordering matters: a newest-first cap re-ranked afterwards can omit the window's slowest run.</para>
    /// <para><paramref name="databases"/> (#5244) narrows the read before the cap, so the page is the slowest N of those databases.</para>
    /// </summary>
    public static Task<List<LongQueryReadRow>> GetRecentLongQueryCompletionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases = default, bool includeMonitor = false, CancellationToken cancellationToken = default) =>
        GetRecentLongQueryCompletionsAsync(postgres, serverId, startUtc, endUtc, cap, databases, tags: null, includeMonitor, cancellationToken);

    /// <summary>
    /// The same read narrowed to a query tag (#5984): <paramref name="tags"/> keeps only completions whose <c>query_hash</c> carries the tag
    /// (or a tag beneath it), or none, in the statement and ahead of the cap. Null is no tag filter.
    /// </summary>
    public static async Task<List<LongQueryReadRow>> GetRecentLongQueryCompletionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases, QueryTagFilter? tags, bool includeMonitor, CancellationToken cancellationToken)
    {
        var rows = new List<LongQueryReadRow>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        var sql = QueryTagReadJoin.Apply(LongQueryCompletionsSql, serverId, tags);
        await using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, cap);
        command.Parameters.Add(databases.Parameter());
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean, Value = includeMonitor });
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(startUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new LongQueryReadRow
            {
                EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                EventType = reader.IsDBNull(1) ? null : reader.GetString(1),
                DatabaseName = reader.IsDBNull(2) ? null : reader.GetString(2),
                SessionId = reader.IsDBNull(3) ? null : reader.GetInt32(3),
                ClientAppName = reader.IsDBNull(4) ? null : reader.GetString(4),
                ClientPid = reader.IsDBNull(5) ? null : reader.GetInt32(5),
                NtUserName = reader.IsDBNull(6) ? null : reader.GetString(6),
                ServerPrincipalName = reader.IsDBNull(7) ? null : reader.GetString(7),
                QueryHash = reader.IsDBNull(8) ? null : QueryHashIdentity.KnownHash(reader.GetString(8)),
                EventSequence = reader.IsDBNull(9) ? null : reader.GetInt64(9),
                DurationMicroseconds = reader.IsDBNull(10) ? null : reader.GetInt64(10),
                CpuTimeMicroseconds = reader.IsDBNull(11) ? null : reader.GetInt64(11),
                PhysicalReads = reader.IsDBNull(12) ? null : reader.GetInt64(12),
                LogicalReads = reader.IsDBNull(13) ? null : reader.GetInt64(13),
                Writes = reader.IsDBNull(14) ? null : reader.GetInt64(14),
                RowCount = reader.IsDBNull(15) ? null : reader.GetInt64(15),
                Result = reader.IsDBNull(16) ? null : PerformanceMonitor.Common.LongQueryResultText.Word(reader.GetString(16)),
                StatementText = reader.IsDBNull(17) ? null : reader.GetString(17),
                ObjectName = reader.IsDBNull(18) ? null : reader.GetString(18),
            });
        }

        return rows;
    }
}
