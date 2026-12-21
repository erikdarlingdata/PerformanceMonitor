/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The Long Queries grid's row cap (#4989): the one value behind the read's <c>LIMIT</c> and the grid's "Showing since" notice
    /// (<c>ServerTab.RefreshCappedGridBannerAsync</c>).
    /// </summary>
    public const int LongQueryGridCap = 200;

    /// <summary>
    /// Recent long-running query completions (#1496) from <c>v_long_query_completions</c>, for the Long Queries grid. The grid sorts
    /// by duration in the view, so the SQL keeps the chronological ORDER BY. The MCP tool reads
    /// <see cref="GetSlowestLongQueryCompletionsAsync"/> instead (#3541 A3), since the newest 200 rows are not the window's slowest.
    /// </summary>
    public async Task<List<LongQueryCompletionRow>> GetRecentLongQueryCompletionsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, QueryTagReadScope? tags = null, bool includeMonitor = false)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues) + MonitorStatementClause(includeMonitor);
        /* #5993: the query tag filter, on the raw rows before the newest-N cap. */
        var tagValues = new List<object>();
        if (tags is not null) { dbClause += QueryTagReadScope.HashToken("query_hash"); tagValues.AddRange(tags.ParameterValues); }

        command.CommandText = LongQueryCompletionsSelect + @"
FROM " + StoredEventCopies.LongQueryCompletions("server_id = $1 AND collection_time <= $3" + dbClause, collectedFrom: "$2") + $@" AS ev
ORDER BY event_time DESC
LIMIT {LongQueryGridCap}";
        if (tags is not null) command.CommandText = tags.Apply(command.CommandText, 4 + dbValues.Count);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        foreach (var tagValue in tagValues)
            command.Parameters.Add(new DuckDBParameter { Value = tagValue });

        return await ReadLongQueryCompletionsAsync(command);
    }

    /// <summary>
    /// The <paramref name="limit"/> slowest completions in the window, for the MCP tool (#3541 A3), ranked in SQL by
    /// <c>duration_microseconds DESC NULLS LAST</c> so attentions (NULL duration) follow, as Darling's <c>DarlingLongQueryReader</c>
    /// orders it. Callers detecting truncation pass <c>limit + 1</c>. Windowed on the UTC helper because the MCP window is UTC.
    /// <para>#7900: the window is on the event's own <c>event_time</c> with no collection-time bound, because later copies of an
    /// event share its time. The grid read stays on <c>collection_time</c>, the data-start probe's column.</para>
    /// <para>#5244: <paramref name="databaseNames"/> narrows the rows in the WHERE, before the ranking and <c>LIMIT</c>, so a cap
    /// never counts another database's rows. Null or empty reads every database.</para>
    /// </summary>
    public async Task<List<LongQueryCompletionRow>> GetSlowestLongQueryCompletionsAsync(int serverId, int hoursBack, DateTime? asOfUtc, int limit, IReadOnlyList<string>? databaseNames = null, QueryTagReadScope? tags = null, bool includeMonitor = false)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        /* $4 is the row cap, so the optional database list starts at $5. */
        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues) + MonitorStatementClause(includeMonitor);
        /* #5992: the query tag filter, on the raw rows before the duration ranking and the limit. */
        var tagValues = new List<object>();
        if (tags is not null) { dbClause += QueryTagReadScope.HashToken("query_hash"); tagValues.AddRange(tags.ParameterValues); }

        command.CommandText = LongQueryCompletionsSelect + @"
FROM " + StoredEventCopies.LongQueryCompletions("server_id = $1 AND event_time > $2 AND event_time <= $3" + dbClause) + @" AS ev
ORDER BY duration_microseconds DESC NULLS LAST, event_time DESC
LIMIT $4";
        if (tags is not null) command.CommandText = tags.Apply(command.CommandText, 5 + dbValues.Count);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = limit });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        foreach (var tagValue in tagValues)
            command.Parameters.Add(new DuckDBParameter { Value = tagValue });

        return await ReadLongQueryCompletionsAsync(command);
    }

    /// <summary>
    /// #7416 item 11: leaves the monitor's own statements out of a long-query read unless asked. <c>client_app_name</c> is the
    /// program name, so the test is the shared prefix match
    /// (<see cref="PerformanceMonitor.Common.MonitorApplicationNames.SqlProgramNameLikePattern"/>): a user application that merely
    /// contains the words is kept, and a row with no program name is never the monitor's.
    /// </summary>
    internal static string MonitorStatementClause(bool includeMonitor) => includeMonitor
        ? ""
        : $" AND (client_app_name IS NULL OR client_app_name NOT ILIKE '{PerformanceMonitor.Common.MonitorApplicationNames.SqlProgramNameLikePattern}')";

    /// <summary>The projection both long-query reads share, so the two cannot drift a column apart.</summary>
    private const string LongQueryCompletionsSelect = @"
SELECT
    collection_time,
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
    object_name";

    private static async Task<List<LongQueryCompletionRow>> ReadLongQueryCompletionsAsync(DuckDBCommand command)
    {
        var items = new List<LongQueryCompletionRow>();
        using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                items.Add(new LongQueryCompletionRow
                {
                    CollectionTime = reader.GetDateTime(0),
                    EventTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                    EventType = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    DatabaseName = reader.IsDBNull(3) ? "" : reader.GetString(3),
                    SessionId = reader.IsDBNull(4) ? null : reader.GetInt32(4),
                    ClientAppName = reader.IsDBNull(5) ? "" : reader.GetString(5),
                    ClientPid = reader.IsDBNull(6) ? null : reader.GetInt32(6),
                    NtUserName = reader.IsDBNull(7) ? "" : reader.GetString(7),
                    ServerPrincipalName = reader.IsDBNull(8) ? "" : reader.GetString(8),
                    QueryHash = reader.IsDBNull(9) ? "" : QueryHashIdentity.KnownHash(reader.GetString(9)) ?? "",
                    EventSequence = reader.IsDBNull(10) ? null : reader.GetInt64(10),
                    DurationMicroseconds = reader.IsDBNull(11) ? null : reader.GetInt64(11),
                    CpuTimeMicroseconds = reader.IsDBNull(12) ? null : reader.GetInt64(12),
                    PhysicalReads = reader.IsDBNull(13) ? null : reader.GetInt64(13),
                    LogicalReads = reader.IsDBNull(14) ? null : reader.GetInt64(14),
                    Writes = reader.IsDBNull(15) ? null : reader.GetInt64(15),
                    RowCountValue = reader.IsDBNull(16) ? null : reader.GetInt64(16),
                    Result = reader.IsDBNull(17) ? "" : PerformanceMonitor.Common.LongQueryResultText.Word(reader.GetString(17)) ?? "",
                    StatementText = reader.IsDBNull(18) ? "" : reader.GetString(18),
                    ObjectName = reader.IsDBNull(19) ? "" : reader.GetString(19),
                });
            }
        }

        return items;
    }
}

/// <summary>
/// One long-query completion grid row (#1496): a completed rpc/batch or an <c>attention</c> (a cancelled or timed-out query,
/// duration NULL because the attention event's duration is cancellation-handling time).
/// </summary>
public class LongQueryCompletionRow
{
    /// <summary>#5993: the row's query tag as a path ("Parent / Child"), or null. Set from the map after the read; the grid shows it.</summary>
    public string? QueryTag { get; set; }

    /// <summary>#5993: the row carries a key the "Assign query tag..." menu item can bind.</summary>
    public bool CanAssignQueryTag => Helpers.QueryTagGrid.TargetOf(this) != null;

    public DateTime CollectionTime { get; set; }
    public DateTime? EventTime { get; set; }
    public string EventType { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public int? SessionId { get; set; }
    public string ClientAppName { get; set; } = "";
    public int? ClientPid { get; set; }
    public string NtUserName { get; set; } = "";
    public string ServerPrincipalName { get; set; } = "";
    /// <summary>The stored <c>query_hash</c>, "" when the engine gave none (#5711: the trace's batch-level events carry 0).</summary>
    public string QueryHash { get; set; } = "";
    /// <summary>#5711: the key to group, filter or label by: the real hash, else a fingerprint of the scrubbed statement
    /// text, else "" (such a row joins no group).</summary>
    public string QueryIdentity => McpQueryIdentity ?? "";
    /// <summary>#5711 review: the same identity, NULL (not "") when the row has none, so the MCP wire says null like Darling does.</summary>
    public string? McpQueryIdentity => QueryHashIdentity.Identity(QueryHash, StatementText);
    public long? EventSequence { get; set; }
    public long? DurationMicroseconds { get; set; }
    public long? CpuTimeMicroseconds { get; set; }
    public long? PhysicalReads { get; set; }
    public long? LogicalReads { get; set; }
    public long? Writes { get; set; }
    public long? RowCountValue { get; set; }
    public string Result { get; set; } = "";
    public string StatementText { get; set; } = "";
    public string ObjectName { get; set; } = "";

    public string EventTimeLocal => ServerTimeHelper.FormatServerTime(EventTime);
    public string DurationFormatted => FormatMicroseconds(DurationMicroseconds);
    public string CpuFormatted => FormatMicroseconds(CpuTimeMicroseconds);

    /// <summary>An attention row is a cancelled/timed-out query — no runtime, secondary evidence.</summary>
    public bool IsAttention => string.Equals(EventType, "attention", StringComparison.OrdinalIgnoreCase);

    /// <summary>A completed event aborted mid-flight (client cancel / query timeout) — the row tints.</summary>
    public bool IsAborted => string.Equals(Result, "Abort", StringComparison.OrdinalIgnoreCase);

    private static string FormatMicroseconds(long? microseconds)
    {
        if (microseconds is not long us)
        {
            return "";
        }

        return us < 1_000_000
            ? $"{us / 1000.0:F0} ms"
            : $"{us / 1_000_000.0:F1} sec";
    }
}
