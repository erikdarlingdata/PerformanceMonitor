/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The DuckDB reads of the Wait Pile-up alert (#10153), the twins of <c>DarlingAlertReadAdapter.GetWaitPileupWindowAsync</c> and
/// <c>GetWaitPileupRequestsAsync</c>. They return the runs and per-collection counts as stored, and
/// <see cref="WaitPileupEvaluator.Read"/> does the matching, exclusion and judging.
/// </summary>
public sealed partial class LocalDataService
{
    /// <summary>The successful <c>query_snapshots</c> runs since $2, newest first. $1 server_id, $2 the naive-UTC floor. Lite logs a run when it
    /// starts, so the log time is the run's start and one floor serves.</summary>
    public static readonly string WaitPileupRunsSql = $"""
SELECT DISTINCT collection_time
FROM v_collection_log
WHERE server_id = $1
AND   collection_time >= $2
AND   collector_name = '{WaitPileupEvaluator.CollectorName}'
AND   status = '{AttentionWindowSql.SuccessStatus}'
ORDER BY collection_time DESC
""";

    /// <summary>
    /// The snapshot rows since $2 that were waiting, per (collection_time, trimmed wait_type, database_name). System sessions
    /// (<c>session_id &lt;= 50</c>) and the monitor's own sessions are left out, as in Darling's <c>WaitPileupCountsSql</c>.
    /// </summary>
    public static readonly string WaitPileupCountsSql = $"""
SELECT
    collection_time,
    trim(wait_type) AS wait_type,
    database_name,
    CAST(COUNT(*) AS INTEGER) AS requests
FROM v_query_snapshots
WHERE server_id = $1
AND   collection_time >= $2
AND   session_id > 50
AND   wait_type IS NOT NULL
AND   trim(wait_type) <> ''{MonitorSnapshotClause("program_name", includeMonitor: false)}
GROUP BY collection_time, trim(wait_type), database_name
""";

    /// <summary>
    /// The runs since <paramref name="now"/> less <paramref name="lookbackMinutes"/>, and the counts from <see cref="WaitPileupEvaluator.CountsFloor"/>
    /// on (none when null), so the counts read takes only the collections the rule at <paramref name="windowMinutes"/> judges (#10153).
    /// </summary>
    public async Task<WaitPileupWindow> GetWaitPileupWindowAsync(int serverId, int lookbackMinutes, DateTime now, int windowMinutes)
    {
        var floor = now.AddMinutes(-lookbackMinutes);

        var runs = new List<DateTime>();
        using (var connection = await OpenConnectionAsync())
        using (var command = connection.CreateCommand())
        {
            command.CommandText = WaitPileupRunsSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = floor });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                runs.Add(reader.GetDateTime(0));
            }
        }

        /* Only the collections the rule can match: from the oldest judged run less the match tolerance. No evaluation, no counts read. */
        var partialPasses = SnapshotPassReach.Shared.PartialPasses(serverId);
        var countsFloor = WaitPileupEvaluator.CountsFloor(runs, now, windowMinutes, partialPasses);
        if (countsFloor is null)
        {
            return runs.Count == 0 ? WaitPileupWindow.Empty : new WaitPileupWindow(runs, Array.Empty<WaitPileupCount>());
        }

        var countsFrom = countsFloor.Value;

        /* #7256: a floor newer than the newest archived snapshot reads the hot table alone. The read can run twice, so it keeps no state outside its return value. */
        var counts = await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", countsFrom, ReadCountsAsync, CancellationToken.None);

        return runs.Count == 0 && counts.Count == 0 ? WaitPileupWindow.Empty : new WaitPileupWindow(runs, counts, partialPasses);

        async Task<List<WaitPileupCount>> ReadCountsAsync(string relation)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = WaitPileupCountsSql.Replace("v_query_snapshots", relation, StringComparison.Ordinal);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = countsFrom });

            var rows = new List<WaitPileupCount>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                rows.Add(new WaitPileupCount(
                    reader.GetDateTime(0),
                    reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.GetInt32(3)));
            }

            return rows;
        }
    }

    /// <summary>
    /// The card's requests: rows of the snapshot collection <paramref name="collectionTimeUtc"/> whose trimmed wait type is in
    /// <paramref name="waitTypes"/>, longest elapsed first, at most <paramref name="maxRows"/> per wait type.
    /// Rows in <paramref name="excludedDatabases"/> are dropped in the query, ahead of the cap, so the cap counts only rows the card can show (#10752).
    /// </summary>
    public Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsAsync(
        int serverId, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows) =>
        ReadWaitPileupRequestsAsync(serverId, collectionTimeUtc, waitTypes, excludedDatabases, null, maxRows);

    /// <summary>
    /// The same rows for only the wait type and database <paramref name="pairs"/> of an older collection (#13775), filtered ahead of the cap.
    /// An excluded database is never a pair.
    /// </summary>
    public Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupCaptureRequestsAsync(
        int serverId, DateTime collectionTimeUtc, IReadOnlyList<WaitPileupPair> pairs, int maxRows) =>
        ReadWaitPileupRequestsAsync(
            serverId, collectionTimeUtc, pairs.Select(p => p.WaitType).Distinct(StringComparer.Ordinal).ToList(), Array.Empty<string>(), pairs, maxRows);

    private async Task<IReadOnlyList<WaitPileupRequest>> ReadWaitPileupRequestsAsync(
        int serverId, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases,
        IReadOnlyList<WaitPileupPair>? pairs, int maxRows)
    {
        if (waitTypes.Count == 0)
        {
            return Array.Empty<WaitPileupRequest>();
        }

        return await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", collectionTimeUtc, ReadAsync, CancellationToken.None);

        async Task<IReadOnlyList<WaitPileupRequest>> ReadAsync(string relation)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();

            var waitClause = BuildDbInClause(waitTypes.Select(w => w.Trim()).ToList(), "trim(wait_type)", 3, out var waitValues);
            var limitIndex = 3 + waitValues.Count;
            /* #10752: the excluded databases go in the query, ahead of the cap. The builder's database operands bind after the limit. */
            var exclusionSql = LongRunningQueryExclusions.None.BuildSqlPredicates(
                "program_name", "login_name", "database_name", excludedDatabases, firstParameterOrdinal: limitIndex + 1);
            var pairIndex = limitIndex + 1 + exclusionSql.Operands.Count;
            var pairClause = pairs is null
                ? ""
                : $"\n    AND   ({string.Join(" OR ", pairs.Select((_, i) => $"(trim(wait_type) = ${pairIndex + (2 * i)} AND database_name = ${pairIndex + (2 * i) + 1})"))})";
            command.CommandText = $"""
SELECT
    wait_type,
    database_name,
    login_name,
    program_name,
    query_hash,
    query_text,
    total_elapsed_time_ms
FROM (
    SELECT
        trim(wait_type) AS wait_type,
        database_name,
        login_name,
        program_name,
        query_hash,
        query_text,
        total_elapsed_time_ms,
        row_number() OVER (PARTITION BY trim(wait_type) ORDER BY total_elapsed_time_ms DESC NULLS LAST, session_id) AS wait_rank
    FROM {relation}
    WHERE server_id = $1
    AND   collection_time = $2
    AND   session_id > 50{waitClause}{MonitorSnapshotClause("program_name", includeMonitor: false)}
    AND   NOT {exclusionSql.DatabasePredicate}{pairClause}
) AS ranked
WHERE wait_rank <= ${limitIndex}
ORDER BY wait_type, wait_rank
""";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = collectionTimeUtc });
            foreach (var value in waitValues)
            {
                command.Parameters.Add(new DuckDBParameter { Value = value });
            }

            command.Parameters.Add(new DuckDBParameter { Value = Math.Clamp(maxRows, 1, 1000) });
            foreach (var operand in exclusionSql.Operands)
            {
                command.Parameters.Add(new DuckDBParameter { Value = operand });
            }

            foreach (var pair in pairs ?? [])
            {
                command.Parameters.Add(new DuckDBParameter { Value = pair.WaitType.Trim() });
                command.Parameters.Add(new DuckDBParameter { Value = pair.DatabaseName });
            }

            var requests = new List<WaitPileupRequest>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                requests.Add(new WaitPileupRequest(
                    reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4),
                    /* The whole statement is judged, then cut to the alert's preview length, as in Darling's read (#5320). */
                    reader.IsDBNull(5) ? null : McpHelpers.StatementPreview(reader.GetString(5), WaitPileupStatementPreviewLength),
                    reader.IsDBNull(6) ? 0 : reader.GetInt64(6)));
            }

            return requests;
        }
    }

    /// <summary>The same preview length as Darling's <c>DarlingAlertReadAdapter.AlertStatementPreviewLength</c>.</summary>
    internal const int WaitPileupStatementPreviewLength = 300;
}
