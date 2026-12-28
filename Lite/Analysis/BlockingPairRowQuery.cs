using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Shared pieces of the blocked-process-report pair-row query, so the drill-down, the BLOCKING_CHAIN fact and the viewer fetch
/// agree on the apex and on the column order <see cref="Read"/> depends on.
/// <see cref="SpidFilter"/> drops Lite's spid 0 for a missing blocker, which would otherwise become a phantom apex.
/// <see cref="LeadingColumns"/> holds ordinals 0-8. Only the SQL-text expressions (9-10) stay per query.
/// </summary>
internal static class BlockingPairRowQuery
{
    /// <summary>Ordinals 0-8 of the pair-row SELECT. Each query appends its own SQL-text expressions (9-10).</summary>
    public const string LeadingColumns = @"event_time,
    database_name,
    blocked_spid,
    blocked_last_tran_started,
    blocking_spid,
    blocking_last_tran_started,
    wait_time_ms,
    lock_mode,
    blocking_status";

    /// <summary>Ordinals 11-16: session identity for each side. Appended after the per-site SQL-text
    /// expressions so all three queries share one column order for <see cref="Read"/>. Lite denormalizes
    /// both sides, so unlike Dashboard the apex's identity is available too.</summary>
    public const string IdentityColumns = @"blocked_login_name,
    blocked_host_name,
    blocked_client_app,
    blocking_login_name,
    blocking_host_name,
    blocking_client_app";

    /// <summary>Ordinals 18-21: spid:ecid + monitor_loop + session scope (#13667), the reconstruction's session identity. Every
    /// pair-row site appends this after contentious_object (ordinal 17) so the shared <see cref="Read"/> sees
    /// one column order across all three call sites. The mark is filled by
    /// <see cref="Services.LocalDataService.SessionScopeAsync"/>.</summary>
    public const string TrailingIdentityColumns = @"blocked_ecid,
    blocking_ecid,
    monitor_loop,
    /*SCOPE:*/ AS session_scope";

    /// <summary>Append to the WHERE clause of every pair-row query (covers NULL and the 0 sentinel).</summary>
    public const string SpidFilter = @"AND blocking_spid IS NOT NULL
AND blocking_spid <> 0";

    /// <summary>#9340: append after <see cref="SpidFilter"/> to leave out a pair whose two sessions are both the monitor's own, so the
    /// row cap is spent on real blocking. Cut in the query: a filter applied in memory after the cap lets newer monitor-only rows push
    /// real pairs out of the read (#3641).</summary>
    public const string NotMonitorOnlyPairFilter = "AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate;

    public static BlockingPairRow Read(DbDataReader reader) => new()
    {
        EventTime = reader.IsDBNull(0) ? default : reader.GetDateTime(0),
        DatabaseName = reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
        BlockedSpid = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2)),
        BlockedTranStarted = reader.IsDBNull(3) ? null : reader.GetDateTime(3),
        BlockingSpid = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
        BlockingTranStarted = reader.IsDBNull(5) ? null : reader.GetDateTime(5),
        WaitTimeMs = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6)),
        LockMode = reader.IsDBNull(7) ? string.Empty : reader.GetString(7),
        BlockingStatus = reader.IsDBNull(8) ? string.Empty : reader.GetString(8),
        BlockedSqlText = reader.IsDBNull(9) ? string.Empty : reader.GetString(9),
        BlockingSqlText = reader.IsDBNull(10) ? string.Empty : reader.GetString(10),
        BlockedLoginName = reader.IsDBNull(11) ? string.Empty : reader.GetString(11),
        BlockedHostName = reader.IsDBNull(12) ? string.Empty : reader.GetString(12),
        BlockedClientApp = reader.IsDBNull(13) ? string.Empty : reader.GetString(13),
        BlockingLoginName = reader.IsDBNull(14) ? string.Empty : reader.GetString(14),
        BlockingHostName = reader.IsDBNull(15) ? string.Empty : reader.GetString(15),
        BlockingClientApp = reader.IsDBNull(16) ? string.Empty : reader.GetString(16),
        // Ordinal 17: the contended object (every pair-row site appends contentious_object after IdentityColumns).
        ContentiousObject = reader.IsDBNull(17) ? string.Empty : reader.GetString(17),
        // 18-21: spid:ecid + monitor_loop + session scope (every site appends TrailingIdentityColumns after contentious_object).
        BlockedEcid = reader.IsDBNull(18) ? 0 : Convert.ToInt32(reader.GetValue(18)),
        BlockingEcid = reader.IsDBNull(19) ? 0 : Convert.ToInt32(reader.GetValue(19)),
        MonitorLoop = reader.IsDBNull(20) ? (int?)null : Convert.ToInt32(reader.GetValue(20)),
        SessionScope = reader.GetString(21)
    };

    /// <summary>
    /// Long conversion that accepts the <see cref="BigInteger"/> DuckDB returns for wide or aggregate values,
    /// which is not <see cref="IConvertible"/>, so plain Convert.ToInt64 throws.
    /// </summary>
    public static long ToInt64(object value)
    {
        if (value is BigInteger bi)
            return (long)bi;
        return Convert.ToInt64(value);
    }

    /// <summary>
    /// Merges DMV-snapshot pair-rows (the always-on blocking fallback, v_dmv_blocking_snapshots) for the window into
    /// <paramref name="rows"/>, BPR-preferred (<see cref="BlockingPairRowMerge"/>). The factory lets the caller use the
    /// read lock it holds.
    /// #2443: the token is required so a caller on the analysis pass cannot skip it. The viewer has no pass to abandon
    /// and says so at its call site.
    /// <paramref name="excludeMonitorOnlyPairs"/> cuts a pair of two monitor sessions before the cap (#9340).
    /// <paramref name="separateDatabases"/> are cut there too (<see cref="SeparatelyMonitoredScope.BprFilter"/>, list
    /// from $4), only with that flag (#9346).
    /// <paramref name="sessionScope"/> is the server's <see cref="Services.LocalDataService.SessionScopeAsync"/>, taken before the read lock.
    /// A <paramref name="plan"/> for <c>dmv_blocking_snapshots</c> at the window start reads the hot table alone for a
    /// window newer than the archive (#7256): <c>event_time</c> is the collection time. Null reads the view.
    /// </summary>
    internal static async Task AppendDmvSnapshotRowsAsync(
        Func<DuckDBCommand> createCommand, List<BlockingPairRow> rows, int serverId, DateTime start, DateTime end, Func<string, string> sessionScope,
        CancellationToken cancellationToken, bool includeText = true, ArchiveReadPlan? plan = null, bool excludeMonitorOnlyPairs = false,
        IReadOnlyList<string>? separateDatabases = null)
    {
        var separate = excludeMonitorOnlyPairs ? separateDatabases : null;
        var dmv = new List<BlockingPairRow>();
        using (var cmd = createCommand())
        {
            /* #5361: includeText false is the drill-down's text-free read (empty text, fetched afterwards for the
               levels it shows); the fact collector and the viewer keep the whole text. */
            var textColumns = includeText
                ? "blocked_sql_text, blocking_sql_text"
                : "''::VARCHAR AS blocked_sql_text, ''::VARCHAR AS blocking_sql_text";
            var sql = $@"
SELECT
    {LeadingColumns},
    {textColumns},
    {IdentityColumns},
    contentious_object,
    {TrailingIdentityColumns}
FROM v_dmv_blocking_snapshots
WHERE server_id = $1 AND event_time >= $2 AND event_time <= $3
{SpidFilter}
{(excludeMonitorOnlyPairs ? NotMonitorOnlyPairFilter : string.Empty)}
{SeparatelyMonitoredScope.BprFilter(separate, 4)}
ORDER BY event_time DESC
LIMIT 5000";
            sql = sessionScope(sql);
            cmd.CommandText = plan is null ? sql : plan.Apply(sql);
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            SeparatelyMonitoredScope.AddParameters(cmd, separate);

            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
                dmv.Add(Read(reader));
        }

        BlockingPairRowMerge.MergeInto(rows, dmv);
    }

    /// <summary>The most levels one text read asks for: each key is six parameters, and a long OR/IN list is slow to plan.</summary>
    private const int ChainLevelTextBatch = 200;

    /// <summary>
    /// Reads whole statement text for the pair-rows behind a drill-down's chain levels (#5361), by event key, from
    /// blocked process reports (<paramref name="dmvSource"/> false, via <see cref="StoredEventCopies"/>) or DMV
    /// snapshots. NULL reads as empty text and a missing spid or ecid as 0, like <see cref="Read"/>. A vanished key is
    /// absent. Of several rows for a key the longest wait is read, the one the reconstruction keeps.
    /// #7256: a <paramref name="plan"/> applies to the DMV source only, with keys from its window. The report source
    /// stays on the view because first-copy semantics need the whole archive.
    /// </summary>
    internal static async Task<Dictionary<PairRowKey, (string BlockedSql, string BlockingSql)>> ReadChainLevelTextAsync(
        Func<DuckDBCommand> createCommand, bool dmvSource, int serverId, IReadOnlyCollection<PairRowKey> keys,
        Func<string, string> sessionScope, CancellationToken cancellationToken, ArchiveReadPlan? plan = null)
    {
        var text = new Dictionary<PairRowKey, (string BlockedSql, string BlockingSql)>();
        var list = keys.ToList();
        for (var offset = 0; offset < list.Count; offset += ChainLevelTextBatch)
        {
            var batch = list.GetRange(offset, Math.Min(ChainLevelTextBatch, list.Count - offset));
            using var cmd = createCommand();
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = batch.Min(k => k.EventTime) });
            cmd.Parameters.Add(new DuckDBParameter { Value = batch.Max(k => k.EventTime) });
            var tuples = new List<string>(batch.Count);
            var next = 4;
            foreach (var key in batch)
            {
                tuples.Add($"(${next}::TIMESTAMP, ${next + 1}::INTEGER, ${next + 2}::INTEGER, ${next + 3}::INTEGER, ${next + 4}::INTEGER, ${next + 5}::VARCHAR)");
                next += 6;
                cmd.Parameters.Add(new DuckDBParameter { Value = key.EventTime });
                cmd.Parameters.Add(new DuckDBParameter { Value = key.BlockedSpid });
                cmd.Parameters.Add(new DuckDBParameter { Value = key.BlockedEcid });
                cmd.Parameters.Add(new DuckDBParameter { Value = key.BlockingSpid });
                cmd.Parameters.Add(new DuckDBParameter { Value = key.BlockingEcid });
                cmd.Parameters.Add(new DuckDBParameter { Value = key.Scope });
            }

            var where = "server_id = $1 AND event_time >= $2 AND event_time <= $3 AND "
                + "(event_time, COALESCE(blocked_spid, 0), COALESCE(blocked_ecid, 0), blocking_spid, COALESCE(blocking_ecid, 0), /*SCOPE:*/) IN ("
                + string.Join(", ", tuples) + ")";
            var source = dmvSource
                ? $"v_dmv_blocking_snapshots WHERE {where}"
                : $"{StoredEventCopies.BlockedProcessReports(where)} AS ev";
            var sql = $@"
SELECT
    event_time,
    COALESCE(blocked_spid, 0),
    COALESCE(blocked_ecid, 0),
    blocking_spid,
    COALESCE(blocking_ecid, 0),
    blocked_sql_text,
    blocking_sql_text,
    /*SCOPE:*/ AS session_scope
FROM {source}
ORDER BY wait_time_ms DESC NULLS LAST";
            sql = sessionScope(sql);
            cmd.CommandText = dmvSource && plan is not null ? plan.Apply(sql) : sql;

            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var key = new PairRowKey(
                    reader.GetDateTime(0), Convert.ToInt32(reader.GetValue(1)), Convert.ToInt32(reader.GetValue(2)),
                    Convert.ToInt32(reader.GetValue(3)), Convert.ToInt32(reader.GetValue(4)), reader.GetString(7));
                /* Longest wait first, so TryAdd keeps that row. */
                text.TryAdd(key, (reader.IsDBNull(5) ? string.Empty : reader.GetString(5),
                    reader.IsDBNull(6) ? string.Empty : reader.GetString(6)));
            }
        }

        return text;
    }
}
