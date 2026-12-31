/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Shared pieces of the blocked-process-report pair-row query that rebuilds blocking chains: Lite's <c>BlockingPairRowQuery</c>
/// on Npgsql, with byte-identical SQL fragments and reader mapping. <see cref="SpidFilter"/> drops the missing-blocker
/// sentinel (spid 0). <see cref="LeadingColumns"/> owns ordinals 0-8, and each query adds 9-10. DateTimes bind naive-UTC
/// Kind-Unspecified.
/// </summary>
internal static class PgBlockingPairRowQuery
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
    /// expressions so all consumers share one column order for <see cref="Read"/>. The store
    /// denormalizes both sides (Lite's shape), so the apex's identity is available too.</summary>
    public const string IdentityColumns = @"blocked_login_name,
    blocked_host_name,
    blocked_client_app,
    blocking_login_name,
    blocking_host_name,
    blocking_client_app";

    /// <summary>Ordinals 18-21: spid:ecid + monitor_loop + session scope (#13667), the reconstruction's session identity. Every
    /// pair-row site appends this after contentious_object (ordinal 17) so the shared <see cref="Read"/> sees
    /// one column order across all call sites.</summary>
    public const string TrailingIdentityColumns = @"blocked_ecid,
    blocking_ecid,
    monitor_loop,
    " + SnapshotSessionScope.OfRowUnqualified + " AS session_scope";

    /// <summary>Append to the WHERE clause of every pair-row query (covers NULL and the 0 sentinel).</summary>
    public const string SpidFilter = @"AND blocking_spid IS NOT NULL
AND blocking_spid <> 0";

    /// <summary>#9340: append after <see cref="SpidFilter"/> to leave out a pair whose two sessions are both the monitor's own, so the
    /// row cap is spent on real blocking. Cut in the query: a filter applied in memory after the cap lets newer monitor-only rows push
    /// real pairs out of the read (#3641).</summary>
    public const string NotMonitorOnlyPairFilter = "AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate;

    /// <summary>#9346: a master target leaves out the pairs of databases monitored as their own targets, cut in the query before the row
    /// cap like <see cref="NotMonitorOnlyPairFilter"/>: a filter applied in memory after the cap lets 5,000 newer pairs of a separately
    /// monitored database push the master's own pairs out of the read. The list is the text array at the named parameter; a pair with no
    /// database stays. The blocked-process-report reads take the list after their collection_time floor ($4), so it is $5.</summary>
    public const string SeparateDatabasesBprFilter = "AND (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($5::text[]) x)))";

    /// <summary>The same rule for the DMV-snapshot read, which has no floor, so its list is $4.</summary>
    public const string SeparateDatabasesDmvFilter = "AND (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x)))";

    /// <summary>
    /// The window pair-row read the block-chain views feed <see cref="BlockingChainReconstructor"/> (the Viewer's grid menu and the
    /// web's Block chain action, #6292). <see cref="SpidFilter"/> drops the missing-blocker sentinel. $1 server_id, $2/$3 the
    /// event-time window, $4 the <see cref="EventWindowFloor"/> for $2: <c>v_blocked_process_reports</c> is a hypertable partitioned
    /// on <c>collection_time</c>, so the floor lets the planner skip older chunks without dropping a row (#4229).
    /// </summary>
    public const string WindowRowsSql = $@"
        SELECT
            {LeadingColumns},
            blocked_sql_text, blocking_sql_text,
            {IdentityColumns},
            contentious_object,
            {TrailingIdentityColumns}
        FROM v_blocked_process_reports
        WHERE server_id = $1 AND event_time >= $2 AND event_time <= $3
        AND   collection_time >= $4
        {SpidFilter}
        ORDER BY event_time DESC
        LIMIT 5000";

    /// <summary>The DMV-snapshot fallback fetch (see <see cref="AppendDmvSnapshotRowsAsync"/>) —
    /// Lite's query text verbatim, exposed const for the ungated dialect pins.</summary>
    public const string DmvSnapshotSql = $@"
SELECT
    {LeadingColumns},
    blocked_sql_text, blocking_sql_text,
    {IdentityColumns},
    contentious_object,
    {TrailingIdentityColumns}{DmvSnapshotTail}";

    /// <summary>The same fetch with an empty string where each statement text is (#5361): the drill-down reads the
    /// pair-rows without the text, reconstructs, and then reads the whole text of only the levels it shows
    /// (<see cref="DmvChainLevelTextSql"/>). Every other column and the column order are <see cref="DmvSnapshotSql"/>'s,
    /// so <see cref="Read"/> maps it unchanged.</summary>
    public const string DmvSnapshotTextFreeSql = $@"
SELECT
    {LeadingColumns},
    ''::text AS blocked_sql_text, ''::text AS blocking_sql_text,
    {IdentityColumns},
    contentious_object,
    {TrailingIdentityColumns}{DmvSnapshotTail}";

    private const string DmvSnapshotTail = $@"
FROM v_dmv_blocking_snapshots
WHERE server_id = $1 AND event_time >= $2 AND event_time <= $3
{SpidFilter}
ORDER BY event_time DESC
LIMIT 5000";

    /// <summary><see cref="DmvSnapshotSql"/> with the monitor-only pairs cut before the cap (#9340): what the BLOCKING_CHAIN fact reads.</summary>
    public const string DmvSnapshotNotMonitorOnlySql = $@"
SELECT
    {LeadingColumns},
    blocked_sql_text, blocking_sql_text,
    {IdentityColumns},
    contentious_object,
    {TrailingIdentityColumns}{DmvSnapshotNotMonitorOnlyTail}";

    /// <summary><see cref="DmvSnapshotTextFreeSql"/> with the monitor-only pairs cut before the cap (#9340): what the BLOCKING_CHAIN drill-down reads.</summary>
    public const string DmvSnapshotTextFreeNotMonitorOnlySql = $@"
SELECT
    {LeadingColumns},
    ''::text AS blocked_sql_text, ''::text AS blocking_sql_text,
    {IdentityColumns},
    contentious_object,
    {TrailingIdentityColumns}{DmvSnapshotNotMonitorOnlyTail}";

    /// <summary><see cref="DmvSnapshotNotMonitorOnlySql"/> with the separately monitored databases also cut before the cap (#9346); the list is $4.</summary>
    public const string DmvSnapshotNotMonitorOnlySeparateSql = $@"
SELECT
    {LeadingColumns},
    blocked_sql_text, blocking_sql_text,
    {IdentityColumns},
    contentious_object,
    {TrailingIdentityColumns}{DmvSnapshotNotMonitorOnlySeparateTail}";

    /// <summary><see cref="DmvSnapshotTextFreeNotMonitorOnlySql"/> with the separately monitored databases also cut before the cap (#9346); the list is $4.</summary>
    public const string DmvSnapshotTextFreeNotMonitorOnlySeparateSql = $@"
SELECT
    {LeadingColumns},
    ''::text AS blocked_sql_text, ''::text AS blocking_sql_text,
    {IdentityColumns},
    contentious_object,
    {TrailingIdentityColumns}{DmvSnapshotNotMonitorOnlySeparateTail}";

    private const string DmvSnapshotNotMonitorOnlySeparateTail = $@"
FROM v_dmv_blocking_snapshots
WHERE server_id = $1 AND event_time >= $2 AND event_time <= $3
{SpidFilter}
{NotMonitorOnlyPairFilter}
{SeparateDatabasesDmvFilter}
ORDER BY event_time DESC
LIMIT 5000";

    private const string DmvSnapshotNotMonitorOnlyTail = $@"
FROM v_dmv_blocking_snapshots
WHERE server_id = $1 AND event_time >= $2 AND event_time <= $3
{SpidFilter}
{NotMonitorOnlyPairFilter}
ORDER BY event_time DESC
LIMIT 5000";

    /* #5361: the whole statement text of the pair-rows a chain's levels were built from, by event key. $1 is the
       server and $2 to $7 are the keys' event times, spid:ecid pairs and session scopes as parallel arrays; the blocked-process
       report read also takes the collection_time floor the pair-row read used, as $8, so it prunes the same chunks.
       A missing spid or ecid reads as 0 on both sides, exactly as Read maps it (blocking_spid is never NULL: the
       pair-row read filters it). Rows of one key are the same event; when more than one is stored, the one with the
       longest wait is read, which is the row the reconstruction keeps for an edge. */
    private const string ChainLevelTextHead = $@"
SELECT DISTINCT ON (v.event_time, COALESCE(v.blocked_spid, 0), COALESCE(v.blocked_ecid, 0), v.blocking_spid, COALESCE(v.blocking_ecid, 0), session_scope)
    v.event_time,
    COALESCE(v.blocked_spid, 0) AS blocked_spid,
    COALESCE(v.blocked_ecid, 0) AS blocked_ecid,
    v.blocking_spid,
    COALESCE(v.blocking_ecid, 0) AS blocking_ecid,
    v.blocked_sql_text,
    v.blocking_sql_text,
    {SnapshotSessionScope.OfRowV} AS session_scope
FROM ";

    private const string ChainLevelTextJoin = $@" AS v
JOIN unnest($2::timestamp[], $3::int[], $4::int[], $5::int[], $6::int[], $7::text[])
    AS k(event_time, blocked_spid, blocked_ecid, blocking_spid, blocking_ecid, key_scope)
  ON  v.event_time = k.event_time
  AND v.blocking_spid = k.blocking_spid
  AND COALESCE(v.blocked_spid, 0) = k.blocked_spid
  AND COALESCE(v.blocked_ecid, 0) = k.blocked_ecid
  AND COALESCE(v.blocking_ecid, 0) = k.blocking_ecid
  AND {SnapshotSessionScope.OfRowV} = k.key_scope
WHERE v.server_id = $1";

    private const string ChainLevelTextTail = @"
ORDER BY v.event_time, COALESCE(v.blocked_spid, 0), COALESCE(v.blocked_ecid, 0), v.blocking_spid, COALESCE(v.blocking_ecid, 0), session_scope,
    v.wait_time_ms DESC NULLS LAST";

    /// <summary>The whole statement text of the blocked-process-report pair-rows behind a chain's levels (#5361).</summary>
    public const string BprChainLevelTextSql = $@"{ChainLevelTextHead}v_blocked_process_reports{ChainLevelTextJoin}
AND   v.collection_time >= $8{ChainLevelTextTail}";

    /// <summary>The whole statement text of the DMV-snapshot pair-rows behind a chain's levels (#5361).</summary>
    public const string DmvChainLevelTextSql = $@"{ChainLevelTextHead}v_dmv_blocking_snapshots{ChainLevelTextJoin}{ChainLevelTextTail}";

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
    /// Long conversion for aggregate reads, the single home for the idiom every Darling numeric reader uses (PgFactCollector
    /// delegates here). Unlike Lite's, there is no BigInteger branch: Npgsql never boxes aggregates as BigInteger, and
    /// <c>Convert.ToInt64</c> handles the decimal Postgres returns for <c>SUM(bigint)</c>.
    /// </summary>
    public static long ToInt64(object value) => Convert.ToInt64(value);

    /// <summary>
    /// Merges DMV-snapshot pair-rows (the always-on blocking fallback) into <paramref name="rows"/>, BPR-preferred
    /// (<see cref="BlockingPairRowMerge"/>), read from v_dmv_blocking_snapshots so <see cref="Read"/> maps them.
    /// <para>#2443: the token is required, not defaulted, so an analysis-pass caller cannot omit it.</para>
    /// <para>#9340: <paramref name="excludeMonitorOnlyPairs"/> drops monitor-only pairs inside the read, before its cap (the viewer
    /// keeps them). #9346: <paramref name="separateDatabases"/>, a master target's separately monitored databases, are cut there
    /// too, only with that flag.</para>
    /// <para><b>#2874: <paramref name="createCommand"/> MUST return a command that already carries a <c>CommandTimeout</c></b>, or
    /// it inherits Npgsql's 30 s default. The three callers have different budgets, so each sets it.</para>
    /// </summary>
    internal static async Task AppendDmvSnapshotRowsAsync(
        Func<NpgsqlCommand> createCommand, List<BlockingPairRow> rows, int serverId, DateTime start, DateTime end,
        CancellationToken cancellationToken, bool includeText = true, bool excludeMonitorOnlyPairs = false,
        IReadOnlyList<string>? separateDatabases = null)
    {
        var separate = excludeMonitorOnlyPairs && separateDatabases is { Count: > 0 } ? separateDatabases.ToArray() : null;
        var dmv = new List<BlockingPairRow>();
        using (var cmd = createCommand())
        {
            /* #5361: includeText false is the drill-down's text-free read (empty text, fetched afterwards for the levels it
               shows); the fact collector and the viewer keep the whole text. */
            cmd.CommandText = (includeText, excludeMonitorOnlyPairs, separate is not null) switch
            {
                (true, false, _) => DmvSnapshotSql,
                (false, false, _) => DmvSnapshotTextFreeSql,
                (true, true, false) => DmvSnapshotNotMonitorOnlySql,
                (false, true, false) => DmvSnapshotTextFreeNotMonitorOnlySql,
                (true, true, true) => DmvSnapshotNotMonitorOnlySeparateSql,
                (false, true, true) => DmvSnapshotTextFreeNotMonitorOnlySeparateSql
            };
            cmd.Parameters.AddWithValue(serverId);
            cmd.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            cmd.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            if (separate is not null) cmd.Parameters.AddWithValue(separate);

            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
                dmv.Add(Read(reader));
        }

        BlockingPairRowMerge.MergeInto(rows, dmv);
    }

    /// <summary>
    /// Reads the whole statement text of the pair-rows behind the chain levels a drill-down shows (#5361), by event key, from one
    /// source: <paramref name="sql"/> is <see cref="BprChainLevelTextSql"/> (pass the pair-row read's <paramref name="collectedFrom"/>
    /// floor) or <see cref="DmvChainLevelTextSql"/> (pass null). NULL reads as empty text as <see cref="Read"/> does, and a key whose
    /// row is gone is absent. One round trip: the keys travel as parallel arrays.
    /// </summary>
    internal static async Task<Dictionary<PairRowKey, (string BlockedSql, string BlockingSql)>> ReadChainLevelTextAsync(
        NpgsqlConnection connection, string sql, int serverId, IReadOnlyCollection<PairRowKey> keys,
        DateTime? collectedFrom, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var text = new Dictionary<PairRowKey, (string BlockedSql, string BlockingSql)>();
        if (keys.Count == 0)
            return text;

        using var cmd = new NpgsqlCommand(sql, connection) { CommandTimeout = commandTimeoutSeconds };
        cmd.Parameters.AddWithValue(serverId);
        cmd.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
            Value = keys.Select(k => DateTime.SpecifyKind(k.EventTime, DateTimeKind.Unspecified)).ToArray()
        });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = keys.Select(k => k.BlockedSpid).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = keys.Select(k => k.BlockedEcid).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = keys.Select(k => k.BlockingSpid).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = keys.Select(k => k.BlockingEcid).ToArray() });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = keys.Select(k => k.Scope).ToArray() });
        if (collectedFrom is { } floor)
            cmd.Parameters.AddWithValue(DateTime.SpecifyKind(floor, DateTimeKind.Unspecified));

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var key = new PairRowKey(
                reader.GetDateTime(0), Convert.ToInt32(reader.GetValue(1)), Convert.ToInt32(reader.GetValue(2)),
                Convert.ToInt32(reader.GetValue(3)), Convert.ToInt32(reader.GetValue(4)), reader.GetString(7));
            text[key] = (reader.IsDBNull(5) ? string.Empty : reader.GetString(5), reader.IsDBNull(6) ? string.Empty : reader.GetString(6));
        }

        return text;
    }
}
