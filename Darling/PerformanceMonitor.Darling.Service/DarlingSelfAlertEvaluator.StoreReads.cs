/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The reads of the store the alerts judge from, with their SQL text and read names (#12489).
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /* ---------------- store reads ---------------- */

    /* #3854: the name each of these reads is given AT THE SEAM is the same one its condition's catch arm
       records a failure under, taken from one constant rather than spelled twice — so a read cannot carry
       one name into the retry count and a different one into the failure count, which is the two-spellings
       hazard AlertReadFailureSurfaceTests pins for the per-server bucket. The granularity is the CATCH
       arm's, not the method's: the agent condition issues two reads inside one try and the AG condition
       two, so each pair shares its condition's name exactly as its failures already do. */

    /// <summary>The counter's name for the collection-stopped condition's read (#3013's spelling).</summary>
    internal const string CollectionSignalsReadName = "collection-health self-alert";

    /// <summary>The counter's name for the capture-down condition's read.</summary>
    internal const string MissingCaptureSessionsReadName = "capture-down self-alert";
    internal const string CaptureDownEngineReadName = "capture-down engine facts";

    /// <summary>
    /// The counter's name for the agent-not-running condition's TWO reads — the latest status and the
    /// ever-seen-running capability probe share it because they share one catch arm and one condition.
    /// </summary>
    internal const string AgentStatusReadName = "agent-not-running self-alert";

    /// <summary>
    /// The counter's name for the Availability-Group condition's TWO reads, on the same reasoning: the
    /// replica grain and the database grain are separately freshness-gated but failure-isolated together.
    /// </summary>
    internal const string AgStateReadName = "Availability-Group self-alert";

    /// <summary>The counter's name for the Raw Purge Over Horizon condition's last-purge-record read (#4391).</summary>
    internal const string RawPurgeOverHorizonReadName = "raw purge over horizon self-alert";

    /// <summary>
    /// One round trip for the collection-stopped signals: the newest SUCCESS/SKIPPED time across the server's collectors
    /// (a SKIPPED is a healthy no-op, matching the viewer's GetCollectionHealthAsync), plus the run count and success
    /// count over the most recent <paramref name="recentWindow"/> logged runs (the consecutive-failure fast path).
    ///
    /// <para>#3496: the recent-N subqueries order by <c>collection_time DESC, log_id DESC</c>, and the time column must
    /// stay FIRST. <c>collection_log</c> is a hypertable partitioned on <c>collection_time</c> with no index on
    /// <c>log_id</c>, so <c>ORDER BY log_id DESC</c> forced every chunk to be decompressed into a top-N sort. Ordering by
    /// the partition column lets ChunkAppend stop at the newest chunks whatever the retention horizon. <c>log_id</c>
    /// stays as the tiebreak within one instant, and the two orders agree per server (<c>CollectionIdGenerator</c> is
    /// process-monotonic, re-seeded forward from the clock across restarts). The <c>MAX(collection_time)</c> arm is the
    /// control and stays as is. The alert pass command deadline derives from a measured worst case of this read
    /// (<see cref="DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds"/>).</para>
    /// </summary>
    internal Task<(DateTime? LastSuccessUtc, int RecentRunCount, int RecentSuccessCount)> ReadCollectionSignalsAsync(
        NpgsqlDataSource postgres, int serverId, int recentWindow, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadCollectionSignalsCoreAsync(postgres, serverId, recentWindow, token),
            serverId, CollectionSignalsReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<(DateTime? LastSuccessUtc, int RecentRunCount, int RecentSuccessCount)> ReadCollectionSignalsCoreAsync(
        NpgsqlDataSource postgres, int serverId, int recentWindow, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        using var command = new NpgsqlCommand($@"
SELECT
    (SELECT MAX(collection_time)
     FROM collection_log
     WHERE server_id = $1
     AND   {CollectionCycleRow.NotCycleRowSql}
     AND   status IN ('SUCCESS', 'SKIPPED'))                                        AS last_success,
    (SELECT COUNT(*)
     FROM (SELECT log_id FROM collection_log WHERE server_id = $1 AND {CollectionCycleRow.NotCycleRowSql} ORDER BY collection_time DESC, log_id DESC LIMIT $2) r) AS recent_runs,
    (SELECT COUNT(*)
     FROM (SELECT status FROM collection_log WHERE server_id = $1 AND {CollectionCycleRow.NotCycleRowSql} ORDER BY collection_time DESC, log_id DESC LIMIT $2) r
     WHERE r.status IN ('SUCCESS', 'SKIPPED'))                                       AS recent_success", connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(recentWindow);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, 0, 0);
        }

        DateTime? lastSuccess = reader.IsDBNull(0)
            ? null
            : DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
        int recentRuns = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture);
        int recentSuccess = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture);
        return (lastSuccess, recentRuns, recentSuccess);
    }

    /// <summary>The shipped capture-down statement, a constant so the #3597 pins and the gated plan test read
    /// the text the method executes rather than a copy of it.</summary>
    internal const string MissingCaptureSessionsSql = @"
SELECT x.collector_name
FROM
(
    (SELECT cl.collector_name, cl.status
     FROM collection_log AS cl
     WHERE cl.server_id = $1
     AND   cl.collector_name = 'deadlocks'
     ORDER BY cl.collection_time DESC
     LIMIT 1)
    UNION ALL
    (SELECT cl.collector_name, cl.status
     FROM collection_log AS cl
     WHERE cl.server_id = $1
     AND   cl.collector_name = 'blocked_process_report'
     ORDER BY cl.collection_time DESC
     LIMIT 1)
    UNION ALL
    (SELECT cl.collector_name, cl.status
     FROM collection_log AS cl
     WHERE cl.server_id = $1
     AND   cl.collector_name = 'attention'
     ORDER BY cl.collection_time DESC
     LIMIT 1)
) AS x
WHERE x.status = 'SESSION_MISSING'
ORDER BY x.collector_name";

    /// <summary>
    /// The blocking/deadlock XE collectors whose LATEST run logged <c>SESSION_MISSING</c>: the session is absent and
    /// could not be created, so capture is non-functional even though the tolerant reader "succeeds" with zero rows. The
    /// Darling twin of the Dashboard's <c>GetMissingCaptureSessionsAsync</c>. Returns the friendly capture names
    /// ("Blocking" / "Deadlock").
    ///
    /// <para>#3597: one chunk-orderable <c>ORDER BY collection_time DESC LIMIT 1</c> per collector, not a window function
    /// over the server's history. <c>collection_log</c> is a hypertable partitioned on <c>collection_time</c> with no
    /// index on <c>log_id</c>, so a <c>ROW_NUMBER()</c> window decompressed every chunk in the horizon, while LIMIT 1 lets
    /// ChunkAppend order chunks newest-first and stop at the first row. (#6042: that early stop holds only when the
    /// collector HAS rows. A collector with none, as all three are on a PostgreSQL target, makes each arm probe every
    /// chunk, so the service never runs this read for a PostgreSQL target.) Two literal arms rather than a LATERAL over
    /// VALUES, because the collector names are a closed set and a literal predicate is the plan the gated test can pin.</para>
    ///
    /// <para>No <c>log_id</c> tiebreak here, unlike #3496: each arm is one collector on one server, which logs one row per
    /// run stamped <c>DateTime.UtcNow</c> (<c>DarlingObservability.LogCollectionAsync</c>), so two runs cannot share a
    /// microsecond. A second sort key would stop the <c>(server_id, collection_time)</c> index serving the order and
    /// top-N-sort the server's whole newest chunk.</para>
    /// </summary>

    /// <summary>Test seam (#6042): replaces the capture-down store read so a pin can count calls.</summary>
    internal Func<NpgsqlDataSource, int, CancellationToken, Task<IReadOnlyList<string>>>? CaptureDownReadOverride { get; set; }

    internal Task<IReadOnlyList<string>> ReadMissingCaptureSessionsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadMissingCaptureSessionsCoreAsync(postgres, serverId, token),
            serverId, MissingCaptureSessionsReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<IReadOnlyList<string>> ReadMissingCaptureSessionsCoreAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var missing = new List<string>();

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        using var command = new NpgsqlCommand(MissingCaptureSessionsSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var collectorName = reader.GetString(0);
            missing.Add(collectorName switch
            {
                "deadlocks" => "Deadlock",
                "attention" => "Client timeouts",
                _ => "Blocking",
            });
        }

        return missing;
    }

    /// <summary>
    /// Has SQL Agent EVER been observed running on this server across the retained <c>agent_status</c> history? The
    /// capability gate behind "Agent Not Running": see <see cref="ApplyAgentNotRunningAsync"/> for why a server that
    /// never ran Agent must never be told to start it.
    ///
    /// <para>Derived from collected evidence, not tracked in process, so a service restart does not un-learn that a
    /// server runs Agent. Bounded by the table's retention, and it re-arms when Agent runs again.</para>
    /// </summary>
    internal Task<bool> HasAgentEverBeenSeenRunningAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => HasAgentEverBeenSeenRunningCoreAsync(postgres, serverId, token),
            serverId, AgentStatusReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<bool> HasAgentEverBeenSeenRunningCoreAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        using var command = new NpgsqlCommand(@"
SELECT EXISTS
(
    SELECT 1
    FROM agent_status
    WHERE server_id = $1
    AND   agent_running
)", connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// The target's latest collected SQL Agent status (#1433): the newest <c>agent_status</c> row's collection time (UTC)
    /// and <c>agent_running</c> flag. Returns (null, null) when no row ever landed for the server (Azure SQL DB, msdb
    /// denied, or not yet collected), which the caller reads as "no signal".
    /// </summary>
    internal Task<(DateTime? CollectionTimeUtc, bool? AgentRunning)> ReadLatestAgentStatusAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadLatestAgentStatusCoreAsync(postgres, serverId, _agentStatusFloor, token),
            serverId, AgentStatusReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<(DateTime? CollectionTimeUtc, bool? AgentRunning)> ReadLatestAgentStatusCoreAsync(
        NpgsqlDataSource postgres, int serverId, NewestRowFloor floor, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        (DateTime? CollectionTimeUtc, bool? AgentRunning) result = (null, null);
        /* #7017: the shared newest-row floor loop (#6968). collection_time is NOT NULL, so a found row has one. */
        await floor.ReadAsync(serverId, async since =>
        {
            result = (null, null);
            using var command = new NpgsqlCommand(since is null ? LatestAgentStatusSql : LatestAgentStatusSinceSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            bool? running = reader.IsDBNull(0) ? null : reader.GetBoolean(0);
            DateTime? collectionTime = reader.IsDBNull(1)
                ? null
                : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
            result = (collectionTime, running);
            return collectionTime;
        });

        return result;
    }

    /// <summary>The newest <c>agent_status</c> row of a server (the read before #7017).</summary>
    internal const string LatestAgentStatusSql = @"
SELECT agent_running, collection_time
FROM agent_status
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// #7017: <see cref="LatestAgentStatusSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same
    /// server returned (<see cref="NewestRowFloor"/>), never a clock, so a server whose newest row is old (or that has none)
    /// does not open every chunk between that row and now on each pass. Same ordering, same row.
    /// </summary>
    internal const string LatestAgentStatusSinceSql = @"
SELECT agent_running, collection_time
FROM agent_status
WHERE server_id = $1
AND   collection_time >= $2
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>Where each server's next agent-status read starts (#7017).</summary>
    private readonly NewestRowFloor _agentStatusFloor = new();

    /// <summary>Where each server's next AG replica-state read starts (#7017).</summary>
    private readonly NewestRowFloor _agReplicaFloor = new();

    /// <summary>Where each server's next AG database-replica-state read starts (#7017).</summary>
    private readonly NewestRowFloor _agDatabaseReplicaFloor = new();

    /// <summary>Adds the floor as the statement's $2: a typed naive timestamp, the column's own type.</summary>
    private static void AddFloorParameter(NpgsqlCommand command, DateTime? since)
    {
        if (since is { } floor)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = floor });
        }
    }

    /// <summary>
    /// The server's LATEST <c>ag_replica_states</c> snapshot (#991): the rows at the table's own MAX(collection_time),
    /// plus that timestamp as the caller's freshness signal.
    /// <para>ONE STATEMENT PER COMMAND: Npgsql only splits multi-statement text into a batch when it parses NAMED
    /// placeholders. With the POSITIONAL (<c>$1</c>) parameters this file uses, PostgreSQL rejects it with "cannot insert
    /// multiple commands into a prepared statement".</para>
    /// <para>Rows whose <c>ag_name</c> or <c>replica_server_name</c> is NULL are DROPPED: they are the alert's state key
    /// and can read NULL under WSFC quorum loss, so keying them under a placeholder would invent transitions. Zero rows
    /// is NORMAL on a server with no Availability Groups.</para>
    /// </summary>
    internal Task<(DateTime? CollectionTimeUtc, IReadOnlyList<AgReplicaReading> Replicas)> ReadLatestAgReplicaStatesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadLatestAgReplicaStatesCoreAsync(postgres, serverId, _agReplicaFloor, token),
            serverId, AgStateReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<(DateTime? CollectionTimeUtc, IReadOnlyList<AgReplicaReading> Replicas)> ReadLatestAgReplicaStatesCoreAsync(
        NpgsqlDataSource postgres, int serverId, NewestRowFloor floor, CancellationToken cancellationToken)
    {
        var replicas = new List<AgReplicaReading>();
        DateTime? newest = null;

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        /* #7017: the shared newest-row floor loop (#6968). The floor is the snapshot's time, so a bounded read that finds no row
           means the snapshot is gone and the loop reads again without a bound. A server with no Availability Group has no rows
           either way and gets the loop's empty-read floor. */
        await floor.ReadAsync(serverId, async since =>
        {
            replicas.Clear();
            newest = null;
            using var command = new NpgsqlCommand(since is null ? LatestAgReplicaStatesSql : LatestAgReplicaStatesSinceSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                newest = Newest(newest, reader, 5);
                if (reader.IsDBNull(0) || reader.IsDBNull(1))
                {
                    continue;
                }

                replicas.Add(new AgReplicaReading(
                    AgName: reader.GetString(0),
                    ReplicaServerName: reader.GetString(1),
                    RoleDesc: reader.IsDBNull(2) ? null : reader.GetString(2),
                    ConnectedStateDesc: reader.IsDBNull(3) ? null : reader.GetString(3),
                    IsLocal: reader.IsDBNull(4) ? null : reader.GetBoolean(4)));
            }

            return newest;
        });

        return (newest, replicas);
    }

    /// <summary>The server's newest <c>ag_replica_states</c> snapshot (the read before #7017).</summary>
    internal const string LatestAgReplicaStatesSql = @"
SELECT ag_name, replica_server_name, role_desc, connected_state_desc, is_local, collection_time
FROM ag_replica_states
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM ag_replica_states WHERE server_id = $1)
ORDER BY ag_name, replica_server_name";

    /// <summary>
    /// #7017: <see cref="LatestAgReplicaStatesSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same
    /// server returned (<see cref="NewestRowFloor"/>), never a clock. The bound sits on the newest-snapshot subquery AND the outer
    /// filter. Same rows, same order.
    /// </summary>
    internal const string LatestAgReplicaStatesSinceSql = @"
SELECT ag_name, replica_server_name, role_desc, connected_state_desc, is_local, collection_time
FROM ag_replica_states
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time = (SELECT MAX(collection_time) FROM ag_replica_states WHERE server_id = $1 AND collection_time >= $2)
ORDER BY ag_name, replica_server_name";

    /// <summary>
    /// The server's LATEST <c>ag_database_replica_states</c> snapshot (#991), with its OWN MAX(collection_time). Separate
    /// from <see cref="ReadLatestAgReplicaStatesAsync"/> and separately freshness-gated, because the two AG collectors
    /// have independent schedules: a disabled or failing database-grain collector must not borrow the replica grain's
    /// healthy timestamp to vouch for its stale rows and keep re-firing "AG Sync Fell Behind". Same NULL-identity drop
    /// and one-statement-per-command rule.
    /// </summary>
    internal Task<(DateTime? CollectionTimeUtc, IReadOnlyList<AgDatabaseReading> Databases)> ReadLatestAgDatabaseReplicaStatesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            token => ReadLatestAgDatabaseReplicaStatesCoreAsync(postgres, serverId, _agDatabaseReplicaFloor, token),
            serverId, AgStateReadName, cancellationToken);

    /// <summary>The read itself, byte-identical to what shipped before #3854 routed it through the seam.</summary>
    private static async Task<(DateTime? CollectionTimeUtc, IReadOnlyList<AgDatabaseReading> Databases)> ReadLatestAgDatabaseReplicaStatesCoreAsync(
        NpgsqlDataSource postgres, int serverId, NewestRowFloor floor, CancellationToken cancellationToken)
    {
        var databases = new List<AgDatabaseReading>();
        DateTime? newest = null;

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.SelfAlert, cancellationToken);
        /* #7017: the shared newest-row floor loop (#6968), as in the replica read above. */
        await floor.ReadAsync(serverId, async since =>
        {
            databases.Clear();
            newest = null;
            using var command = new NpgsqlCommand(since is null ? LatestAgDatabaseReplicaStatesSql : LatestAgDatabaseReplicaStatesSinceSql, connection) { CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                newest = Newest(newest, reader, 7);
                if (reader.IsDBNull(0) || reader.IsDBNull(1) || reader.IsDBNull(2))
                {
                    continue;
                }

                databases.Add(new AgDatabaseReading(
                    AgName: reader.GetString(0),
                    DatabaseName: reader.GetString(1),
                    ReplicaServerName: reader.GetString(2),
                    SecondaryLagSeconds: reader.IsDBNull(3) ? null : reader.GetInt64(3),
                    RedoQueueSizeKb: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                    IsSuspended: reader.IsDBNull(5) ? null : reader.GetBoolean(5),
                    SuspendReasonDesc: reader.IsDBNull(6) ? null : reader.GetString(6)));
            }

            return newest;
        });

        return (newest, databases);
    }

    /// <summary>The server's newest <c>ag_database_replica_states</c> snapshot (the read before #7017).</summary>
    internal const string LatestAgDatabaseReplicaStatesSql = @"
SELECT ag_name, database_name, replica_server_name, secondary_lag_seconds, redo_queue_size,
       is_suspended, suspend_reason_desc, collection_time
FROM ag_database_replica_states
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM ag_database_replica_states WHERE server_id = $1)
ORDER BY ag_name, database_name, replica_server_name";

    /// <summary>
    /// #7017: <see cref="LatestAgDatabaseReplicaStatesSql"/> bounded below by <c>collection_time</c> $2, a value a previous read
    /// of the same server returned (<see cref="NewestRowFloor"/>), never a clock. Same rows, same order.
    /// </summary>
    internal const string LatestAgDatabaseReplicaStatesSinceSql = @"
SELECT ag_name, database_name, replica_server_name, secondary_lag_seconds, redo_queue_size,
       is_suspended, suspend_reason_desc, collection_time
FROM ag_database_replica_states
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time = (SELECT MAX(collection_time) FROM ag_database_replica_states WHERE server_id = $1 AND collection_time >= $2)
ORDER BY ag_name, database_name, replica_server_name";

    /// <summary>Running maximum of a snapshot's <c>collection_time</c> column, as naive UTC.</summary>
    private static DateTime? Newest(DateTime? running, NpgsqlDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            return running;
        }

        var candidate = DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);
        return running is null || candidate > running ? candidate : running;
    }
}
