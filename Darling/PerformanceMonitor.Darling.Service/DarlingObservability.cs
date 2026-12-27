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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The service's writes into the observability store: the servers registry (upserted on every successful connect) and
/// the per-run collection_log. Column names mirror Lite's DuckDB tables (duckdb_duration_ms holds the Postgres storage
/// phase). Both writes log at Debug and never throw, so an observability write cannot break the collection loop.
/// </summary>
public static class DarlingObservability
{
    /* is_enabled is written ONLY on first insert (a server reaching a connect is enabled by definition —
       only enabled servers are in the loop). The ON CONFLICT re-connect deliberately does NOT touch
       is_enabled, so a control-plane disable (config_monitored_servers.is_enabled = FALSE, mirrored onto
       this observed row by SyncServerEnabledStatesAsync) is never clobbered back to TRUE on the next
       connect. Before Stage 2 this forced is_enabled = TRUE on every connect and nothing ever read it.

       engine_kind (V82, #2530) is written on BOTH arms, unlike is_enabled: it is a probed fact about the
       target rather than an operator decision, so the re-connect arm is exactly where a re-pointed
       registration (same storage name, different engine) has to correct it. Internal so a pure test can pin
       the shape without a live store.

       machine_identity (V212, #6285, #6339) is written on BOTH arms like engine_kind: what the target reports for itself is a fact
       about the target, so a re-pointed registration (an address that now reaches another machine) has to correct it. A connect that
       reads none (an Azure SQL Database, an Aurora cluster, or a PostgreSQL role that may not call pg_control_system()) keeps the
       value already stored for the same name and engine rather than writing NULL over it (#6340 round 2, N1): a login swap must not
       blank what vouches for the machine. An address change clears the stored value in config.edit_monitored_server, so a kept value
       never belongs to another address. The registry is never purged and keeps a removed registration's row, so the identity outlives
       the registration.

       is_aws_rds (V225, #6894) is written on BOTH arms too: whether the target is an Amazon RDS instance, probed on SQL Server and read from the
       endpoint on PostgreSQL (#12551). The collectors RDS gates off never run there, so this column is the only place the read side can learn
       why they have no data.

       is_aws_rds_web_or_express (V226, #6893) is written on BOTH arms in the same way: whether that RDS instance is on the Web or Express edition is a
       probed fact the engine edition cannot carry (SERVERPROPERTY('EngineEdition') is 2 for both Web and Standard), and the four Extended Events
       captures never run there, so the read side needs the column to say why they have no data. sql_engine_edition keeps the real probed value.

       is_in_recovery (V366, #12021) is written on BOTH arms: the probed PostgreSQL role (pg_is_in_recovery()), a fact about the target that a failover changes, so each connect
       states it again. NULL off a SQL Server target and when the probe read no PostgreSQL version (the role is read in the same probe), and then the stored value of
       the same registration and engine stays, as machine_identity does: a failed probe must not blank a good value. NULL means no connect has reported it, and the
       readiness read keeps the four writer-only collectors due until one has.

       is_cloud_sql (V411, #13192) is written on BOTH arms: a probed fact, NULL on a PostgreSQL target. */
    internal const string UpsertServerSql = @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, engine_kind, created_date, modified_date, monthly_cost_usd, postgres_major_version, machine_identity, is_aws_rds, is_aws_rds_web_or_express, is_in_recovery, is_cloud_sql)
VALUES ($1, $2, $3, TRUE, $4, $5, $6, $7, $7, $8, $9, $10, $11, $12, $13, $14)
ON CONFLICT (server_id) DO UPDATE SET
    server_name = EXCLUDED.server_name,
    display_name = EXCLUDED.display_name,
    sql_engine_edition = EXCLUDED.sql_engine_edition,
    sql_major_version = EXCLUDED.sql_major_version,
    engine_kind = EXCLUDED.engine_kind,
    modified_date = EXCLUDED.modified_date,
    monthly_cost_usd = EXCLUDED.monthly_cost_usd,
    postgres_major_version = EXCLUDED.postgres_major_version,
    machine_identity = CASE WHEN EXCLUDED.machine_identity IS NULL AND servers.server_name = EXCLUDED.server_name AND servers.engine_kind = EXCLUDED.engine_kind
                            THEN servers.machine_identity ELSE EXCLUDED.machine_identity END,
    is_aws_rds = EXCLUDED.is_aws_rds,
    is_aws_rds_web_or_express = EXCLUDED.is_aws_rds_web_or_express,
    is_cloud_sql = EXCLUDED.is_cloud_sql,
    is_in_recovery = CASE WHEN EXCLUDED.is_in_recovery IS NULL AND servers.engine_kind = EXCLUDED.engine_kind
                          THEN servers.is_in_recovery ELSE EXCLUDED.is_in_recovery END,
    connect_down_since = NULL,
    last_connect_error = NULL,
    next_connect_attempt = NULL;";

    /* The failed-connect half of the registry (V244, #7590). connect_down_since keeps the FIRST failure of an outage (COALESCE), so it also
       survives a service restart while the server stays down; the error is the latest, and next_connect_attempt is when the backoff will try again.
       A server that has NEVER connected has no row (the good connect's upsert writes it), and the most common first failure is exactly that: a wrong
       host name or a bad password on the day it is added. The insert arm gives it one from the configuration (id, storage name, display name, enabled,
       the engine the config names, the cost) with the three connect columns, and leaves every fact only a connect learns (version, edition, machine
       identity, the RDS probes) NULL, which every reader already treats as "no claim". The good connect's upsert then fills those and clears the
       connect columns. is_enabled is TRUE for the same reason as in UpsertServerSql: only enabled servers are in the connect loop.
       A stored time older than the newest collection is a stale flag (its clearing write was lost; EffectiveConnectDownSince makes every reader
       ignore it), so a NEW outage replaces it instead of keeping it: keeping it would hide the whole next outage behind the self-heal rule. The
       newer-collection test is the reader's own (v_collection_log, NotCycleRowSql, strictly later). */
    internal const string MarkConnectFailedSql = @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, created_date, modified_date, monthly_cost_usd, connect_down_since, last_connect_error, next_connect_attempt)
VALUES ($1, $5, $6, TRUE, $7, $2, $2, $8, $2, $3, $4)
ON CONFLICT (server_id) DO UPDATE SET
    connect_down_since = CASE WHEN servers.connect_down_since IS NULL
                                OR EXISTS (SELECT 1 FROM v_collection_log cl WHERE cl.server_id = servers.server_id AND cl.collection_time > servers.connect_down_since AND cl." + CollectionCycleRow.NotCycleRowSql + @")
                              THEN EXCLUDED.connect_down_since ELSE servers.connect_down_since END,
    last_connect_error = EXCLUDED.last_connect_error,
    next_connect_attempt = EXCLUDED.next_connect_attempt;";

    /// <summary>Records on the registry that the connect to this server failed, with the error text the service log prints and the time the backoff will try again (V244, #7590).
    /// A server that has never connected gets its registry row from <paramref name="config"/> here (see <see cref="MarkConnectFailedSql"/>).
    /// Failure-isolated like the other observability writes: it logs at Debug and never throws.</summary>
    public static async Task MarkConnectFailedAsync(NpgsqlDataSource postgres, MonitoredServer config, string? error, ILogger? logger, CancellationToken cancellationToken, DateTime? nextAttemptUtc = null)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Observability, cancellationToken);
            using var command = new NpgsqlCommand(MarkConnectFailedSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(config.ServerId);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue((object?)error ?? DBNull.Value);
            command.Parameters.Add(new NpgsqlParameter { Value = nextAttemptUtc.HasValue ? DateTime.SpecifyKind(nextAttemptUtc.Value, DateTimeKind.Unspecified) : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
            command.Parameters.AddWithValue(config.StorageName);
            command.Parameters.AddWithValue(config.DisplayName);
            /* The engine the config names, as the registry token. Aurora-ness is probed at connect, so a configured PostgreSQL target reads as stock PostgreSQL until then. */
            command.Parameters.AddWithValue(MonitoredEngineKind.For(config.TargetEngine, false));
            command.Parameters.AddWithValue(config.MonthlyCostUsd);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(ex, "Connect-failure state write failed for server {ServerId}", config.ServerId);
        }
    }

    /* The identity the registry holds for this registration BEFORE the connect's upsert (#6351). An upsert cannot hand back the
       value it overwrote, so it is read right before; the connect path is single-threaded per server, so nothing writes between. */
    internal const string PriorMachineIdentitySql = "SELECT machine_identity FROM servers WHERE server_id = $1";

    /* The OTHER enabled registrations holding this identity (#6351). Worked out on read, never stored: when the address moves back the
       overlap is simply gone. NULL never matches (the parameter is never NULL here, and `=` on NULL is not true). */
    internal const string SameMachinePeersSql = @"
SELECT COALESCE(NULLIF(p.display_name, ''), p.server_name)
FROM servers p
WHERE p.machine_identity = $2 AND p.server_id <> $1 AND p.is_enabled
ORDER BY p.server_name;";

    /// <summary>The one service log line per identity change that lands on a machine another enabled registration already holds
    /// (#6351). Says what the overlap means for notification routes, which scope by registration.</summary>
    internal static string SameMachineWarning(string registration, IReadOnlyList<string> peers) =>
        $"Registration '{registration}' now reports the same machine as {string.Join(", ", peers.Select(p => $"'{p}'"))}. "
        + "An address can start reaching another machine (an availability group listener failing over, a DNS change). "
        + "An agent-scoped notification route on one of these registrations does not cover the other.";

    /* Mirror the DESIRED config (config.config_monitored_servers) onto the OBSERVED registry
       (collect.servers) for the two fields the viewer/FinOps read straight off collect.servers: is_enabled
       and monthly_cost_usd. A disabled server drops out of the collection loop and stops upserting, so without
       this its observed row would keep its last (TRUE) value forever; likewise a cost-only edit reaches the
       FinOps display (which reads collect.servers) through THIS sync, so a cost change needs no
       disconnect+reconnect (see DarlingWorker.ServerDefinitionEquals, which deliberately no longer compares
       cost). Fires when EITHER field drifts. Internal so a pure test can pin the SHAPE. Runs on every reload. */
    internal const string SyncEnabledStatesSql = @"
UPDATE collect.servers s
SET is_enabled = c.is_enabled,
    monthly_cost_usd = c.monthly_cost_usd,
    modified_date = (now() AT TIME ZONE 'UTC')
FROM config.config_monitored_servers c
WHERE s.server_id = c.server_id
  AND (s.is_enabled IS DISTINCT FROM c.is_enabled
       OR s.monthly_cost_usd IS DISTINCT FROM c.monthly_cost_usd);";

    /* The DELETED-server half of the mirror (#2030): the sync above is an inner join on the config row, so a
       server REMOVED from config_monitored_servers (not merely disabled) kept its last observed is_enabled —
       almost always TRUE — forever, and every reader that scopes to `WHERE is_enabled` (the web dashboard's
       /api/fleet card list, get_fleet_overview, the fleet Collection-Health aggregate, FinOps) showed the
       ghost indefinitely. An observed row with NO desired row flips to disabled here. Deliberately an UPDATE,
       never a DELETE: the row anchors whatever collected history retention has not yet aged out, and a
       re-added server (same storage name ⇒ same server_id) gets flipped back by the sync above on the next
       reload, resuming under its old identity. The fleet sentinel (server_id 0) is never registered in
       collect.servers, so it cannot match. Internal so a pure test can pin the SHAPE. */
    internal const string DisableOrphanedServersSql = @"
UPDATE collect.servers s
SET is_enabled = FALSE,
    modified_date = (now() AT TIME ZONE 'UTC')
WHERE s.is_enabled
  AND NOT EXISTS
      (SELECT 1 FROM config.config_monitored_servers c WHERE c.server_id = s.server_id);";

    /* The commit mode of the row. A SUCCESS row ($7) commits without waiting for the WAL flush: set_config's local flag keeps the
       setting to this one transaction, so the pooled connection goes back with its own. The row is visible to every reader the moment
       the commit returns, and the WAL writer flushes it within a few hundred milliseconds. What it can lose is a SUCCESS row of the
       last few hundred milliseconds when the store itself crashes, which is the same row a service crash between the run's data
       commit and this write loses. Every other status (ERROR, PERMISSIONS, SESSION_MISSING, WARNING, ABANDONED and the rest) keeps
       the session's own setting, so a failure outcome is on disk when the write returns, and a flush it triggers also covers the
       SUCCESS rows before it. The three writers of this statement share it, and the retention and backlog sweep rows follow the
       same rule. */
    private const string InsertCollectionLogSql = @"
WITH commit_mode AS MATERIALIZED (
    SELECT pg_catalog.set_config('synchronous_commit',
                                 CASE WHEN $7 = 'SUCCESS' THEN 'off' ELSE pg_catalog.current_setting('synchronous_commit') END, true))
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms, fanout_item_count, slowest_item, slowest_item_ms, sql_open_ms, sql_drain_ms, watermark_ms, drain_rows_read, drain_bytes_read, drain_last_read_ms, target_session_id, sweep_peer_max_ms, plan_fetch_probe_ms, plan_fetch_target_ms, plan_fetch_write_ms, plan_fetch_ids_attempted, plan_fetch_probe_ids, text_fetch_probe_ms, text_fetch_target_ms, text_fetch_write_ms, text_fetch_ids_attempted, text_fetch_probe_ids, read_source, plan_fetch_pending, plan_fetch_pending_oldest_s, plan_fetch_left_out)
SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36
FROM commit_mode;";

    /* The fleet-sentinel server_id the daily retention purge writes its run-record under. collection_log's
       server_id is NOT NULL and Collection Health reads per real server_id, but the purge is fleet-wide (per
       shared table, not per server), so it has no real server to attribute to. This reserved id is never a
       monitored server (server_ids are FNV-1a hashes of a storage name; it is also never registered in
       config_monitored_servers / collect.servers), so the sentinel row is: (a) EXCLUDED from the fleet
       Collection-Health aggregate — that read is scoped to server_id IN config_monitored_servers WHERE
       is_enabled; (b) never matched by any per-server read (all WHERE server_id = $realId) or the self-alert
       collection-signal reads; yet (c) fully auditable via v_collection_log (WHERE collector_name =
       'data_retention'). Deliberately NOT a new fleet UI surface — just an auditable log row. */
    internal const int FleetServerId = 0;

    /* Internal rather than private because get_collection_log accepts it as a server_name (#3399): the
       sentinel population is only reachable to a client that can NAME it, and a second literal spelling of
       it beside the read would be a string that can drift from the one the writes use. */
    internal const string FleetServerName = "(fleet)";

    /* Matches the Dashboard's config.data_retention collector_name so the audit vocabulary twins across SKUs. */
    private const string RetentionCollectorName = "data_retention";

    /* The oversized-plan backlog sweep's run-record name (#3399). Internal because the read side filters on
       it exactly and the pins derive from it, so there is one spelling rather than three. */
    internal const string OversizedPlanSweepCollectorName = "oversized_plan_sweep";

    /* The per-server analysis-state marker (V19): the analysis pass's insufficient-data determination,
       persisted so the Viewer's Recommendations tab can tell "still collecting" (a young deployment under
       the 24h data-span gate) apart from a genuine all-clear. One row per server, upserted after each
       completed pass on the natural key (server_id). The bare name resolves through the collect/config
       search path to collect.analysis_state — the observed-output schema, like servers/collection_log.
       Internal so a pure test can pin the UPSERT shape. */
    internal const string WriteAnalysisStateSql = @"
INSERT INTO analysis_state (server_id, insufficient_data, message, analysis_time)
VALUES ($1, $2, $3, $4)
ON CONFLICT (server_id) DO UPDATE SET
    insufficient_data = EXCLUDED.insufficient_data,
    message = EXCLUDED.message,
    analysis_time = EXCLUDED.analysis_time;";

    /* #13771: the state of a pass that saw nothing newer (nothing watched the window, or its end). Over a quiet pass's row it keeps that pass's time and
       mark (QuietPass), so findings that pass had ended do not come back, and its note when this pass has none. Over any other row it writes like the statement above. */
    internal const string WriteUnseenAnalysisStateSql = @"
INSERT INTO analysis_state AS s (server_id, insufficient_data, message, analysis_time)
VALUES ($1, $2, $3, $4)
ON CONFLICT (server_id) DO UPDATE SET
    insufficient_data = EXCLUDED.insufficient_data,
    message = CASE
        WHEN NOT s.insufficient_data AND (s.message = '' OR right(s.message, 1) = ' ') THEN COALESCE(EXCLUDED.message || ' ', s.message)
        ELSE EXCLUDED.message END,
    analysis_time = CASE
        WHEN NOT s.insufficient_data AND (s.message = '' OR right(s.message, 1) = ' ') THEN s.analysis_time
        ELSE EXCLUDED.analysis_time END;";

    /// <summary>
    /// Registers or refreshes a connected server in the registry. is_enabled is set on first insert only, so a
    /// control-plane disable mirrored by <see cref="SyncServerEnabledStatesAsync"/> is not undone on reconnect.
    /// </summary>
    public static async Task UpsertServerAsync(NpgsqlDataSource postgres, ServerRuntime server, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Observability, cancellationToken);
            /* #6351: what the registry held before, so a connect that CHANGES the identity can be told from one that restates it. */
            string? priorIdentity;
            using (var prior = new NpgsqlCommand(PriorMachineIdentitySql, connection))
            {
                prior.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                prior.Parameters.AddWithValue(server.ServerId);
                priorIdentity = await prior.ExecuteScalarAsync(cancellationToken) as string;
            }

            var machineIdentity = Mcp.DarlingMcpServerAdminTools.MachineIdentityOf(server.MachineIdentity, server.EngineEdition);
            using var command = new NpgsqlCommand(UpsertServerSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(server.ServerId);
            command.Parameters.AddWithValue(server.StorageName);
            command.Parameters.AddWithValue(server.Config.DisplayName);
            /* The raw probed SERVERPROPERTY('EngineEdition') — real box editions (2/3/4...), not
               just the 5/8 Azure classifications. */
            command.Parameters.AddWithValue(server.EngineEdition);
            /* The probed SQL Server major. DBNull rather than 0 off a PostgreSQL target (#3243): a SQL
               Server major is not a fact about that server — Target.SqlMajorVersion is a non-nullable int
               the PostgreSQL connect path never assigns, so unguarded this stamped a claim-shaped 0 on
               every PostgreSQL row. Guarded on Engine as well as on the value, exactly as
               postgres_major_version below: 0 is also what a SQL Server probe that failed before reading
               the major leaves behind, and the reads treat NULL as "no claim". Rows written before the
               guard keep their 0 — every reader treats 0 and NULL alike — and a live server's next connect
               corrects it through the ON CONFLICT arm, so there is nothing to migrate. */
            command.Parameters.AddWithValue(
                server.Target.Engine == CollectorTargetEngine.SqlServer && server.Target.SqlMajorVersion > 0
                    ? server.Target.SqlMajorVersion
                    : (object)DBNull.Value);
            /* The engine KIND (#2530), derived from the target the connector probed rather than from the
               configured engine string: Aurora-ness is not configurable — it comes from aurora_version being
               present in pg_proc — and it is half of what this column exists to carry. */
            command.Parameters.AddWithValue(MonitoredEngineKind.For(server.Target));
            /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` — see PgCollectorRowWriter. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
            /* Per-server FinOps budget from darling.json (0 = hide cost in the viewer, like Lite). */
            command.Parameters.AddWithValue(server.Config.MonthlyCostUsd);
            /* The probed PostgreSQL major (V100, #2653), so a READ can explain a column the target's version
               does not have. DBNull rather than 0 off a PostgreSQL target: the reads treat NULL as "no claim",
               and a 0 would be a version nobody runs asserted as fact. Guarded on Engine as well as on the
               value because 0 is also what a PostgreSQL probe that failed before reading server_version_num
               leaves behind. */
            command.Parameters.AddWithValue(
                server.Target.Engine == CollectorTargetEngine.PostgreSql && server.Target.PostgresMajorVersion > 0
                    ? server.Target.PostgresMajorVersion
                    : (object)DBNull.Value);
            /* The machine's own name (V212, #6285, #6339), folded to the form the add and edit tools compare. NULL when the connect
               read none. */
            command.Parameters.AddWithValue((object?)machineIdentity ?? DBNull.Value);
            /* V225 (#6894): the connector's RDS probe on SQL Server. #12551: a PostgreSQL target's IsAwsRds comes from its endpoint, and the health
               reads need it too, because RDS for PostgreSQL has no engine kind of its own. The endpoint is known on every connect, so a probe that
               read no version does not blank it. */
            command.Parameters.AddWithValue(server.Target.IsAwsRds);
            /* V226 (#6893): the same probe's Web or Express fact, under the same SQL Server only guard. */
            command.Parameters.AddWithValue(
                server.Target.Engine == CollectorTargetEngine.SqlServer ? server.Target.IsAwsRdsWebOrExpress : (object)DBNull.Value);
            /* V366 (#12021): the probed role, PostgreSQL targets whose probe read a version only, under the same guard as postgres_major_version. */
            command.Parameters.AddWithValue(
                server.Target.Engine == CollectorTargetEngine.PostgreSql && server.Target.PostgresMajorVersion > 0
                    ? server.Target.IsInRecovery
                    : (object)DBNull.Value);
            command.Parameters.AddWithValue(
                server.Target.Engine == CollectorTargetEngine.SqlServer ? server.Target.IsCloudSql : (object)DBNull.Value);
            await command.ExecuteNonQueryAsync(cancellationToken);

            /* #6351: a connect that reads an identity stores exactly that value (the upsert keeps the old one only when none was read),
               so a changed identity is the one that differs from the value read before. One warning per change, never per cycle: this
               runs at connect only, and the next connect that restates the value finds it equal and stays quiet. No refusal, no alert:
               a failover is normal. */
            if (machineIdentity is not null && !string.Equals(priorIdentity, machineIdentity, StringComparison.Ordinal))
            {
                var peers = new List<string>();
                using (var overlap = new NpgsqlCommand(SameMachinePeersSql, connection))
                {
                    overlap.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                    overlap.Parameters.AddWithValue(server.ServerId);
                    overlap.Parameters.AddWithValue(machineIdentity);
                    using var peerReader = await overlap.ExecuteReaderAsync(cancellationToken);
                    while (await peerReader.ReadAsync(cancellationToken))
                        peers.Add(peerReader.GetString(0));
                }

                if (peers.Count > 0)
                    logger?.LogWarning("{Message}", SameMachineWarning(server.Config.DisplayName, peers));
            }
        }
        catch (Exception ex)
        {
            /* Failure-isolated by design — an observability write must never break the collection loop. */
            logger?.LogDebug("Observability: servers upsert for '{Server}' failed: {Message}",
                server.Config.DisplayName, ex.Message);
        }
    }

    /// <summary>
    /// Mirrors <c>config.config_monitored_servers</c> onto <c>collect.servers</c> for <c>is_enabled</c> and
    /// <c>monthly_cost_usd</c>, so a disable or a cost edit reaches readers without a reconnect. A server deleted from the
    /// config has its observed row flipped to disabled (#2030). Failure-isolated.
    /// </summary>
    public static async Task SyncServerEnabledStatesAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Observability, cancellationToken);
            using (var command = new NpgsqlCommand(SyncEnabledStatesSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds })
            {
                var changed = await command.ExecuteNonQueryAsync(cancellationToken);
                if (changed > 0)
                {
                    logger?.LogInformation("Synced observed enable-state/cost for {Count} server(s) from the desired config", changed);
                }
            }

            using (var command = new NpgsqlCommand(DisableOrphanedServersSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds })
            {
                var orphaned = await command.ExecuteNonQueryAsync(cancellationToken);
                if (orphaned > 0)
                {
                    logger?.LogInformation("Disabled {Count} observed server(s) no longer present in the desired config (removed from monitoring; collected history stays until retention ages it out)", orphaned);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Failure-isolated by design — an observability write must never break the collection loop. */
            logger?.LogDebug("Observability: server enable-state sync failed: {Message}", ex.Message);
        }
    }

    /// <summary>Records one collector run in collection_log and returns whether the row was written. duration_ms is SQL fetch plus storage.</summary>
    /// <param name="fanout">Per-database rollup of a fanned-out run, else null (#2472). Required so no success site omits it.</param>
    public static Task<bool> LogCollectionAsync(
        NpgsqlDataSource postgres,
        ServerRuntime server,
        string collectorName,
        string status,
        int rowsCollected,
        long sqlMs,
        long storageMs,
        string? errorMessage,
        FanoutCost? fanout,
        ServerPhaseCost? phases,
        DrainForensics? drain,
        FetchPhaseCost? fetchPhases,
        int? sweepPeerMaxMs,
        ILogger? logger,
        CancellationToken cancellationToken,
        string? readSource = null)
        => WriteCollectionLogRowAsync(postgres, server, collectorName, DateTime.UtcNow, status, rowsCollected,
            (int)(sqlMs + storageMs), (int)sqlMs, (int)storageMs, errorMessage, fanout, phases, drain, fetchPhases,
            sweepPeerMaxMs, logger, cancellationToken, readSource);

    /// <summary>
    /// #5735: writes one <c>collection_log</c> row for the collection slots a server's loop skipped, naming
    /// <see cref="CollectionCycleRow.CollectorName"/> and <see cref="CollectionCycleRow.Status"/>: <c>fanout_item_count</c> is the slots,
    /// <c>slowest_item</c> / <c>slowest_item_ms</c> the cause, <c>duration_ms</c> the cause's length (NULL if unmeasured).
    /// Stamped <paramref name="stampUtc"/>. Returns whether it landed, so the caller keeps its pending counts if not.
    /// </summary>
    internal static Task<bool> LogCycleSkipAsync(
        NpgsqlDataSource postgres,
        ServerRuntime server,
        DateTime stampUtc,
        CycleSkipReport report,
        ILogger? logger,
        CancellationToken cancellationToken)
        => WriteCollectionLogRowAsync(postgres, server, CollectionCycleRow.CollectorName, stampUtc,
            CollectionCycleRow.Status, 0, report.DurationMs, null, null, report.Message,
            new FanoutCost(report.SlotsSkipped, report.SlowestItem, report.SlowestItemMs),
            null, null, null, null, logger, cancellationToken);

    /// <summary>
    /// #5824: records one scheduled analysis pass as a <c>collection_log</c> row. <c>collector_name</c> is
    /// <see cref="AnalysisPassRow.CollectorName"/>, <c>status</c> one of <see cref="AnalysisPassRow"/>'s words (never
    /// <c>SUCCESS</c>), <c>rows_collected</c> the findings count. The pass reads only the store, so the target time is 0.
    /// </summary>
    internal static Task<bool> LogAnalysisPassAsync(
        NpgsqlDataSource postgres,
        ServerRuntime server,
        string status,
        int findingCount,
        long elapsedMs,
        string detail,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        var ms = (int)Math.Clamp(elapsedMs, 0, int.MaxValue);
        return WriteCollectionLogRowAsync(postgres, server, AnalysisPassRow.CollectorName, DateTime.UtcNow, status,
            findingCount, ms, 0, ms, detail, null, null, null, null, null, logger, cancellationToken);
    }

    /// <summary>The one binding of <see cref="InsertCollectionLogSql"/>: collector rows and #5735's skipped-slots row
    /// share it, so a parameter added to the insert is bound once. Returns false when the write failed (Debug-logged).</summary>
    private static async Task<bool> WriteCollectionLogRowAsync(
        NpgsqlDataSource postgres,
        ServerRuntime server,
        string collectorName,
        DateTime stampUtc,
        string status,
        int rowsCollected,
        int? durationMs,
        int? sqlMs,
        int? storageMs,
        string? errorMessage,
        FanoutCost? fanout,
        ServerPhaseCost? phases,
        DrainForensics? drain,
        FetchPhaseCost? fetchPhases,
        int? sweepPeerMaxMs,
        ILogger? logger,
        CancellationToken cancellationToken,
        string? readSource = null)
    {
        try
        {
            var message = errorMessage;
            if (message is not null && message.Length > 4000)
            {
                message = message.Substring(0, 4000);
            }

            /* A monitored server's error text; after the cut, so a pair the cut split is repaired too (#12893). */
            if (message is not null)
            {
                message = PgCollectorRowWriter.StorableText(message);
            }

            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Observability, cancellationToken);
            using var command = new NpgsqlCommand(InsertCollectionLogSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(CollectionIdGenerator.Next());
            command.Parameters.AddWithValue(server.ServerId);
            command.Parameters.AddWithValue(server.StorageName);
            command.Parameters.AddWithValue(collectorName);
            /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` — see PgCollectorRowWriter. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(stampUtc, DateTimeKind.Unspecified));
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = durationMs.HasValue ? durationMs.Value : (object)DBNull.Value });
            command.Parameters.AddWithValue(status);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)message ?? DBNull.Value });
            command.Parameters.AddWithValue(rowsCollected);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = sqlMs.HasValue ? sqlMs.Value : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = storageMs.HasValue ? storageMs.Value : (object)DBNull.Value });

            /* All three NULL together or all three set: a slowest item with no count cannot be turned into
               the dominance ratio the columns exist for, so half an answer is worse than none. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = fanout.HasValue ? fanout.Value.ItemCount : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = fanout.HasValue ? PgCollectorRowWriter.StorableText(fanout.Value.SlowestItem) : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = fanout.HasValue ? fanout.Value.SlowestItemMs : (object)DBNull.Value });

            /* V108, and all three NULL together or all three set for the same reason as the fanout triple
               above: an open with no drain cannot be read as a split. The caller's gate is the #2851
               MEASURED flag, not a non-zero test, so a genuinely instant open stores 0 rather than NULL -
               "we measured it and it was fast" and "this path emits no split" must stay distinguishable.
               other: is NOT stored; it is sql_duration_ms - sql_open_ms - sql_drain_ms and readers derive
               it, so the terms cannot drift apart from the parent they decompose. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = phases.HasValue ? phases.Value.OpenMs : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = phases.HasValue ? phases.Value.DrainMs : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = phases.HasValue ? phases.Value.WatermarkMs : (object)DBNull.Value });

            /* V109 (#2864): what the drain DELIVERED, as opposed to what the run stored. rows_collected is
               0 for every abandoned cycle by definition - it ships nothing - so it could never separate a
               target that sent no rows from one that sent 149 and went silent. Written together with the
               phases and on the same MEASURED gate, since the counting reader is installed exactly where
               the phase stopwatches are.

               drain_last_read_ms is the one that carries the diagnosis: subtracted from sql_drain_ms it is
               the time the reader spent with nothing arriving. NULL beside a 0 count says nothing ever
               arrived; 0 is left free to mean what it honestly means, that row 1 arrived instantly.

               NULL means NOT RECORDED, and deliberately says no more than that. It was tempting to claim NULL
               beside a NULL count identifies a pre-rung row, but that is false in two reachable ways: an
               abandon that fires inside ExecuteReaderAsync leaves all three at their -1 default and they are
               guarded to NULL just below, and NO per-database enumerated collector sets the measured flag at
               all, so query_store and every Pg*Stats collector will read NULL here forever on a store that is
               fully current. A reader wanting 'was this measured' must ask that question of the column it
               cares about, not infer the store's version from an absence.
            */
            /* Every figure guarded on >= 0, not just the last-read one (#2864 review). The budget can fire
               INSIDE ExecuteReaderAsync, before the counting reader is constructed at all - the abandon arm
               then returns ServerPhasesMeasured: true with these still at their -1 default, because only
               the open was stamped. Unguarded, that wrote a literal -1 into a bigint column and broke this
               rung's own documented invariant: that a stored count is always a real non-negative number
               and -1 is a value no real count can take. An in-memory sentinel must not survive the write. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = drain.HasValue && drain.Value.RowsRead >= 0 ? drain.Value.RowsRead : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = drain.HasValue && drain.Value.BytesRead >= 0 ? drain.Value.BytesRead : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = drain.HasValue && drain.Value.LastReadMs >= 0 ? (int)drain.Value.LastReadMs : (object)DBNull.Value });
            /* spid guarded on > 0, the session-id twin of the >= 0 count guards above (#2884): the
               capture path normalizes 0 to null at the source, but DrainForensics is a public record any
               caller can construct, and a 0 here would read as a real-looking session id that no join
               could ever land. Belt beside braces, same as the -1 sentinels. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = drain.HasValue && drain.Value.TargetSessionId is int spid && spid > 0 ? spid : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = sweepPeerMaxMs is int peer ? peer : (object)DBNull.Value });

            /* V110 (#2860): the per-database fetch split, summed across the fan-out. Nullable PER HALF, not
               per group of ten: a run that fetched text but no plans writes the five text figures and leaves
               the five plan ones NULL, matching how the log line emits its two sub-lines independently.
               Within a half it is all or nothing, because a target time without its id count cannot be turned
               into the ms-per-id rate the counts are here for.

               NULL means no fetch RAN, which for these columns is the honest reading rather than a lost
               measurement - a 0 ms fetch is a fetch that found nothing to do, unlike V108's 0 ms open, which
               is a real event measured at zero and is why that path needs a MEASURED flag and this one does
               not. See V110's doc comment; the cost of the difference is that a sub-millisecond fetch is
               indistinguishable from none, and that is stated there rather than hidden.

               other: is NOT stored, #2859's rule - and note that unlike V108 the parent is not a column
               either, so the residual is not derivable from the store at all. It measured 0.1% of both
               fetches fleet-wide, which makes probe + target + write the parent to within a rounding error. */
            var planFetch = fetchPhases?.Plan;
            var textFetch = fetchPhases?.Text;
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = planFetch.HasValue ? planFetch.Value.ProbeMs : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = planFetch.HasValue ? planFetch.Value.TargetMs : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = planFetch.HasValue ? planFetch.Value.WriteMs : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = planFetch.HasValue ? planFetch.Value.IdsAttempted : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = planFetch.HasValue ? planFetch.Value.ProbeIds : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = textFetch.HasValue ? textFetch.Value.ProbeMs : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = textFetch.HasValue ? textFetch.Value.TargetMs : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = textFetch.HasValue ? textFetch.Value.WriteMs : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = textFetch.HasValue ? textFetch.Value.IdsAttempted : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = textFetch.HasValue ? textFetch.Value.ProbeIds : (object)DBNull.Value });
            /* #6254: which host the run's Query Store reads came from; NULL for every other row and when no replica is set. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)readSource ?? DBNull.Value });

            /* V356 (#11334): what the Query Store plan fetch leaves owed. NULL when no database reported it, which is every other collector and a run whose fetch never got that far:
               unknown, never zero. A run that reported nothing owed writes 0. */
            var planPending = fetchPhases?.PlanPending;
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = planPending.HasValue ? planPending.Value.Pending : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = planPending.HasValue ? planPending.Value.OldestSeconds : (object)DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = planPending.HasValue ? planPending.Value.LeftOut : (object)DBNull.Value });
            await command.ExecuteNonQueryAsync(cancellationToken);
            return true;
        }
        catch (Exception ex)
        {
            /* Failure-isolated by design — an observability write must never break the collection loop. */
            logger?.LogDebug("Observability: collection_log write for '{Server}' / {Collector} failed: {Message}",
                server.Config.DisplayName, collectorName, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// Records one daily retention-purge sweep in collection_log as a <c>data_retention</c> run-record, under the
    /// <see cref="FleetServerId"/> sentinel (excluded from the Collection-Health reads, see the constant). <paramref
    /// name="status"/> is SUCCESS / WARNING (some tables failed) / ERROR. <paramref name="durationMs"/> is recorded as both
    /// total and storage phase. Failure-isolated.
    /// </summary>
    public static async Task LogRetentionRunAsync(
        NpgsqlDataSource postgres,
        string status,
        int rowsPurged,
        long durationMs,
        string? message,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        try
        {
            var text = message;
            if (text is not null && text.Length > 4000)
            {
                text = text.Substring(0, 4000);
            }

            /* A monitored server's error text; after the cut, so a pair the cut split is repaired too (#12893). */
            if (text is not null)
            {
                text = PgCollectorRowWriter.StorableText(text);
            }

            var elapsed = durationMs > int.MaxValue ? int.MaxValue : (int)durationMs;

            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Observability, cancellationToken);
            using var command = new NpgsqlCommand(InsertCollectionLogSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
            command.Parameters.AddWithValue(CollectionIdGenerator.Next());                                    // log_id
            command.Parameters.AddWithValue(FleetServerId);                                                   // server_id (sentinel)
            command.Parameters.AddWithValue(FleetServerName);                                                 // server_name
            command.Parameters.AddWithValue(RetentionCollectorName);                                          // collector_name
            /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` — see PgCollectorRowWriter. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified)); // collection_time
            command.Parameters.AddWithValue(elapsed);                                                         // duration_ms
            command.Parameters.AddWithValue(status);                                                          // status
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)text ?? DBNull.Value }); // error_message
            command.Parameters.AddWithValue(rowsPurged);                                                      // rows_collected
            command.Parameters.AddWithValue(0);                                                               // sql_duration_ms (no SQL-target phase)
            command.Parameters.AddWithValue(elapsed);                                                         // duckdb_duration_ms (storage phase = whole sweep)

            /* The fan-out rollup columns (#2472). The retention sweep is fleet-wide over shared tables, not
               a per-database fan-out, so it has nothing to attribute and says so with NULL rather than a
               zero that would read as "fanned out over nothing". These three exist because this INSERT is
               shared with the collector writer above; the shape is one statement on purpose. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // fanout_item_count
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });    // slowest_item
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // slowest_item_ms

            /* And the V108 phase split, NULL for the same reason and by the same shared-statement rule: the
               retention sweep runs against the STORE, so it has no monitored-server open or drain to report
               and no watermark read. NULL says "no such phase here"; three zeros would claim a measured
               instant open on a sweep that never opened a target at all. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // sql_open_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // sql_drain_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // watermark_ms

            /* And V109's drain forensics, NULL by the same shared-statement rule that caught V108: this
               statement has TWO writers, and widening the column list without widening EVERY binding block
               raises 08P01 - which fails SILENTLY here, because an observability write must never break the
               collection loop and so is failure-isolated to a Debug log. The retention sweep drains no
               monitored-server reader and holds no target session, so there is nothing to record; NULL says
               that, where a 0 would claim a measured drain that delivered nothing. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });  // drain_rows_read
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });  // drain_bytes_read
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // drain_last_read_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // target_session_id
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // sweep_peer_max_ms

            /* And V110's fetch phase sums, NULL by the same shared-statement rule V108 learned and V109
               restated: TWO writers bind this one statement, and widening the column list without widening
               EVERY binding block raises 08P01 at runtime - which fails SILENTLY here, because an
               observability write must never break the collection loop and so is failure-isolated to a Debug
               log. The retention sweep performs no deferred plan or text fetch (it never touches a monitored
               server at all), so there is nothing to record; NULL says that, where ten zeros would claim a
               fetch that ran and cost nothing. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_probe_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_target_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_write_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_ids_attempted
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_probe_ids
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_probe_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_target_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_write_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_ids_attempted
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_probe_ids
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value }); // read_source
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_pending
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_pending_oldest_s
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_left_out
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            /* Failure-isolated by design — an observability write must never break the collection loop. */
            logger?.LogDebug("Observability: data_retention run-record write failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// #3399: one oversized-plan sweep tick as an <c>oversized_plan_sweep</c> row under <see cref="FleetServerId"/>, with the
    /// SUCCESS / WARNING vocabulary of <see cref="LogRetentionRunAsync"/>.
    /// <para>An empty backlog still writes <c>rows_collected = 0</c>, so no row past <c>OversizedPlanBacklogSweep.SweepInterval</c> is the
    /// signal.</para>
    /// <para><paramref name="plansCaptured"/> is <c>rows_collected</c>. Other counts go in <paramref name="message"/>: the V110
    /// fetch-phase columns are all-five-or-none and <c>plan_fetch_probe_ids</c> has no counterpart here.</para>
    /// <para><paramref name="targetMs"/> is monitored-server fetch time (<c>sql_duration_ms</c>). The rest of
    /// <paramref name="durationMs"/> is storage.</para>
    /// </summary>
    public static async Task LogOversizedPlanSweepRunAsync(
        NpgsqlDataSource postgres,
        string status,
        int plansCaptured,
        long durationMs,
        long targetMs,
        string? message,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        try
        {
            var text = message;
            if (text is not null && text.Length > 4000)
            {
                text = text.Substring(0, 4000);
            }

            /* A monitored server's error text; after the cut, so a pair the cut split is repaired too (#12893). */
            if (text is not null)
            {
                text = PgCollectorRowWriter.StorableText(text);
            }

            var (elapsed, target, storage) = SplitSweepPhases(durationMs, targetMs);

            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Observability, cancellationToken);
            using var command = new NpgsqlCommand(InsertCollectionLogSql, connection) { CommandTimeout = ServiceCommandDeadlines.SerialLoopSeconds };
            command.Parameters.AddWithValue(CollectionIdGenerator.Next());                                    // log_id
            command.Parameters.AddWithValue(FleetServerId);                                                   // server_id (sentinel)
            command.Parameters.AddWithValue(FleetServerName);                                                 // server_name
            command.Parameters.AddWithValue(OversizedPlanSweepCollectorName);                                 // collector_name
            /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` — see PgCollectorRowWriter. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified)); // collection_time
            command.Parameters.AddWithValue(elapsed);                                                         // duration_ms
            command.Parameters.AddWithValue(status);                                                          // status
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)text ?? DBNull.Value }); // error_message
            command.Parameters.AddWithValue(plansCaptured);                                                   // rows_collected
            command.Parameters.AddWithValue(target);                                                          // sql_duration_ms
            command.Parameters.AddWithValue(storage);                                                         // duckdb_duration_ms

            /* The fan-out rollup columns (#2472), NULL for the retention writer's reason and by the same
               shared-statement rule: the pass iterates SERVERS, not one server's databases, and it keeps no
               per-server timing, so it has no slowest item to name. Three NULLs say that; a count with no
               slowest item beside it is the half-answer the triple's all-or-nothing rule refuses. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // fanout_item_count
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });    // slowest_item
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // slowest_item_ms

            /* V108's phase split, NULL: one run-record covers a whole fleet pass, so there is no single
               open/drain pair to report and no watermark read anywhere in the sweep. Three zeros would claim
               a measured instant open on a row whose target time is a sum over dozens of connections. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // sql_open_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // sql_drain_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // watermark_ms

            /* V109's drain forensics, NULL: the sweep reads one row per fetch by construction and holds no
               target session across the pass, so there is no drain to describe. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });  // drain_rows_read
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });  // drain_bytes_read
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // drain_last_read_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // target_session_id
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // sweep_peer_max_ms

            /* V110's fetch phase sums, NULL — the counts this pass has to report are in error_message
               instead, for the reason the summary above gives: the plan half needs five figures and the fifth
               has no meaning on a claim that returns exactly what it attempts. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_probe_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_target_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_write_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_ids_attempted
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_probe_ids
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_probe_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_target_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_write_ms
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_ids_attempted
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // text_fetch_probe_ids
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value }); // read_source
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_pending
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_pending_oldest_s
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DBNull.Value }); // plan_fetch_left_out
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            /* Failure-isolated by design — an observability write must never break the collection loop. */
            logger?.LogDebug("Observability: oversized_plan_sweep run-record write failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Splits one sweep tick's time into total, target and storage. The stopwatches are separate, so target is clamped to 0..total,
    /// which keeps <c>duration_ms = sql_duration_ms + duckdb_duration_ms</c> true and storage non-negative.
    /// </summary>
    internal static (int Elapsed, int TargetMs, int StorageMs) SplitSweepPhases(long durationMs, long targetMs)
    {
        var elapsed = durationMs < 0 ? 0 : durationMs > int.MaxValue ? int.MaxValue : (int)durationMs;
        var target = targetMs < 0 ? 0 : targetMs > elapsed ? elapsed : (int)targetMs;

        return (elapsed, target, elapsed - target);
    }

    /// <summary>
    /// Upserts the per-server analysis-state marker (V19) after an analysis pass: <c>insufficient_data = true</c> plus the
    /// engine's message when the pass hit the 24h data-span gate. <c>false</c> plus a message when the window itself held zero
    /// facts (#3524/#3551), written only for that shape. <c>false</c> and null for a pass on measured facts. The Viewer's
    /// Recommendations tab never calls the engine and reads this. One row per server. Failure-isolated.
    /// </summary>
    /// <param name="quiet">#13771, for a pass with no finding: true when it saw the server's present state, which stores the message as a
    /// <see cref="QuietPass"/>, false when it did not (<see cref="WriteUnseenAnalysisStateSql"/>). Null for every other pass.</param>
    /// <param name="readUpToUtc">The row's time: the window's end of a quiet pass, so a finding stored while the pass ran stays. Null is now.</param>
    public static async Task WriteAnalysisStateAsync(
        NpgsqlDataSource postgres,
        int serverId,
        bool insufficientData,
        string? message,
        bool? quiet,
        DateTime? readUpToUtc,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        try
        {
            message = quiet == true ? QuietPass.MessageFor(message) : message?.TrimEnd();
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.Observability, cancellationToken);
            using var command = new NpgsqlCommand(quiet == false ? WriteUnseenAnalysisStateSql : WriteAnalysisStateSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(insufficientData);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)message ?? DBNull.Value });
            /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` — see PgCollectorRowWriter. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(readUpToUtc ?? DateTime.UtcNow, DateTimeKind.Unspecified));
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Failure-isolated by design — an observability write must never break the collection loop. */
            logger?.LogDebug("Observability: analysis-state write for server {ServerId} failed: {Message}",
                serverId, ex.Message);
        }
    }
}
