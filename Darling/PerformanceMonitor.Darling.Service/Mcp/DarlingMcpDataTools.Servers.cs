/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpDataTools
{
    /* ═══════════════════════════ discovery / health ═══════════════════════════ */

    [FrontDoorClass(FrontDoorToolClass.FanOut)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "list_servers"), Description("Lists monitored servers with collection freshness status and last collection time. Darling has no live connection to monitored servers: status is derived from how recently each was collected (Online = fresh, Warning = stale, Offline = no recent collection). Lite's status IS a live connection check, independent of whether anything is being collected. <<GUIDE>> Use this first to see available servers before calling other tools. Each row carries monthly_cost_usd, the cost set on the definition (0 means none is set); get_server_settings shows every field edit_server changes. Lists all monitored servers (SQL Server and PostgreSQL), with their collection freshness status and last collection time. Each row says which engine it describes: engine_kind is the raw registry token (sqlserver, postgres, aurora-postgres; null when no connect has stamped the row, the same vocabulary get_fleet_overview uses) and engine_version is the engine-aware version label (\"SQL Server 2022\", \"PostgreSQL 18\", or \"Azure SQL Database\" / \"Azure SQL Managed Instance\" with no year for those two Azure platforms; empty when no version has been collected). sql_version is a DEPRECATED legacy alias carrying the same value as engine_version, kept so existing consumers keep working, read engine_version instead, and never infer the engine from that key's name: a PostgreSQL row's sql_version reads \"PostgreSQL 18\". The service has no live connection to the monitored servers, so status is derived from how recently each server was collected (Online = fresh, Warning = stale, Offline = no recent collection). A server whose data collection is turned off is listed too: it reads Disabled with a reason saying so. The peer_fleets block names the SIBLING Darling stores that monitor the rest of a split fleet, with what each one covers: this server can only NAME them (no cross-store reads), and peer_note says what an empty peer_fleets does and does not prove. same_machine_as lists the names of the OTHER enabled registrations that last reported the same machine identity as this one (empty when none): an address can start reaching another machine, for example after an availability group listener fails over, and then two registrations watch one machine. Nothing is refused and nothing alerts; the list is worked out when you read it, so it clears when the address moves back. An agent-scoped notification route on one of those registrations does not cover the other. A server the service cannot connect to reads Offline at once instead of waiting out the age rule, and its row then carries reason (Server unreachable since <time> UTC and the last connect error), connect_down_since and last_connect_error; connect_down_since and last_connect_error are null otherwise, and so is reason unless the row reads Disabled.")]
    public static Task<string> ListServers(
        NpgsqlDataSource postgres,
        CancellationToken cancellationToken = default) =>
        ListServersCore(postgres, includeDisabled: true, cancellationToken);

    /// <summary>
    /// The <c>list_servers</c> read. <paramref name="includeDisabled"/> is true for the MCP tool (#9087: a server whose collection is off is listed
    /// as Disabled). The web read route passes false, since its pickers feed pages whose reads answer only for a collecting server.
    /// </summary>
    internal static async Task<string> ListServersCore(
        NpgsqlDataSource postgres,
        bool includeDisabled,
        CancellationToken cancellationToken)
    {
        try
        {
            List<DarlingDataReader.ServerListRow> servers;
            try
            {
                servers = await DarlingDataReader.GetServerListAsync(postgres, cancellationToken);
                if (!includeDisabled)
                    servers = servers.Where(server => server.IsEnabled).ToList();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* #3653 (errors one shape): through the shared sentence helper like every other SQL Server-family
                   tool on this SKU, rather than an interpolated sentence of this tool's own. The operation names
                   what was being read so the message loses nothing the ad-hoc one said. */
                return McpHelpers.FormatError("list_servers (reading the servers registry from the store)", ex);
            }

            /* #2339: the empty-registry answer is not the server-list envelope, so it carries the peer
               disclosure explicitly — otherwise it is the one path where the declaration silently vanishes,
               and it is the worst one to lose it on: a store with nothing registered is a fresh or
               just-restarted box, where "no servers here" with no mention of the siblings is the strongest
               version of the wrong conclusion. #6277: it is the `empty` status envelope, the true negative
               get_fleet_overview already answers an empty registry with, and not bare prose: prose is not
               JSON, so the web read surface mapped it to a 400 and the Alert History, FinOps and Job History
               pages logged a console error on a fresh install. */
            if (servers.Count == 0 && DarlingServerResolver.WebAllowedServerIds is null)
                return McpHelpers.Status(
                    "empty",
                    "No servers are registered yet. The service registers each monitored server on its first successful connection."
                    + DarlingPeerDirectory.EmptyRegistryDisclosure(DarlingPeerDirectory.Current));

            if (DarlingServerResolver.WebAllowedServerIds is { } allowedIds)
            {
                servers = servers.Where(server => allowedIds.Contains(server.ServerId)).ToList();
                var names = servers.Select(server => server.ServerName).ToHashSet(StringComparer.OrdinalIgnoreCase);
                servers = servers.Select(server => server with
                {
                    SameMachineAs = server.SameMachineAs?.Where(names.Contains).ToArray()
                }).ToList();
                return RenderServerList(servers, DateTime.UtcNow, DarlingPeerDirectory.Snapshot.Empty);
            }

            return RenderServerList(servers, DateTime.UtcNow, DarlingPeerDirectory.Current);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("list_servers", ex);
        }
    }

    /// <summary>
    /// The <c>list_servers</c> envelope, pure over (registry rows, now, declared peers) so the shape pins without a store (#2339).
    /// <para><c>peer_fleets</c> and <c>peer_note</c> are always present: an empty peer list cannot tell a lone store from undeclared
    /// siblings, and must not suggest "this is the whole fleet".</para>
    /// </summary>
    internal static string RenderServerList(
        IReadOnlyList<DarlingDataReader.ServerListRow> servers,
        DateTime nowUtc,
        DarlingPeerDirectory.Snapshot peers)
    {
        var result = servers.Select(s =>
        {
            /* Engine-aware (#3145): the label for whichever engine the row describes, so a PostgreSQL
               target reads "PostgreSQL 18" instead of the "SQL Server v0" its 0-valued sql_major_version
               used to produce. The engine edition rides in too, so an Azure SQL Database (major 12) or Managed
               Instance reads as that platform instead of "SQL Server 2014". Computed once because it rides
               under two keys below. */
            var engineVersion = MonitoredEngineVersion.DescribeEngineVersion(
                s.EngineKind, s.SqlMajorVersion, s.PostgresMajorVersion, s.SqlEngineEdition);

            /* #7590: a collection newer than the first failure proves the connect works again, so the stored flag no longer counts. */
            var connectDownSince = ServerHealthClassifier.EffectiveConnectDownSince(s.LastCollection, s.ConnectDownSince);

            return new
            {
                server_name = s.ServerName,
                display_name = string.IsNullOrEmpty(s.DisplayName) ? s.ServerName : s.DisplayName,
                /* #3245: the row says which engine it describes, machine-readably. engine_kind is the raw
                   registry token — sqlserver / postgres / aurora-postgres, null when no connect has stamped
                   the row — the same key and vocabulary get_fleet_overview's FleetServerCard publishes, so
                   a consumer keys on a field instead of parsing the label. */
                engine_kind = s.EngineKind,
                engine_version = engineVersion,
                /* Legacy alias of engine_version, kept because a field an MCP client keys on is a consumer
                   API (#3149). The NAME is the misdirection #3245 fixes — a PostgreSQL row reads
                   sql_version: "PostgreSQL 18" — so it is documented as deprecated everywhere the payload
                   is described, and retiring it belongs to a later major of the MCP contract, not here. */
                sql_version = engineVersion,
                /* #9087: a server whose collection is off reads Disabled with the reason, and its stored connect failure is not shown: the
                   service no longer tries it, so that failure is a record of a past attempt and not a current state. */
                status = !s.IsEnabled
                    ? ServerHealthClassifier.DisabledServerStatus
                    : FreshnessStatus(s.LastCollection, s.RegisteredAt, nowUtc, s.ConnectDownSince, s.Attempted),
                /* #7590: a server the service cannot connect to reads Offline at once, and says why here; connect_down_since and last_connect_error are null otherwise, and so is reason unless the row reads Disabled. */
                reason = !s.IsEnabled
                    ? ServerHealthClassifier.DisabledServerReason
                    : connectDownSince.HasValue
                        ? ServerHealthClassifier.UnreachableReason(connectDownSince.Value, s.LastConnectError)
                        : null,
                connect_down_since = s.IsEnabled ? McpHelpers.FormatUtcInstant(connectDownSince) : null,
                last_connect_error = s.IsEnabled && connectDownSince.HasValue ? s.LastConnectError : null,
                read_only = s.ServerName.EndsWith(":RO", StringComparison.Ordinal),
                last_collection = McpHelpers.FormatUtcInstant(s.LastCollection),
                /* #6351: the other enabled registrations that last reported this machine's identity. Worked out at read, never stored. */
                same_machine_as = s.SameMachineAs ?? Array.Empty<string>(),
                /* #6402: the monthly cost the definition holds; 0 means none is set. Read the rest of the editable fields with get_server_settings. */
                monthly_cost_usd = s.MonthlyCostUsd
            };
        });

        return JsonSerializer.Serialize(new
        {
            server_count = servers.Count,
            this_store_covers = peers.ThisStoreCovers.Length == 0 ? null : peers.ThisStoreCovers,
            peer_fleets = peers.Peers.Select(p => new
            {
                name = p.Name,
                covers = p.Covers,
                matches = p.Matches
            }),
            peer_note = peers.Peers.Count == 0
                ? DarlingPeerDirectory.NoPeersDeclaredNote
                : DarlingPeerDirectory.PeersDeclaredNote,
            servers = result
        }, McpHelpers.JsonOptions);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_server_properties"), Description("Gets SQL Server instance properties: edition, version, CPU count, memory, socket/core topology, HADR, clustering, the clock (utc_offset_minutes, time_zone_id), and sqlserver_start_time (UTC). LATEST IS A TIME: the newest snapshot, not a window; captured_at is when it was collected, and on a stalled collector it is the only sign of staleness. time_zone_id is CURRENT_TIMEZONE_ID() (SQL Server 2022+/Azure SQL only); null means a pre-2022 engine, so only the offset in force at captured_at is known, and an instant across a DST transition from it can read an hour off. <<GUIDE>> Gets SQL Server instance properties: edition, version, CPU count, physical memory, socket/core topology, HADR status, clustering, and the server's clock: utc_offset_minutes is the UTC offset in force when the snapshot was collected, and time_zone_id is the engine's own time-zone name (CURRENT_TIMEZONE_ID(), SQL Server 2022+ and Azure SQL only) - a null time_zone_id means a pre-2022 engine, where only the offset is known and any instant on the far side of a DST transition from the snapshot is placed an hour off by that offset. Use for capacity planning and edition-aware recommendations. LATEST IS A TIME: this reads the newest properties snapshot, not a window, and captured_at is the instant it was collected - a core count or memory figure here is what the server reported AT that stamp, and on a server whose collector has stalled the stamp is the only thing that says how stale it is. sqlserver_start_time is when the instance last started, in UTC, an ISO 8601 instant (the stored value is the server's own local time, moved to UTC with this snapshot's time zone, else its offset); read it before you compare a window before a change with one after it, because a restart empties the plan cache, starts memory cold and resets the wait counters, so a rise right after a restart can be the restart and not the change. It is null when the engine did not report it (a login without VIEW SERVER STATE, or VIEW DATABASE STATE on an Azure SQL Database) and when the snapshot recorded neither an offset nor a zone, because a start time with no clock cannot be placed in UTC. ON AN AZURE SQL DATABASE (engine_edition 5) sqlserver_start_time is the start of the engine process on the node hosting the database, so a failover or platform maintenance moves it and it is not a restart of the database itself, and the host's hardware is not the database's allocation: hyperthread_ratio, socket_count, cores_per_socket and physical_memory_mb come back null with a hardware_note, cpu_count is the database's own scheduler count (it can be higher than its vCores), and service_objective with vcore_count says what the database is given.")]
    public static async Task<string> GetServerProperties(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var row = await DarlingDataReader.GetLatestServerPropertiesAsync(postgres, resolved.ServerId, cancellationToken);
            if (row == null)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "server_properties", cancellationToken)
                    ?? McpHelpers.Status("unavailable", $"No server properties available for {resolved.DisplayName}. The properties collector may not have run yet. Check get_collection_health for {resolved.DisplayName} to see if the collector is failing or still waiting for its first run.");

            return ServerPropertiesPayload(resolved.DisplayName, row);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_server_properties", ex);
        }
    }

    /// <summary>
    /// The <c>get_server_properties</c> payload for one snapshot. On an Azure SQL Database (edition 5) the stored hardware fields are the
    /// HOST's, so they are null, <c>cpu_count</c> passes through, <c>vcore_count</c> rides beside <c>service_objective</c>, and a
    /// <c>hardware_note</c> says why.
    /// </summary>
    internal static string ServerPropertiesPayload(string serverName, DarlingDataReader.ServerPropertiesReadRow row)
    {
        /* #11197: the instance start, so a before/after comparison around a change can tell a restart from the change. The stored
           value is the server's own local wall clock, so it goes to UTC through this snapshot's own clock (zone, else offset), the
           pair the row carries. A row with neither has no clock to convert with, and its local value is not passed off as UTC:
           it is null, like a start time the engine never reported. */
        DateTime? startedUtc = row.SqlServerStartTime is { } started && (row.UtcOffsetMinutes.HasValue || !string.IsNullOrEmpty(row.TimeZoneId))
            ? DateTime.SpecifyKind(ServerClock.Resolve(row.TimeZoneId, row.UtcOffsetMinutes).ToUtc(started), DateTimeKind.Utc)
            : null;
        var payload = new
        {
            server = serverName,
            /* #3653: captured_at, the #3637 census's one spelling for a latest read's stamp. This tool
               stamped itself as collection_time before that vocabulary existed and was carried as a
               named allowance; the web surface read none of its keys by that name, so the cut-over is
               clean - no alias, because the census is the contract and a second key for one instant is
               the drift it exists to refuse. */
            captured_at = McpHelpers.FormatUtcInstant(row.CollectionTime),
            edition = row.Edition,
            engine_edition = row.EngineEdition,
            product_version = row.ProductVersion,
            product_level = row.ProductLevel,
            product_update_level = string.IsNullOrEmpty(row.ProductUpdateLevel) ? null : row.ProductUpdateLevel,
            cpu_count = row.CpuCount,
            hyperthread_ratio = row.HyperthreadRatio,
            socket_count = row.SocketCount,
            cores_per_socket = row.CoresPerSocket,
            physical_memory_mb = row.PhysicalMemoryMb,
            is_hadr_enabled = row.IsHadrEnabled,
            is_clustered = row.IsClustered,
            enterprise_features = string.IsNullOrEmpty(row.EnterpriseFeatures) ? null : row.EnterpriseFeatures,
            service_objective = string.IsNullOrEmpty(row.ServiceObjective) ? null : row.ServiceObjective,
            /* V134 (#3653 item 13, Q8): the clock pair. The offset is the one IN FORCE at captured_at,
               which is exact for an instant on the same side of a DST transition and an hour wrong for
               one on the other (#3231); the zone is what can tell the two apart. NULL is a real answer
               for the zone - CURRENT_TIMEZONE_ID() is SQL Server 2022+ / Azure SQL only - and the note
               says what it means rather than leaving a caller to read it as "not collected". Byte-for-byte
               the keys Lite's tool emits. */
            utc_offset_minutes = row.UtcOffsetMinutes,
            time_zone_id = string.IsNullOrEmpty(row.TimeZoneId) ? null : row.TimeZoneId,
            time_zone_note = string.IsNullOrEmpty(row.TimeZoneId)
                ? "time_zone_id is null: a pre-2022 engine (CURRENT_TIMEZONE_ID() is SQL Server 2022+ / Azure SQL only), so only the offset in force at captured_at is known."
                : "time_zone_id is the engine's own zone (CURRENT_TIMEZONE_ID()); utc_offset_minutes is the offset that zone had at captured_at.",
            /* #11197: the instance start, in UTC and null when it cannot be placed (see startedUtc above). It is the same key in Lite's tool. */
            sqlserver_start_time = McpHelpers.FormatUtcInstant(startedUtc)
        };

        if (!ServerHardwareScope.HardwareIsTheHosts(row.EngineEdition))
            return JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);

        var scoped = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
        return ServerHardwareScope.ScopeServerPropertiesPayload(scoped, row.VcoreCount).ToJsonString(McpHelpers.JsonOptions);
    }

    /* ─────────────────────────── list_servers helpers ─────────────────────────── */

    /// <summary>
    /// The freshness-derived status: Fresh is Online, Stale is Warning, long-dead is Offline, never-collected is AwaitingFirstCollection
    /// (a bootstrap state, not an outage). Both instants are UTC.
    /// <para>The ladder is shared with every other status surface (#2473), but <see cref="ServerCollectionStatusRules.McpToken"/> keeps the
    /// one-word never-collected spelling clients already key on.</para>
    /// <para>#3967: the collection log's retention bounds the read, so a server with no history inside it comes back null and its registration
    /// tells Offline from AwaitingFirstCollection.</para>
    /// </summary>
    internal static string FreshnessStatus(
        DateTime? lastCollectionUtc, DateTime? registeredAtUtc, DateTime nowUtc, DateTime? connectDownSinceUtc = null, bool attempted = false) =>
        ServerCollectionStatusRules
            .FromFreshness(ServerHealthClassifier.ClassifyFreshness(
                lastCollectionUtc, registeredAtUtc, DarlingRetentionHorizons.CollectionLogHorizon(nowUtc), nowUtc, connectDownSinceUtc, attempted))
            .McpToken();
}
