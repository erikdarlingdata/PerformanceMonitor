/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The store half of the #2511 engine-capability answer: when the collector serving a read cannot run on this server's engine,
/// returns the <c>not_collected</c> envelope both SKUs emit. The decision and the words come from
/// <see cref="CollectorEngineCapability"/>, shared with Lite's <c>McpEngineCapability</c>.
///
/// <para><c>not_collected</c> and not <c>unavailable</c>: the gap is final on this engine, and <c>unavailable</c> sends an
/// operator to restart a collector (the defect #2511 was filed about).</para>
///
/// <para>Call sites check capability only after their read came back empty, so a server whose registry row says one engine while
/// its rows say another still gets its data. Exceptions run BEFORE the read: <see cref="PostgresTargetSqlServerReadStatusAsync"/>
/// (#7159), because a PostgreSQL target has collection rows and <c>get_server_summary</c>, <c>get_daily_summary</c> and
/// <c>get_daily_summary_range</c> would answer zeros as Healthy, and <see cref="PostgresTargetNotCollectedStatusAsync"/> (#10565) for
/// <c>get_query_store_aborts</c>. Both decide by the engine kind alone.</para>
/// </summary>
internal static class DarlingEngineCapability
{
    /// <summary>
    /// The engine facts the registration upsert stamps on every connect (<see cref="DarlingObservability"/>): the probed
    /// <c>SERVERPROPERTY('EngineEdition')</c>, the engine KIND (#2530), whether the target is Amazon RDS for SQL Server (#6894), and
    /// whether that RDS instance is Web or Express (#6893). A const so Darling.Tests can pin it. $1 server_id.
    ///
    /// <para>One round trip, so the kind axis and the edition or RDS axis never come from different copies of a row.</para>
    /// </summary>
    public const string ServerEngineSql = @"
SELECT sql_engine_edition, engine_kind, is_aws_rds, is_aws_rds_web_or_express, sql_major_version, postgres_major_version
FROM servers
WHERE server_id = $1";

    /// <summary>
    /// The <c>not_collected</c> envelope when <paramref name="collectorName"/> cannot run on this server's engine, or <c>null</c> when it
    /// can. A registry read that FAILS answers null: this path already found no data, and a probe error would be a worse miss.
    /// </summary>
    public static async Task<string?> NotCollectedStatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        CancellationToken cancellationToken = default)
    {
        var (read, message) = await EngineMessageAsync(postgres, serverId, serverName, collectorName, cancellationToken);
        if (!read)
        {
            return null;
        }

        if (message is not null || !IsReadableSecondaryGated(collectorName))
        {
            return message is null ? null : McpHelpers.Status("not_collected", message);
        }

        /* #6554: the collectors skip every readable-secondary database, so on a secondary these reads are empty by design. */
        return await DarlingRuntimePrecondition.QueryStoreReadableSecondaryStatusAsync(postgres, serverId, serverName, cancellationToken);
    }

    /// <summary>
    /// #12273: the engine half of <see cref="NotCollectedStatusAsync"/> as a message, for a composite answer with a status word per part.
    /// Null when the collector can run, or when the registry read failed.
    /// </summary>
    public static async Task<string?> NotCollectedMessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, CancellationToken cancellationToken = default) =>
        (await EngineMessageAsync(postgres, serverId, serverName, collectorName, cancellationToken)).Message;

    /// <summary>The registry read and the engine message. <c>Read</c> is false when the registry read failed.</summary>
    private static async Task<(bool Read, string? Message)> EngineMessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, CancellationToken cancellationToken)
    {
        int engineEdition;
        string? engineKind;
        AwsRdsKind awsRdsKind;
        int sqlMajorVersion;
        int postgresMajorVersion;
        bool? postgresIsInRecovery;
        try
        {
            /* #12033: the stored PostgreSQL major and role ride the same read, so a read replica's writer-only collectors answer not_collected
               here as they do in collection health. A NULL role (never probed) makes no claim. */
            (engineEdition, engineKind, awsRdsKind, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery) = await ReadServerEngineGateFactsAsync(postgres, serverId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (false, null);
        }

        /* #8913: an Aurora server's stored extension census says whether it offers the optional extension this collector reads. Asked only
           for the two collectors that can use the answer, on an Aurora target, so no other read pays for it. */
        var notOffered = await NotOfferedExtensionsAsync(postgres, serverId, engineKind, collectorName, cancellationToken);
        return (true, NotCollectedMessage(serverName, engineEdition, engineKind, collectorName, awsRdsKind, notOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery));
    }

    /// <summary>
    /// #8913: optional extensions the newest census shows as absent, read only for an Aurora target and a collector in
    /// <see cref="CollectorEngineCapability.AuroraOptionalExtensionCollectors"/>. Null when no read applies or the read fails.
    /// </summary>
    internal static Task<System.Collections.Generic.IReadOnlyCollection<string>?> NotOfferedExtensionsAsync(
        NpgsqlDataSource postgres, int serverId, string? engineKind, string collectorName, CancellationToken cancellationToken)
        => ExtensionsNotOffered.ForCollectorAsync(postgres, serverId, engineKind, collectorName, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>
    /// #7374: the engine facts of several servers in ONE registry read, the columns <see cref="ServerEngineGateSql"/> reads for one (#12033: with
    /// the stored PostgreSQL role). $1 the server ids.
    /// </summary>
    public const string ServersEngineSql = @"
SELECT server_id, sql_engine_edition, engine_kind, is_aws_rds, is_aws_rds_web_or_express, sql_major_version, postgres_major_version, is_in_recovery
FROM servers
WHERE server_id = ANY($1)";

    /// <summary>
    /// #7374: which of <paramref name="servers"/> cannot run <paramref name="collectorName"/> on their engine, with each one's
    /// <see cref="CollectorEngineCapability.NotCollectedMessage"/> words, in ONE registry read, so a fleet read can answer
    /// <c>not_collected</c> per server. A server it can run on, or with no registry row, is left out, and so is every server when the
    /// read fails. A fleet read calls it AFTER its read, for the servers that came back with no rows.
    /// </summary>
    public static async Task<System.Collections.Generic.Dictionary<int, string>> NotCollectedReasonsAsync(
        NpgsqlDataSource postgres,
        System.Collections.Generic.IReadOnlyCollection<(int ServerId, string ServerName)> servers,
        string collectorName,
        CancellationToken cancellationToken = default)
    {
        try
        {
            return await NotCollectedReasonsOrThrowAsync(postgres, servers, collectorName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new System.Collections.Generic.Dictionary<int, string>();
        }
    }

    /// <summary>
    /// #10750: <see cref="NotCollectedReasonsAsync"/> for a caller whose fallback is not a miss, so no claim would be a wrong answer. A
    /// failed registry read throws. Only <c>get_headroom_projection</c>'s maintenance section calls it, so a failed read answers that
    /// section's <c>failed</c> and not the SQL Server path's tagging hint.
    /// </summary>
    internal static async Task<System.Collections.Generic.Dictionary<int, string>> NotCollectedReasonsOrThrowAsync(
        NpgsqlDataSource postgres,
        System.Collections.Generic.IReadOnlyCollection<(int ServerId, string ServerName)> servers,
        string collectorName,
        CancellationToken cancellationToken = default)
    {
        var reasons = new System.Collections.Generic.Dictionary<int, string>();
        if (servers.Count == 0)
        {
            return reasons;
        }

        var names = servers.ToDictionary(s => s.ServerId, s => s.ServerName);
        if (ReasonsReadSeam.Value is { } seam)
        {
            await seam(collectorName, cancellationToken);
        }

        await using var command = postgres.CreateCommand(ServersEngineSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = names.Keys.ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var edition = reader.IsDBNull(1) ? CollectorEngineCapability.UnknownEngineEdition : reader.GetInt32(1);
            var kind = reader.IsDBNull(2) ? null : reader.GetString(2);
            var awsRdsKind = CollectorEngineCapability.AwsRdsKindOf(!reader.IsDBNull(3) && reader.GetBoolean(3), !reader.IsDBNull(4) && reader.GetBoolean(4));
            var sqlMajorVersion = reader.IsDBNull(5) ? 0 : reader.GetInt32(5);
            var postgresMajorVersion = reader.IsDBNull(6) ? 0 : reader.GetInt32(6);
            bool? postgresIsInRecovery = reader.IsDBNull(7) ? null : reader.GetBoolean(7);
            if (NotCollectedMessage(names[serverId], edition, kind, collectorName, awsRdsKind, sqlMajorVersion: sqlMajorVersion, postgresMajorVersion: postgresMajorVersion, postgresIsInRecovery: postgresIsInRecovery) is { } message)
            {
                reasons[serverId] = message;
            }
        }

        return reasons;
    }

    /// <summary>Test seam (#10750): runs before the registry read of <see cref="NotCollectedReasonsAsync"/> and
    /// <see cref="NotCollectedReasonsOrThrowAsync"/>, handed the collector name, so a test can fail that one read while the reads beside it
    /// succeed. Unset in production.</summary>
    internal static readonly AsyncLocal<Func<string, CancellationToken, Task>?> ReasonsReadSeam = new();

    /// <summary>The collectors that skip a readable secondary's databases (bit 8 of readonly_reason), so a read of what they store can be empty by design there (#6554).</summary>
    internal static bool IsReadableSecondaryGated(string collectorName) =>
        collectorName is "query_store" or "query_store_forced_plans" or "query_store_hints" or "plan_correction" or "query_store_health";

    /// <summary>
    /// #7159: the <c>not_collected</c> envelope for a read whose every figure comes from SQL Server tables (<c>get_server_summary</c>,
    /// <c>get_daily_summary</c>, <c>get_daily_summary_range</c>) when the server is a PostgreSQL target, else <c>null</c>. It runs
    /// BEFORE the read, because a PostgreSQL target has collection rows and those reads would answer zeros and Healthy. A failed registry
    /// read answers null, as in <see cref="NotCollectedStatusAsync"/>.
    /// </summary>
    public static async Task<string?> PostgresTargetSqlServerReadStatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string toolName,
        CancellationToken cancellationToken = default)
    {
        string? engineKind;
        try
        {
            (_, engineKind, _, _) = await ReadServerEngineAsync(postgres, serverId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }

        return PostgresTargetSqlServerReadStatus(serverName, engineKind, toolName);
    }

    /// <summary>
    /// #10565: the <see cref="NotCollectedStatusAsync"/> envelope for a PostgreSQL target and <paramref name="collectorName"/>, else
    /// <c>null</c>. It runs BEFORE the read, for a read whose own fault (a gate's coverage read that times out) would answer
    /// <c>unavailable</c> there. It decides by the engine kind alone, so on a SQL Server target the read always runs and the edition,
    /// version and readable-secondary (#6554) gates stay on the empty path. A failed registry read answers null.
    /// </summary>
    public static async Task<string?> PostgresTargetNotCollectedStatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        CancellationToken cancellationToken = default)
    {
        int engineEdition;
        string? engineKind;
        AwsRdsKind awsRdsKind;
        int sqlMajorVersion;
        try
        {
            (engineEdition, engineKind, awsRdsKind, sqlMajorVersion) = await ReadServerEngineAsync(postgres, serverId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }

        if (!MonitoredEngineKind.IsPostgres(engineKind))
        {
            return null;
        }

        var notOffered = await NotOfferedExtensionsAsync(postgres, serverId, engineKind, collectorName, cancellationToken);
        return Envelope(serverName, engineEdition, engineKind, collectorName, awsRdsKind, notOffered, sqlMajorVersion);
    }

    /// <summary>The pure half of <see cref="PostgresTargetSqlServerReadStatusAsync"/>: the envelope for this engine kind, or <c>null</c> for a SQL Server target or a kind the store does not record.</summary>
    internal static string? PostgresTargetSqlServerReadStatus(string serverName, string? engineKind, string toolName) =>
        MonitoredEngineKind.IsPostgres(engineKind)
            ? McpHelpers.Status(
                "not_collected",
                $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}. {toolName} reads SQL Server signals (CPU, memory, blocking, " +
                "deadlocks, waits) that this engine does not collect, so it has no figures for this server and never will: any zero or " +
                "Healthy band would be a guess. Read this server through get_fleet_overview for its health card, and the get_pg_* reads " +
                "(get_pg_database_stats, get_pg_deadlocks, get_pg_blocking, get_pg_cpu_utilization, get_pg_wait_stats) for the detail. " +
                "This is a permanent engine capability gap, not a collection outage: checking collection health, " +
                "enabling a collector or starting a capture cannot change it.")
            : null;

    /// <summary>
    /// #6439: the <c>not_collected</c> envelope for the tempdb file I/O read on an Azure SQL Database, else <c>null</c>. <c>file_io_stats</c>
    /// runs there but the database sees only its own files, so no tempdb row can exist. It carries the same engine-gate mark and engine
    /// name as <see cref="NotCollectedStatusAsync"/>'s, so the web page shows its plain "does not have this data" line.
    /// </summary>
    public static async Task<string?> TempDbFileIoNotCollectedStatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        CancellationToken cancellationToken = default) =>
        TempDbFileIoNotCollectedStatus(serverName, await EngineEditionAsync(postgres, serverId, cancellationToken));

    /// <summary>The pure half of <see cref="TempDbFileIoNotCollectedStatusAsync"/>: the envelope for this engine edition, or <c>null</c>.</summary>
    internal static string? TempDbFileIoNotCollectedStatus(string serverName, int engineEdition) =>
        engineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition
            ? McpHelpers.Status(
                "not_collected",
                $"{serverName} runs on {CollectorEngineCapability.DescribeEngineEdition(engineEdition)} (EngineEdition {engineEdition}). " +
                "The file I/O collector runs there, but an Azure SQL Database sees only its own database's files, so this server " +
                "has no tempdb file I/O rows, and never will. " +
                "This is a permanent engine capability gap, not a collection outage: checking collection health, " +
                "enabling a collector or starting a capture cannot change it.")
            : null;

    /// <summary>
    /// The <c>not_collected</c> envelope for this engine and collector, or <c>null</c> when the collector can run there.
    /// <paramref name="awsRdsKind"/> (#6894, #6893) matters only when the collector's gate is closed on that kind of RDS target. NULL
    /// reads as <see cref="AwsRdsKind.None"/>.
    /// </summary>
    private static string? Envelope(
        string serverName, int engineEdition, string? engineKind, string collectorName, AwsRdsKind awsRdsKind,
        System.Collections.Generic.IReadOnlyCollection<string>? extensionsNotOffered = null, int sqlMajorVersion = 0, int postgresMajorVersion = 0, bool? postgresIsInRecovery = null)
    {
        var message = NotCollectedMessage(serverName, engineEdition, engineKind, collectorName, awsRdsKind, extensionsNotOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery);
        return message is null ? null : McpHelpers.Status("not_collected", message);
    }

    /// <summary>
    /// #8942: the PostgreSQL read that answers the same question as a gated SQL Server table, so a refusal on a PostgreSQL target can name
    /// it. Only registered tools whose answer is honest belong here. Absent on purpose: <c>database_size_stats</c> (no read serves the
    /// sizes) and <c>memory_stats</c> (no registered PostgreSQL read answers memory, and <c>get_pg_cpu_utilization</c> is Aurora only).
    /// </summary>
    internal static readonly System.Collections.Generic.IReadOnlyDictionary<string, (string Read, string Answers)> PostgresReadFor =
        new System.Collections.Generic.Dictionary<string, (string Read, string Answers)>(StringComparer.OrdinalIgnoreCase)
        {
            ["wait_stats"] = ("get_pg_wait_trend", "one wait event over time"),
            ["query_stats"] = ("get_pg_query_duration_trend", "one statement's cost over time, with get_pg_top_queries to list the statements"),
            ["session_stats"] = ("get_pg_session_states", "sessions by state over time"),
        };

    /// <summary>
    /// <see cref="CollectorEngineCapability.NotCollectedMessage"/> with, for a PostgreSQL target, the sentence that names the matching
    /// PostgreSQL read from <see cref="PostgresReadFor"/> (#8942). Every Darling read refusal builds its words here.
    /// </summary>
    internal static string? NotCollectedMessage(
        string serverName, int engineEdition, string? engineKind, string collectorName, AwsRdsKind awsRdsKind,
        System.Collections.Generic.IReadOnlyCollection<string>? extensionsNotOffered = null, int sqlMajorVersion = 0, int postgresMajorVersion = 0, bool? postgresIsInRecovery = null)
    {
        var message = CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, collectorName, awsRdsKind, extensionsNotOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery);
        return message is not null && MonitoredEngineKind.IsPostgres(engineKind) && PostgresReadFor.TryGetValue(collectorName, out var read)
            ? $"{message} For a PostgreSQL target, {read.Read} reads {read.Answers}."
            : message;
    }

    /// <summary>#6178: every registered server, enabled or not: the fleet a read with no server named would have covered.</summary>
    public const string RegisteredServersSql = @"
SELECT server_id, server_name
FROM servers
ORDER BY server_name";

    /// <summary>
    /// #6178: the <c>not_collected</c> envelope for a read that covers every registered server and found nothing, when
    /// <paramref name="collectorName"/> cannot run on ANY of them. It returns the first server's <see cref="NotCollectedStatusAsync"/>
    /// envelope, and <c>null</c> when one server could have had the data or the fleet cannot be read or is empty.
    /// </summary>
    public static async Task<string?> FleetNotCollectedStatusAsync(
        NpgsqlDataSource postgres,
        string collectorName,
        CancellationToken cancellationToken = default) =>
        await FleetNotCollectedMessageAsync(postgres, collectorName, cancellationToken) is { } message
            ? McpHelpers.Status("not_collected", message)
            : null;

    /// <summary>
    /// #8942: whether any server in the caller's scope is a PostgreSQL target, so a SQL Server only read can say so beside its
    /// <c>empty</c> on a mixed store. Reads the same servers as <see cref="DarlingServerResolver.WebAllowedServerIds"/>. A failed read is false.
    /// </summary>
    public static async Task<bool> AnyPostgresTargetAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        try
        {
            var allowedIds = DarlingServerResolver.WebAllowedServerIds;
            await using var command = postgres.CreateCommand("SELECT server_id, engine_kind FROM servers WHERE engine_kind IS NOT NULL");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if ((allowedIds is null || allowedIds.Contains(reader.GetInt32(0))) && MonitoredEngineKind.IsPostgres(reader.GetString(1)))
                {
                    return true;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }

        return false;
    }

    /// <summary>
    /// #8942: the words of <see cref="FleetNotCollectedStatusAsync"/> without the envelope, for a read that adds its own sentence. Under a
    /// web scope it asks only about the servers the caller can see (<see cref="DarlingServerResolver.WebAllowedServerIds"/>).
    /// </summary>
    public static async Task<string?> FleetNotCollectedMessageAsync(
        NpgsqlDataSource postgres,
        string collectorName,
        CancellationToken cancellationToken = default)
    {
        var servers = new System.Collections.Generic.List<(int ServerId, string ServerName)>();
        var allowedIds = DarlingServerResolver.WebAllowedServerIds;
        try
        {
            await using var command = postgres.CreateCommand(RegisteredServersSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var serverId = reader.GetInt32(0);
                if (allowedIds is null || allowedIds.Contains(serverId))
                {
                    servers.Add((serverId, reader.GetString(1)));
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }

        string? first = null;
        foreach (var (serverId, serverName) in servers)
        {
            /* The same answer NotCollectedStatusAsync gives one server; a registry read that fails makes no claim. #12033: the stored PostgreSQL
               major and role ride the same read, so a fleet of read replicas answers not_collected for a writer-only collector as each does alone. */
            string? envelope;
            try
            {
                var (engineEdition, engineKind, awsRdsKind, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery) = await ReadServerEngineGateFactsAsync(postgres, serverId, cancellationToken);
                envelope = NotCollectedMessage(serverName, engineEdition, engineKind, collectorName, awsRdsKind, sqlMajorVersion: sqlMajorVersion, postgresMajorVersion: postgresMajorVersion, postgresIsInRecovery: postgresIsInRecovery);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return null;
            }

            if (envelope is null) return null;
            first ??= envelope;
        }

        return first;
    }

    /// <summary>
    /// #6178: whether the newest stored server properties say this database is on Azure SQL Database Hyperscale (the edition or an
    /// <c>HS_</c> service objective). A missing row or a failed read is false. A cancellation still propagates.
    /// </summary>
    public static async Task<bool> IsHyperscaleAsync(
        NpgsqlDataSource postgres,
        int serverId,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var row = await DarlingDataReader.GetLatestServerPropertiesAsync(postgres, serverId, cancellationToken);
            return row is not null && HyperscaleLogSize.IsHyperscaleTier(row.Edition, row.ServiceObjective);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>
    /// The server's probed engine edition, or <see cref="CollectorEngineCapability.UnknownEngineEdition"/> when the registry has none
    /// or the read fails, which makes no claim. A read that HAS data asks this when one field has no source on some engine
    /// (<c>get_memory_stats</c>' memory state on an Azure SQL Database). A cancellation still propagates.
    /// </summary>
    public static async Task<int> EngineEditionAsync(
        NpgsqlDataSource postgres,
        int serverId,
        CancellationToken cancellationToken = default)
    {
        try
        {
            return (await ReadServerEngineAsync(postgres, serverId, cancellationToken)).EngineEdition;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return CollectorEngineCapability.UnknownEngineEdition;
        }
    }

    /// <summary>
    /// The server's probed engine edition, engine kind and Amazon RDS kind, defaulting to
    /// <see cref="CollectorEngineCapability.UnknownEngineEdition"/>, <c>null</c> and <see cref="AwsRdsKind.None"/> for no row or a NULL.
    /// The RDS facts (V225, V226) ride the same row so a message never mixes two states of one server. The edition stays the real
    /// <c>SERVERPROPERTY('EngineEdition')</c> even for an RDS Web or Express instance (#6893).
    ///
    /// <para>A PostgreSQL target always has edition 0 (<c>SERVERPROPERTY</c> does not exist there), so the KIND carries the fact. A NULL
    /// kind is a row no connect has stamped since V82 (#2530) and makes no claim on that axis.</para>
    /// </summary>
    internal static async Task<(int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind, int SqlMajorVersion)> ReadServerEngineAsync(
        NpgsqlDataSource postgres,
        int serverId,
        CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(ServerEngineSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
        {
            return (CollectorEngineCapability.UnknownEngineEdition, null, AwsRdsKind.None, 0);
        }

        var edition = reader.IsDBNull(0) ? CollectorEngineCapability.UnknownEngineEdition : reader.GetInt32(0);
        var kind = reader.IsDBNull(1) ? null : reader.GetString(1);
        var isAwsRds = !reader.IsDBNull(2) && reader.GetBoolean(2);
        var isAwsRdsWebOrExpress = !reader.IsDBNull(3) && reader.GetBoolean(3);
        /* #9099: the probed SQL Server major (0 when never probed, or a PostgreSQL target) is what lets a collector the server's version is too
           old for say so, in the words the Lite twin uses, instead of reading as a failing collector. */
        var sqlMajorVersion = reader.IsDBNull(4) ? 0 : reader.GetInt32(4);
        return (edition, kind, CollectorEngineCapability.AwsRdsKindOf(isAwsRds, isAwsRdsWebOrExpress), sqlMajorVersion);
    }

    /// <summary>The columns <see cref="ServerEngineSql"/> reads plus the stored PostgreSQL role (V366, #12027), for the per-server collection-health gate. $1 server_id.</summary>
    public const string ServerEngineGateSql = CollectorOutcomeStatements.ServerEngineGateSql;

    /// <summary>
    /// #12027: every fact the per-server collection-health gate asks <see cref="FleetEngineGatedCollectors.For"/> with, in ONE read:
    /// <see cref="ReadServerEngineAsync"/>'s answer plus the stored PostgreSQL major and role. A NULL major is 0 and a NULL role is
    /// null, and neither makes a claim.
    /// </summary>
    internal static async Task<(int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind, int SqlMajorVersion, int PostgresMajorVersion, bool? PostgresIsInRecovery)> ReadServerEngineGateFactsAsync(
        NpgsqlDataSource postgres,
        int serverId,
        CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(ServerEngineGateSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
        {
            return (CollectorEngineCapability.UnknownEngineEdition, null, AwsRdsKind.None, 0, 0, null);
        }

        var edition = reader.IsDBNull(0) ? CollectorEngineCapability.UnknownEngineEdition : reader.GetInt32(0);
        var kind = reader.IsDBNull(1) ? null : reader.GetString(1);
        var isAwsRds = !reader.IsDBNull(2) && reader.GetBoolean(2);
        var isAwsRdsWebOrExpress = !reader.IsDBNull(3) && reader.GetBoolean(3);
        var sqlMajorVersion = reader.IsDBNull(4) ? 0 : reader.GetInt32(4);
        var postgresMajorVersion = reader.IsDBNull(5) ? 0 : reader.GetInt32(5);
        bool? inRecovery = reader.IsDBNull(6) ? null : reader.GetBoolean(6);
        return (edition, kind, CollectorEngineCapability.AwsRdsKindOf(isAwsRds, isAwsRdsWebOrExpress), sqlMajorVersion, postgresMajorVersion, inRecovery);
    }

    /// <summary>
    /// The collector table an analysis read (get_analysis_findings, get_analysis_facts) asks "was this window collected at all" of,
    /// chosen by <see cref="PerformanceMonitor.Darling.Analysis.DarlingAnalysisService.CoverageTableFor"/> (#7194): <c>wait_stats</c>
    /// for a SQL Server target, <c>pg_database_stats</c> for a PostgreSQL one.
    /// </summary>
    internal static async Task<string> AnalysisCoverageTableAsync(
        NpgsqlDataSource postgres,
        int serverId,
        CancellationToken cancellationToken)
    {
        var (_, kind, _, _) = await ReadServerEngineAsync(postgres, serverId, cancellationToken);
        return PerformanceMonitor.Darling.Analysis.DarlingAnalysisService.CoverageTableFor(kind);
    }

    /// <summary>
    /// The registry's two PostgreSQL facts for one server (the major, V100 #2653, and the kind, V82 #2530) in ONE round trip, so an
    /// explanation never names a major from one server's row and an engine from a stale copy. A const so tests can pin the shape. $1 server_id.
    /// </summary>
    public const string PostgresTargetFactsSql = @"
SELECT postgres_major_version, engine_kind
FROM servers
WHERE server_id = $1";

    /// <summary>
    /// The target's probed PostgreSQL major and its engine KIND token, each <c>null</c> when the registry makes no claim: no row, a server
    /// no connect has stamped since the column landed, or a SQL Server target. Decode the token through <see cref="MonitoredEngineKind"/>.
    ///
    /// <para>Neither null is an error. A null major must not render as a version, and a null kind must not read as "not Aurora"
    /// (<see cref="MonitoredEngineKind.IsAurora"/> answers false for null). With no claim, callers say nothing, since a wrong version or
    /// engine in an explanation is worse than an unexplained NULL.</para>
    ///
    /// <para>A failed registry read answers both nulls, as <see cref="NotCollectedStatusAsync"/> does: this runs on a path that already has
    /// its data.</para>
    /// </summary>
    public static async Task<(int? PostgresMajorVersion, string? EngineKind)> PostgresTargetFactsAsync(
        NpgsqlDataSource postgres,
        int serverId,
        CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = postgres.CreateCommand(PostgresTargetFactsSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);

            if (!await reader.ReadAsync(cancellationToken))
            {
                return (null, null);
            }

            return (
                reader.IsDBNull(0) ? null : reader.GetInt32(0),
                reader.IsDBNull(1) ? null : reader.GetString(1));
        }
        catch (Exception)
        {
            return (null, null);
        }
    }
}
