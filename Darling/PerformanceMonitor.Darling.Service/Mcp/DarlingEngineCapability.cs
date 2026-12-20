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
/// The store half of the #2511 engine-capability answer: reads this server's probed engine edition and, when
/// the collector serving a read cannot run on that engine, returns the <c>not_collected</c> envelope both
/// SKUs emit. The DECISION and the WORDS both come from
/// <see cref="CollectorEngineCapability"/> — nothing about which collectors are gated, and nothing about how
/// the gap is described, lives in this file or in its Lite twin (<c>McpEngineCapability</c>).
///
/// <para><b>Why <c>not_collected</c> rather than <c>unavailable</c>.</b> The miss vocabulary already has the
/// right word: <c>not_collected</c> is "the input names something this server does not collect", which is
/// exactly true and final here. <c>unavailable</c> means "supported here, just not retrievable now", and it
/// sends an operator hunting for a collector to restart — which is the defect #2511 was filed about, not the
/// fix for it.</para>
///
/// <para><b>Called only on the miss path.</b> Every call site checks capability after its read came back
/// empty, never before it. That costs nothing in the common case, and — more importantly — a server whose
/// registry row says one engine while its collected rows say another (a re-registration, a restored
/// database) still gets its DATA rather than a confident explanation of why it cannot have any.
/// The first exception is <see cref="PostgresTargetSqlServerReadStatusAsync"/> (#7159), which runs BEFORE the read: a PostgreSQL target
/// has collection rows, so <c>get_server_summary</c>, <c>get_daily_summary</c> and <c>get_daily_summary_range</c> never miss there and
/// would answer zeros and Healthy bands nothing measured. The price is that a <c>server_id</c> re-pointed from SQL Server to PostgreSQL
/// no longer reads its SQL Server history through those three tools. <see cref="PostgresTargetNotCollectedStatusAsync"/> (#10565) runs before
/// <c>get_query_store_aborts</c>' read for the same kind of reason, and also decides by the engine kind alone.</para>
/// </summary>
internal static class DarlingEngineCapability
{
    /// <summary>
    /// The engine facts the registration upsert stamps on every connect
    /// (<see cref="DarlingObservability"/>): the probed <c>SERVERPROPERTY('EngineEdition')</c>, since
    /// V82 (#2530) the target's engine KIND, since V225 (#6894) whether the target is Amazon RDS for SQL Server, and since
    /// V226 (#6893) whether that RDS instance is on the Web or Express edition.
    /// Exposed as a const so Darling.Tests can pin the dialect without a live store. $1 server_id.
    ///
    /// <para>ONE round trip for all four, deliberately: they are read together on every miss, and separate reads would
    /// also make it possible to answer the kind axis from one server's row and the edition or RDS axis from a stale
    /// copy of another's. The service migrates its store to the current version before it serves, so the V225 and V226
    /// columns are always there for it.</para>
    /// </summary>
    public const string ServerEngineSql = @"
SELECT sql_engine_edition, engine_kind, is_aws_rds, is_aws_rds_web_or_express, sql_major_version, postgres_major_version
FROM servers
WHERE server_id = $1";

    /// <summary>
    /// The <c>not_collected</c> envelope when <paramref name="collectorName"/> cannot run on this server's
    /// engine, or <c>null</c> when it can — in which case the caller falls through to its own
    /// <c>empty</c>/<c>unavailable</c> miss, unchanged.
    ///
    /// <para>A registry read that FAILS answers null, deliberately. This runs on a path that has already
    /// found no data; turning a capability probe into a read error would replace one honest miss with a
    /// worse one.</para>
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
    /// #12273: the engine half of <see cref="NotCollectedStatusAsync"/> as a message, for a composite answer that carries its own status word
    /// per part. The message when <paramref name="collectorName"/> cannot run on this server's engine, otherwise null (including a failed
    /// registry read, which makes no claim).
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
    /// #8913: the optional extensions the newest census shows as absent on this server, read only for an Aurora target and a collector in
    /// <see cref="CollectorEngineCapability.AuroraOptionalExtensionCollectors"/>. Null when no read applies or the read fails, which makes
    /// no claim.
    /// </summary>
    internal static async Task<System.Collections.Generic.IReadOnlyCollection<string>?> NotOfferedExtensionsAsync(
        NpgsqlDataSource postgres, int serverId, string? engineKind, string collectorName, CancellationToken cancellationToken)
    {
        if (!MonitoredEngineKind.IsAurora(engineKind) || !CollectorEngineCapability.AuroraOptionalExtensionCollectors.Contains(collectorName))
        {
            return null;
        }

        var byServer = await ExtensionsNotOffered.ReadAsync(postgres, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);
        return byServer.TryGetValue(serverId, out var names) ? names : null;
    }

    /// <summary>
    /// #7374: the engine facts of several servers in ONE registry read, the columns <see cref="ServerEngineGateSql"/> reads for one (#12033: with
    /// the stored PostgreSQL role). $1 the server ids.
    /// </summary>
    public const string ServersEngineSql = @"
SELECT server_id, sql_engine_edition, engine_kind, is_aws_rds, is_aws_rds_web_or_express, sql_major_version, postgres_major_version, is_in_recovery
FROM servers
WHERE server_id = ANY($1)";

    /// <summary>
    /// #7374: which of <paramref name="servers"/> cannot run <paramref name="collectorName"/> on their engine (a PostgreSQL target for
    /// a read of SQL Server sources), with the reason each one's <see cref="NotCollectedStatusAsync"/> envelope gives (the same
    /// <see cref="CollectorEngineCapability.NotCollectedMessage"/> words), so a fleet read can answer <c>not_collected</c> per server as
    /// the one-server form does. One registry read for all of them. A server it can run on, or whose registry row is missing, is left out
    /// of the answer (no claim), and so is every server when the read fails, exactly as <see cref="NotCollectedStatusAsync"/> answers
    /// null. A fleet read calls it AFTER its read, for the servers that came back with no rows (the contract in this class's summary).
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
    /// #10750: <see cref="NotCollectedReasonsAsync"/> for a caller whose own fallback is not a miss, where no claim would be a wrong answer.
    /// A registry read that fails throws here, so the caller answers the failure. Only <c>get_headroom_projection</c>'s maintenance section
    /// calls it: with no reason it goes down the SQL Server path, whose answer for an untagged server is a tagging hint, so a failed read
    /// answers that section's <c>failed</c> instead. A server it can run on, or whose registry row is missing, is left out, as there.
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
    /// #7159: the <c>not_collected</c> envelope for a read whose every figure comes from SQL Server tables (CPU, memory, blocking,
    /// deadlocks, waits: <c>get_server_summary</c>, <c>get_daily_summary</c>, <c>get_daily_summary_range</c>) when the server is a
    /// PostgreSQL target, or <c>null</c> on any other engine. Unlike <see cref="NotCollectedStatusAsync"/> this runs BEFORE the read,
    /// because a PostgreSQL target has collection rows, so those reads never miss: they answer zeros nothing measured and call every
    /// collected day Healthy. A registry read that fails answers null, for the reason <see cref="NotCollectedStatusAsync"/> gives.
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
    /// #10565: the <c>not_collected</c> envelope <see cref="NotCollectedStatusAsync"/> gives a PostgreSQL target for
    /// <paramref name="collectorName"/>, in the same words, or <c>null</c> on any other engine. It runs BEFORE the read, for a read whose
    /// own fault (a gate's coverage read that times out) would answer <c>unavailable</c> on a PostgreSQL target. Like
    /// <see cref="PostgresTargetSqlServerReadStatusAsync"/> it decides by the engine kind alone, so on a SQL Server target the read always runs:
    /// the edition and version gates and the readable-secondary gate (#6554) stay on the empty path, where they never answer over stored rows.
    /// A registry read that fails answers null, for the reason <see cref="NotCollectedStatusAsync"/> gives.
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
    /// #6439: the <c>not_collected</c> envelope for the tempdb file I/O read on an Azure SQL Database, or <c>null</c> on any other
    /// engine. <c>file_io_stats</c> runs there, but the database sees only its own files, so a tempdb row never exists and no
    /// collector setting can make one. The sentence carries the same engine-gate mark and engine name as
    /// <see cref="NotCollectedStatusAsync"/>'s, so the web page shows the same plain "Azure SQL Database does not have this
    /// data." line as its other Azure panels instead of sending the reader to check collection.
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
    /// <paramref name="awsRdsKind"/> is the registry's Amazon RDS facts from the same row as the engine facts (#6894, #6893). It only matters
    /// when the collector's own gate is closed on that kind of RDS target, and NULL (never stamped, or a PostgreSQL target) reads as
    /// <see cref="AwsRdsKind.None"/>: no RDS claim.
    /// </summary>
    private static string? Envelope(
        string serverName, int engineEdition, string? engineKind, string collectorName, AwsRdsKind awsRdsKind,
        System.Collections.Generic.IReadOnlyCollection<string>? extensionsNotOffered = null, int sqlMajorVersion = 0, int postgresMajorVersion = 0, bool? postgresIsInRecovery = null)
    {
        var message = NotCollectedMessage(serverName, engineEdition, engineKind, collectorName, awsRdsKind, extensionsNotOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery);
        return message is null ? null : McpHelpers.Status("not_collected", message);
    }

    /// <summary>
    /// #8942: the PostgreSQL read that answers the same question as a SQL Server table, keyed by the gated table (the collector name every
    /// engine-gated read asks the gate about). A refusal on a PostgreSQL target names it, so the caller does not have to guess which
    /// <c>get_pg_*</c> read to try next. Only reads that are registered tools belong here, and only where the PostgreSQL read honestly answers the
    /// same question. Two keys are absent on purpose: <c>database_size_stats</c> (<c>pg_database_size_stats</c> collects sizes, but no read serves
    /// them) and <c>memory_stats</c> (it gates <c>get_memory_stats</c> and <c>get_memory_trend</c> too, and <c>get_pg_cpu_utilization</c> answers CPU on
    /// Amazon Aurora only, so no registered PostgreSQL read answers memory).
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
    /// <paramref name="collectorName"/> cannot run on ANY of them (a fleet of only Azure SQL Databases). It asks
    /// <see cref="NotCollectedStatusAsync"/> about each server and returns the first envelope, which names the engine and the
    /// collector (for a fleet of several, the first server). It returns <c>null</c> when at least one server could have had the
    /// data, or when the fleet cannot be read or is empty, so the caller keeps its own <c>empty</c> answer.
    /// </summary>
    public static async Task<string?> FleetNotCollectedStatusAsync(
        NpgsqlDataSource postgres,
        string collectorName,
        CancellationToken cancellationToken = default) =>
        await FleetNotCollectedMessageAsync(postgres, collectorName, cancellationToken) is { } message
            ? McpHelpers.Status("not_collected", message)
            : null;

    /// <summary>
    /// #8942: whether any server in the caller's scope is a PostgreSQL target, so a read that covers SQL Server only can say so beside its
    /// true-negative <c>empty</c> on a mixed store. It reads the same servers the scoped fleet reads do (<see cref="DarlingServerResolver.WebAllowedServerIds"/>).
    /// A failed read is false: no claim.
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
    /// #8942: the words of <see cref="FleetNotCollectedStatusAsync"/> without the envelope, for a read that adds its own sentence. Under a web
    /// scope it asks only about the servers the scoped read covers (<see cref="DarlingServerResolver.WebAllowedServerIds"/>), so neither the
    /// decision nor a server name comes from a server the caller cannot see.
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
    /// #6178: whether the newest stored server properties say this server's database is on Azure SQL Database Hyperscale (the
    /// stored edition or an <c>HS_</c> service objective). A missing row or a failed read is false, so the caller falls back to
    /// reading Hyperscale from its own rows. A cancellation still propagates.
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
    /// The server's probed engine edition from the registry, or <see cref="CollectorEngineCapability.UnknownEngineEdition"/>
    /// when the registry has none or the read fails. The unknown edition makes no claim, so a failed read leaves every
    /// answer as it was. A read that HAS data asks this too when one of its fields has no source on some engine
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
    /// <see cref="CollectorEngineCapability.UnknownEngineEdition"/>, <c>null</c> and <see cref="AwsRdsKind.None"/> when the registry has no
    /// row or a NULL. The RDS facts (V225, V226) ride the same row so a message never mixes two states of one server. The edition is the
    /// real <c>SERVERPROPERTY('EngineEdition')</c> even for an RDS Web or Express instance (#6893): the Web or Express fact is its own column.
    ///
    /// <para>The two NULLs mean different things and are both correct. A PostgreSQL target always has edition
    /// 0 — <c>SERVERPROPERTY</c> does not exist there — so the edition is unknown for it permanently, and it
    /// is the KIND that carries the fact. A NULL kind is a row no connect has stamped since V82 landed, which
    /// makes no claim on that axis and leaves the edition axis answering exactly as it did before (#2530).</para>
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
    public const string ServerEngineGateSql = @"
SELECT sql_engine_edition, engine_kind, is_aws_rds, is_aws_rds_web_or_express, sql_major_version, postgres_major_version, is_in_recovery
FROM servers
WHERE server_id = $1";

    /// <summary>
    /// #12027: every fact the per-server collection-health gate asks <see cref="FleetEngineGatedCollectors.For"/> with, in ONE read: what
    /// <see cref="ReadServerEngineAsync"/> answers, plus the stored PostgreSQL major and role. A NULL major (not probed) is 0 and a NULL
    /// role is null, and neither makes a claim, so an older row answers as it did before.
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
    /// The collector table an analysis read (get_analysis_findings, get_analysis_facts) asks "was this window collected at all"
    /// of, chosen from the registry's engine kind by <see cref="PerformanceMonitor.Darling.Analysis.DarlingAnalysisService.CoverageTableFor"/>
    /// (#7194): <c>wait_stats</c> for a SQL Server target, <c>pg_database_stats</c> for a PostgreSQL one. One registry read, the
    /// same column <see cref="ReadServerEngineAsync"/> answers the <c>not_collected</c> envelopes from.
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
    /// The registry's two PostgreSQL facts for one server (the major from V100 #2653, the kind from V82
    /// #2530). $1 server_id.
    ///
    /// <para>ONE round trip for both, for the reason <see cref="ServerEngineSql"/> gives one axis over: they
    /// are read together by every caller that has a NULL column to explain, and two reads would make it
    /// possible to answer the VERSION axis from this server's row and the FLAVOUR axis from a stale copy —
    /// which is how an explanation ends up naming a major belonging to one server and an engine belonging to
    /// another. Exposed as a const so the tests can pin the shape without a live store.</para>
    /// </summary>
    public const string PostgresTargetFactsSql = @"
SELECT postgres_major_version, engine_kind
FROM servers
WHERE server_id = $1";

    /// <summary>
    /// The target's probed PostgreSQL major and its engine KIND token, each <c>null</c> when the registry
    /// makes no claim about that fact — no row, a server no connect has stamped since the rung adding the
    /// column landed, or a SQL Server target, where the major is not a fact about that server at all.
    /// Decode the token through <see cref="MonitoredEngineKind"/> rather than comparing strings.
    ///
    /// <para><b>Neither null is an error.</b> A null major must not be rendered as a version, and a null
    /// kind must not be read as "not Aurora". Callers use these to decide whether they may state that a
    /// column is structurally absent on this server's version or on its flavour; with no claim they say
    /// nothing rather than guessing, because a wrong version or a wrong engine inside an explanation is
    /// worse than an unexplained NULL. <see cref="MonitoredEngineKind.IsAurora"/> already answers false for
    /// null, which is the direction that stays honest.</para>
    ///
    /// <para>A registry read that FAILS answers both nulls, for the reason
    /// <see cref="NotCollectedStatusAsync"/> does: this runs on a path that already has its data, and a
    /// capability probe must never turn a good answer into a read error.</para>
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
