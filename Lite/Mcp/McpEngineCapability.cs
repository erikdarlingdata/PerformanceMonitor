/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// Returns <c>not_collected</c>, not <c>unavailable</c> (the gap is permanent), when a read's collector cannot run on this
/// server's engine (#2511). Words shared with Darling via <see cref="CollectorEngineCapability"/>. Called only on the miss
/// path, so a server whose registry row disagrees with its collected rows still gets data.
/// </summary>
internal static class McpEngineCapability
{
    /// <summary>
    /// The <c>not_collected</c> envelope when <paramref name="collectorName"/> cannot run on this server's engine, or <c>null</c>
    /// when it can and the caller falls through to its own <c>empty</c>/<c>unavailable</c> miss.
    /// A failed store read answers null: this runs after a miss, and a probe error must not replace one honest miss with a worse one.
    /// </summary>
    public static async Task<string?> NotCollectedStatusAsync(
        LocalDataService dataService,
        int serverId,
        string serverName,
        string collectorName,
        AwsRdsKind awsRdsKind,
        int sqlMajorVersion = 0)
    {
        var engineEdition = await EngineEditionAsync(dataService, serverId);

        /* engineKind: null — "make no claim on the engine-KIND axis" (#2530). Lite has no PostgreSQL target
           seam at all: nothing in this SKU ever sets CollectorTargetEngine.PostgreSql, its DuckDB schema
           generator emits SQL Server definitions only, and its servers table has no engine_kind column to
           read. Passing the constant MonitoredEngineKind.SqlServer would be true today and would be a lie
           the compiler could not find on the day that changes; null is behaviour-identical here (a SQL
           Server collector on a SQL Server target makes no kind claim either way) and cannot become wrong.
           The parameter is REQUIRED rather than defaulted so that decision is visible at the call site
           instead of being made by omission. awsRdsKind is required for the same reason (#6894). */
        var engineEnvelope = Envelope(serverName, engineEdition, collectorName, awsRdsKind, sqlMajorVersion);
        if (engineEnvelope is not null || collectorName is not ("query_store" or "plan_correction" or "query_store_health"))
        {
            return engineEnvelope;
        }

        /* #6554: the collectors skip every readable-secondary database, so on a secondary these reads are empty by design. */
        return await McpRuntimePrecondition.QueryStoreReadableSecondaryStatusAsync(dataService, serverId, serverName);
    }

    /// <summary>
    /// #6894, #6893: the same answer for a collector Amazon RDS gates off (running_jobs, and on Web and Express the four Extended Events
    /// captures). RDS reports an ordinary edition, so the facts come from the server's connection status through the server manager.
    /// </summary>
    public static Task<string?> NotCollectedStatusAsync(
        LocalDataService dataService,
        ServerManager serverManager,
        int serverId,
        string serverName,
        string collectorName)
    {
        var awsRdsKind = AwsRdsKindOf(serverManager, serverId);
        var sqlMajorVersion = SqlMajorVersionOf(serverManager, serverId);
        return NotCollectedStatusAsync(dataService, serverId, serverName, collectorName, awsRdsKind: awsRdsKind, sqlMajorVersion: sqlMajorVersion);
    }

    /// <summary>The <c>not_collected</c> envelope for this engine and collector, or <c>null</c> when the collector can run there.
    /// No engine-kind claim, for the reason given in <see cref="NotCollectedStatusAsync"/>.</summary>
    private static string? Envelope(string serverName, int engineEdition, string collectorName, AwsRdsKind awsRdsKind, int sqlMajorVersion = 0)
    {
        var message = CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind: null, collectorName, awsRdsKind, sqlMajorVersion: sqlMajorVersion);
        return message is null ? null : McpHelpers.Status(CollectorRuntimePrecondition.NotCollectedStatusWord, message);
    }

    /// <summary>
    /// #6912: splits a server's collection-health rows into those its engine runs and the ones it does not. A collector the engine does
    /// not run writes no new row, so an old failing row (an Amazon RDS Web or Express server's SESSION_MISSING for <c>attention</c>,
    /// #6893) would keep its FAILING band. Those read <c>not_collected</c> through the gate the reads use. A failed edition read makes no claim.
    /// </summary>
    public static async Task<(List<CollectorHealthRow> Running, List<object> NotCollected)> SplitCollectionHealthByEngineAsync(
        LocalDataService dataService,
        ServerManager serverManager,
        int serverId,
        string serverName,
        List<CollectorHealthRow> rows)
    {
        var engineEdition = await EngineEditionAsync(dataService, serverId);
        var awsRdsKind = AwsRdsKindOf(serverManager, serverId);
        return SplitCollectionHealthByEngine(serverName, engineEdition, awsRdsKind, rows, SqlMajorVersionOf(serverManager, serverId));
    }

    /// <summary>The pure half of <see cref="SplitCollectionHealthByEngineAsync"/>: the engine facts are given.</summary>
    internal static (List<CollectorHealthRow> Running, List<object> NotCollected) SplitCollectionHealthByEngine(
        string serverName, int engineEdition, AwsRdsKind awsRdsKind, List<CollectorHealthRow> rows, int sqlMajorVersion = 0)
    {
        var running = new List<CollectorHealthRow>();
        var notCollected = new List<object>();
        foreach (var row in rows)
        {
            var message = CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind: null, row.CollectorName, awsRdsKind, sqlMajorVersion: sqlMajorVersion);
            if (message is null)
            {
                running.Add(row);
            }
            else
            {
                notCollected.Add(new { collector = row.CollectorName, status = CollectorRuntimePrecondition.NotCollectedStatusWord, message });
            }
        }

        return (running, notCollected);
    }

    /// <summary>#14511: the <c>not_collected</c> row of one named collector with no logged run, or null when this server can run it.
    /// Every server Lite monitors is SQL Server, so a PostgreSQL collector gets the engine's reason. An Always On collector gets the
    /// Always On sentence when <paramref name="alwaysOnOff"/>.</summary>
    public static async Task<object?> NotCollectedRowAsync(
        LocalDataService dataService, ServerManager serverManager, int serverId, string serverName, string collectorName, bool alwaysOnOff)
    {
        var message = CollectorEngineCapability.NotCollectedMessage(
            serverName, await EngineEditionAsync(dataService, serverId), MonitoredEngineKind.SqlServer, collectorName,
            AwsRdsKindOf(serverManager, serverId), sqlMajorVersion: SqlMajorVersionOf(serverManager, serverId))
            ?? (alwaysOnOff && CollectorHealthClassifier.IsAlwaysOnCollector(collectorName) ? CollectorHealthClassifier.AlwaysOnOffMessage : null);
        return message is null ? null : new { collector = collectorName, status = CollectorRuntimePrecondition.NotCollectedStatusWord, message };
    }

    /// <summary>
    /// #7375: whether this server's newest <c>server_properties</c> row says Always On is off, as Darling's <c>get_collection_health</c>
    /// reads it. No row or a failed read makes no claim (false). A NULL flag reads as off, as both stores map it (#6838).
    /// </summary>
    public static async Task<bool> AlwaysOnOffAsync(LocalDataService dataService, int serverId)
    {
        try
        {
            var properties = await dataService.GetLatestServerPropertiesAsync(serverId);
            return CollectorHealthClassifier.IsAlwaysOnOff(properties is not null, properties?.IsHadrEnabled ?? false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>
    /// #7375: with Always On off, the two Always On collectors log HEALTHY with zero rows. Those rows leave the listed rows and come back
    /// as <c>not_collected</c> with <see cref="CollectorHealthClassifier.AlwaysOnOffMessage"/>, by the rule Darling uses
    /// (<see cref="CollectorHealthClassifier.IsNotCollectedWhenAlwaysOnOff"/>): a FAILING collector keeps its row. Only the listing and
    /// the detail counts change, the sweep arithmetic keeps every row.
    /// </summary>
    internal static (List<CollectorHealthRow> Shown, List<object> NotCollected) SplitCollectionHealthByAlwaysOn(
        bool alwaysOnOff, List<CollectorHealthRow> rows)
    {
        var shown = rows
            .Where(r => !CollectorHealthClassifier.IsNotCollectedWhenAlwaysOnOff(r.CollectorName, r.HealthStatus, alwaysOnOff))
            .ToList();
        var notCollected = rows
            .Where(r => CollectorHealthClassifier.IsNotCollectedWhenAlwaysOnOff(r.CollectorName, r.HealthStatus, alwaysOnOff))
            .Select(r => r.CollectorName)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .Select(n => (object)new { collector = n, status = CollectorRuntimePrecondition.NotCollectedStatusWord, message = CollectorHealthClassifier.AlwaysOnOffMessage })
            .ToList();
        return (shown, notCollected);
    }

    /// <summary>
    /// #6894, #6893: what the connection check found this server to be: an Amazon RDS for SQL Server instance (the <c>rdsadmin</c>
    /// database), and on the Web or Express edition. The facts are in memory on the connection status and a tool holds only the storage
    /// id. <see cref="AwsRdsKind.None"/> for a server not registered, never checked, or whose check failed: no RDS claim.
    /// </summary>
    public static AwsRdsKind AwsRdsKindOf(ServerManager serverManager, int storageServerId)
    {
        foreach (var server in serverManager.GetEnabledServers())
        {
            if (RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server)) == storageServerId)
            {
                var status = serverManager.GetConnectionStatus(server.Id);
                return CollectorEngineCapability.AwsRdsKindOf(status.IsAwsRds, status.IsAwsRdsWebOrExpress);
            }
        }

        return AwsRdsKind.None;
    }

    /// <summary>#13192: whether the connection check found this server to be Google Cloud SQL, found as <see cref="AwsRdsKindOf"/> does.</summary>
    public static bool IsCloudSqlOf(ServerManager serverManager, int storageServerId) =>
        serverManager.GetEnabledServers().Any(server =>
            RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server)) == storageServerId
            && serverManager.GetConnectionStatus(server.Id).IsCloudSql);

    /// <summary>
    /// #9099: the SQL Server major version the connection check read for this server, found as <see cref="AwsRdsKindOf"/> does.
    /// It is not from a stored <c>server_properties</c> row, because that collector is gated off below SQL Server 2016.
    /// 0 (no claim) for a server not registered, never checked, whose check failed, or that is an Azure SQL Database or Managed Instance.
    /// </summary>
    public static int SqlMajorVersionOf(ServerManager serverManager, int storageServerId)
    {
        foreach (var server in serverManager.GetEnabledServers())
        {
            if (RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server)) == storageServerId)
            {
                var status = serverManager.GetConnectionStatus(server.Id);

                /* An Azure SQL Database or Managed Instance reports major 12, which is not a product year there. The stored edition can be
                   missing (nothing collected yet), so the connection check's own edition decides. */
                return status.SqlEngineEdition is CollectorEngineCapability.AzureSqlDatabaseEngineEdition or CollectorEngineCapability.AzureManagedInstanceEngineEdition
                    ? 0
                    : status.SqlMajorVersion;
            }
        }

        return 0;
    }

    /// <summary>The engine edition this server's connection check read, or <see cref="CollectorEngineCapability.UnknownEngineEdition"/>
    /// for a server not registered, never checked, or whose check failed.</summary>
    public static int LiveEngineEditionOf(ServerManager serverManager, int storageServerId)
    {
        foreach (var server in serverManager.GetEnabledServers())
        {
            if (RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server)) == storageServerId)
            {
                return serverManager.GetConnectionStatus(server.Id).SqlEngineEdition;
            }
        }

        return CollectorEngineCapability.UnknownEngineEdition;
    }

    /// <summary>
    /// #13018: whether this server's engine does not run the collector, by the connection check's facts. False for a server not registered,
    /// never checked, or whose check failed.
    /// </summary>
    public static bool IsEngineGated(ServerManager serverManager, int storageServerId, string collectorName)
    {
        foreach (var server in serverManager.GetEnabledServers())
        {
            if (RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server)) == storageServerId)
            {
                return IsEngineGated(
                    serverManager.GetConnectionStatus(server.Id).SqlEngineEdition, AwsRdsKindOf(serverManager, storageServerId),
                    SqlMajorVersionOf(serverManager, storageServerId), collectorName);
            }
        }

        return false;
    }

    /// <summary>#13018: the same answer for a caller that holds the connection check's facts itself.</summary>
    public static bool IsEngineGated(int engineEdition, AwsRdsKind awsRdsKind, int sqlMajorVersion, string collectorName) =>
        CollectorEngineCapability.NotCollectedMessage(
            string.Empty, engineEdition, engineKind: null, collectorName, awsRdsKind, sqlMajorVersion: sqlMajorVersion) is not null;

    /// <summary>
    /// #7699 item 7: the empty sentence of get_pvs_stats, which says whether this server's version has no persistent version store
    /// (SQL Server before 2019) or has not completed a cycle. A server not found or never checked has version 0 and gets the second sentence.
    /// </summary>
    public static CollectorTargetInfo PvsTarget(ServerManager serverManager, int storageServerId)
    {
        var target = new CollectorTargetInfo();
        foreach (var server in serverManager.GetEnabledServers())
        {
            if (RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server)) == storageServerId)
            {
                var status = serverManager.GetConnectionStatus(server.Id);
                target = new CollectorTargetInfo
                {
                    IsAzureSqlDb = status.SqlEngineEdition == 5,
                    IsAzureManagedInstance = status.SqlEngineEdition == 8,
                    SqlMajorVersion = status.SqlMajorVersion,
                };
                break;
            }
        }

        return target;
    }

    /// <summary>The empty sentence of get_pvs_stats for this server: no persistent version store before SQL Server 2019, or no collection cycle yet.</summary>
    public static string PvsNoRowsMessage(ServerManager serverManager, int storageServerId) =>
        PvsStatsCollector.NoRowsMessage(PvsTarget(serverManager, storageServerId));

    /// <summary>#7822: whether this server's SQL Server version has a persistent version store (2019+, or an unknown version, which is assumed newest).</summary>
    public static bool PvsVersionHasStore(ServerManager serverManager, int storageServerId) =>
        PvsStatsCollector.Instance.AppliesTo(PvsTarget(serverManager, storageServerId));

    /// <summary>#7813: the empty sentence of get_plan_corrections for this server: no automatic tuning before SQL Server 2017, or no stored cycle yet. The version comes from the same connection status <see cref="PvsTarget"/> reads.</summary>
    public static string PlanCorrectionNoRowsMessage(ServerManager serverManager, int storageServerId) =>
        PlanCorrectionCollector.NoRowsMessage(PvsTarget(serverManager, storageServerId));

    /// <summary>#13036: whether this server's SQL Server version has automatic tuning (2017+, or an unknown version, which is assumed newest).</summary>
    public static bool VersionHasAutomaticTuning(ServerManager serverManager, int storageServerId) =>
        PlanCorrectionCollector.Instance.AppliesTo(PvsTarget(serverManager, storageServerId));

    /// <summary>
    /// #6178: the <c>not_collected</c> envelope for a read that covers every registered server and found nothing, when
    /// <paramref name="collectorName"/> cannot run on any of them (a fleet of only Azure SQL Databases). Returns the first server's
    /// envelope from <see cref="NotCollectedStatusAsync"/>, or <c>null</c> when one server could have had the data or the fleet is empty.
    /// </summary>
    public static async Task<string?> FleetNotCollectedStatusAsync(
        LocalDataService dataService,
        IReadOnlyList<(int ServerId, string ServerName)> fleet,
        string collectorName)
    {
        string? first = null;
        foreach (var (serverId, serverName) in fleet)
        {
            /* The same answer NotCollectedStatusAsync gives one server; a store read that fails makes no claim. */
            var envelope = Envelope(serverName, await EngineEditionAsync(dataService, serverId), collectorName, awsRdsKind: AwsRdsKind.None);
            if (envelope is null) return null;
            first ??= envelope;
        }

        return first;
    }

    /// <summary>
    /// #6178: whether the newest stored server properties say this database is on Azure SQL Database Hyperscale (the stored edition or an
    /// <c>HS_</c> service objective). A missing row or a failed read is false, so the caller reads Hyperscale from its own rows.
    /// </summary>
    public static async Task<bool> IsHyperscaleAsync(LocalDataService dataService, int serverId)
    {
        try
        {
            var row = await dataService.GetLatestServerPropertiesAsync(serverId);
            return row is not null && HyperscaleLogSize.IsHyperscaleTier(row.Edition, row.ServiceObjective);
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <summary>
    /// This server's probed engine edition, or <see cref="CollectorEngineCapability.UnknownEngineEdition"/> when the store has none or the
    /// read fails, which makes no claim. A read that has data asks this when a field has no source on some engine
    /// (<c>get_memory_stats</c>' memory state on an Azure SQL Database).
    /// </summary>
    public static async Task<int> EngineEditionAsync(LocalDataService dataService, int serverId)
    {
        try
        {
            return await dataService.GetSqlEngineEditionAsync(serverId);
        }
        catch (Exception)
        {
            return CollectorEngineCapability.UnknownEngineEdition;
        }
    }
}
