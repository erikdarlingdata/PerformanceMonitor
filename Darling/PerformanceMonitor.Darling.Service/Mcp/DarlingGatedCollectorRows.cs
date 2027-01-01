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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #5249: the collectors this PostgreSQL server's engine kind can never run, as extra rows for <c>get_collection_health</c>.
/// The dispatch gate never sends them, so they write no <c>collection_log</c> row to read health from.
/// Appended to the response only, with <c>collector</c>, <c>status</c> and <c>message</c> keys, and never counted. SQL Server gets none.
/// </summary>
internal static class DarlingGatedCollectorRows
{
    /// <summary>The status word on a gated row: the same word the <c>not_collected</c> envelope uses.</summary>
    internal const string NotCollectedStatus = CollectorRuntimePrecondition.NotCollectedStatusWord;


    /// <summary>The sentence on a not-applicable Always On row.</summary>
    internal const string AlwaysOnOffMessage = CollectorHealthClassifier.AlwaysOnOffMessage;

    /// <summary>The two Always On collectors, named once in the shared classifier (#6828) so the count surfaces and this list cannot disagree.</summary>
    internal static bool IsAlwaysOnCollector(string collectorName) =>
        CollectorHealthClassifier.IsAlwaysOnCollector(collectorName);

    /// <summary>
    /// True for a logged row that a server without Always On shows as "not applicable": an Always On collector whose band is
    /// HEALTHY. A FAILING one keeps its logged row and Last Error.
    /// </summary>
    internal static bool IsNotApplicableWhenAlwaysOnOff(CollectorHealth row) =>
        CollectorHealthClassifier.IsNotCollectedWhenAlwaysOnOff(row.CollectorName, row.HealthStatus, alwaysOnOff: true);

    /// <summary>
    /// The logged rows a server without Always On still lists: everything except the HEALTHY Always On collectors
    /// (<see cref="IsNotApplicableWhenAlwaysOnOff"/>), which <see cref="AlwaysOnOffRows"/> replaces.
    /// </summary>
    internal static List<CollectorHealth> RowsShownWhenAlwaysOnOff(IEnumerable<CollectorHealth> loggedRows) =>
        loggedRows.Where(r => !IsNotApplicableWhenAlwaysOnOff(r)).ToList();

    /// <summary>
    /// True when the server's latest <c>server_properties</c> snapshot says Always On (HADR) is off. No snapshot, or a
    /// failed read, is false: with no evidence the log-driven rows stand as they are.
    /// </summary>
    internal static async Task<bool> AlwaysOnOffAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            var properties = await DarlingDataReader.GetLatestServerPropertiesAsync(postgres, serverId, cancellationToken);
            return CollectorHealthClassifier.IsAlwaysOnOff(properties is not null, properties?.IsHadrEnabled ?? false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>
    /// #6912: one server's engine facts and the collectors they gate off. A gated collector reads <c>not_collected</c> whatever it
    /// logged earlier (an Amazon RDS Web or Express <c>attention</c> run, after #6893) and stays out of the sweep arithmetic and counts.
    /// </summary>
    internal sealed record EngineGate(
        string ServerName, int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind, IReadOnlySet<string> Names,
        IReadOnlyCollection<string>? ExtensionsNotOffered = null, int SqlMajorVersion = 0, int PostgresMajorVersion = 0, bool? PostgresIsInRecovery = null,
        CollectorAddresses? Addresses = null)
    {
        /// <summary>True when <paramref name="collectorName"/> does not run on this server: its engine shuts it out, or it has no address (#12875).</summary>
        internal bool IsGated(string collectorName) => Names.Contains(collectorName);

        /// <summary>The logged rows that still count: everything this server runs.</summary>
        internal List<CollectorHealth> RowsThatRun(IEnumerable<CollectorHealth> loggedRows) =>
            loggedRows.Where(r => !IsGated(r.CollectorName)).ToList();

        /// <summary>One <c>not_collected</c> row per gated collector that <paramref name="loggedRows"/> lists, with the engine's sentence or the missing address's.</summary>
        internal IReadOnlyList<object> NotCollectedRows(IEnumerable<CollectorHealth> loggedRows) =>
            loggedRows
                .Select(r => r.CollectorName)
                .Where(IsGated)
                .Distinct(StringComparer.Ordinal)
                .OrderBy(n => n, StringComparer.Ordinal)
                .Select(n => (object)new
                {
                    collector = n,
                    status = NotCollectedStatus,
                    message = GooglePostgresCloudGap.Message(ServerName, EngineKind, n)
                        ?? CollectorEngineCapability.NotCollectedMessage(ServerName, EngineEdition, EngineKind, n, AwsRdsKind, ExtensionsNotOffered, SqlMajorVersion, PostgresMajorVersion, PostgresIsInRecovery)
                        ?? CollectorAddresses.MissingMessage(ServerName, EngineKind, n, Addresses),
                })
                .ToList();
    }

    /// <summary>
    /// The server's <see cref="EngineGate"/>, or null when it gates nothing or the registry read fails (the log-driven rows then stand,
    /// as they do for <see cref="AppendAsync"/>).
    /// </summary>
    internal static async Task<EngineGate?> ReadEngineGateAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        try
        {
            /* #12027: the stored PostgreSQL major and role ride the same read, so a read replica's writer-only collectors are gated here as in the fleet form. */
            var (edition, kind, rds, major, postgresMajor, inRecovery, addresses) = await DarlingEngineCapability.ReadServerEngineGateFactsAsync(postgres, serverId, cancellationToken);
            /* #8913: an Aurora server that does not offer an optional extension gates the collector that reads it. */
            var notOffered = MonitoredEngineKind.IsAurora(kind)
                ? (await ExtensionsNotOffered.ReadAsync(postgres, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken)).GetValueOrDefault(serverId)
                : null;
            var names = FleetEngineGatedCollectors.For(edition, kind, rds, notOffered, major, postgresMajor, inRecovery, addresses);
            return names.Count == 0 ? null : new EngineGate(serverName, edition, kind, rds, names, notOffered, major, postgresMajor, inRecovery, addresses);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// One <c>not_collected</c> row per HEALTHY Always On collector that <paramref name="loggedRows"/> lists, in collector-name order,
    /// with the same three keys as the engine-gated rows.
    /// </summary>
    internal static IReadOnlyList<object> AlwaysOnOffRows(IEnumerable<CollectorHealth> loggedRows) =>
        loggedRows
            .Where(IsNotApplicableWhenAlwaysOnOff)
            .Select(r => r.CollectorName)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .Select(n => (object)new { collector = n, status = NotCollectedStatus, message = AlwaysOnOffMessage })
            .ToList();

    /// <summary>
    /// #8361: the collector the scheduler does not run on a server whose every Query Store database is a readable secondary. Its
    /// statement skips such a database, so on that server it has nothing to read; the scheduler serves its slot without a run.
    /// </summary>
    internal static string QueryStoreSecondaryCollector => QueryStoreHintsCollector.Instance.Name;

    /// <summary>
    /// A logged row of that collector the readable-secondary sentence explains instead: HEALTHY while its last run is recent, or
    /// STOPPED once the gate has held it off past the failing cutoff. Failing, denied or stale rows keep their own.
    /// </summary>
    internal static bool IsNotApplicableWhenQueryStoreSecondary(CollectorHealth row) =>
        string.Equals(row.CollectorName, QueryStoreSecondaryCollector, StringComparison.Ordinal)
        && row.HealthStatus is CollectorHealthClassifier.Healthy or CollectorHealthClassifier.Stopped;

    internal static List<CollectorHealth> RowsShownWhenQueryStoreSecondary(IEnumerable<CollectorHealth> loggedRows) =>
        loggedRows.Where(r => !IsNotApplicableWhenQueryStoreSecondary(r)).ToList();

    /// <summary>
    /// The one <c>not_collected</c> row for <see cref="QueryStoreSecondaryCollector"/> when <paramref name="loggedRows"/> holds a row
    /// the sentence explains, with the same three keys as the engine-gated rows; none otherwise.
    /// </summary>
    internal static IReadOnlyList<object> QueryStoreSecondaryRows(IEnumerable<CollectorHealth> loggedRows, string message) =>
        loggedRows.Any(IsNotApplicableWhenQueryStoreSecondary)
            ? new object[] { new { collector = QueryStoreSecondaryCollector, status = NotCollectedStatus, message } }
            : Array.Empty<object>();

    /// <summary>
    /// #8361, #8402: the readable-secondary sentence under the scheduler gate's judgment
    /// (<see cref="DarlingQueryStoreReadableSecondary.Message"/>), or null when the last known role is not one or the store cannot say.
    /// With <c>query_store_health</c> disabled the capture is frozen, so a <c>query_store_hints</c> run that captured no database
    /// keeps it counting (#8541) and otherwise only a PRIMARY or SECONDARY role overrules it.
    /// </summary>
    internal static async Task<string?> QueryStoreSecondaryMessageAsync(NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        try
        {
            var overrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, serverId, cancellationToken);
            var healthCaptureRefreshes = StoreConfigProvider.ResolveSchedule(QueryStoreHealthCollector.Instance.Name, serverId, overrides).Enabled;
            return await DarlingQueryStoreReadableSecondary.MessageAsync(
                postgres, serverId, serverName, healthCaptureRefreshes, McpCommandDeadlines.ReadSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// #8541: whether a collector's effective schedule runs it on this server, and its interval in minutes.
    /// Enabled at the shipped interval when the store cannot say.
    /// </summary>
    internal static async Task<(bool Enabled, int IntervalMinutes)> CollectorScheduleAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken)
    {
        var shippedMinutes = CollectorScheduleDefaults.All[collectorName].FrequencyMinutes;
        try
        {
            var overrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, serverId, cancellationToken);
            return (
                StoreConfigProvider.ResolveSchedule(collectorName, serverId, overrides).Enabled,
                DarlingCollectorCadence.Minutes(collectorName, serverId, overrides, shippedMinutes));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (true, shippedMinutes);
        }
    }

    /// <summary>
    /// #8361: the same judgment for a fleet in a fixed number of commands whatever its size (every schedule row once, then the set-based
    /// read of the readable-secondary facts), because the fleet form of <c>get_collection_health</c> answers outside admission.
    /// Empty when the store cannot answer or there is no server.
    /// </summary>
    internal static async Task<IReadOnlyDictionary<int, string>> QueryStoreSecondaryFleetMessagesAsync(
        NpgsqlDataSource postgres, IReadOnlyList<CollectorFleetLiveness.ServerFacts> servers, CancellationToken cancellationToken)
    {
        if (servers.Count == 0)
        {
            return new Dictionary<int, string>();
        }

        try
        {
            var overrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, serverId: null, cancellationToken);
            var asked = servers
                .Select(s => new DarlingQueryStoreReadableSecondary.FleetServer(
                    s.ServerId,
                    s.DisplayName ?? s.ServerName,
                    StoreConfigProvider.ResolveSchedule(QueryStoreHealthCollector.Instance.Name, s.ServerId, overrides).Enabled))
                .ToList();
            return await DarlingQueryStoreReadableSecondary.MessagesAsync(postgres, asked, McpCommandDeadlines.ReadSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new Dictionary<int, string>();
        }
    }

    /// <summary>
    /// The rows for <paramref name="serverName"/>, or none when the server is not PostgreSQL, the engine read fails, or nothing is gated.
    /// A failed registry read answers no rows: the log-driven rows this is appended to are already a good answer.
    /// </summary>
    internal static async Task<IReadOnlyList<object>> AppendAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        IEnumerable<CollectorHealth> loggedRows,
        CancellationToken cancellationToken) =>
        await ReadMessagesAsync(postgres, serverId, serverName, cancellationToken) is var (engineKind, messageFor)
            ? Rows(CollectorCatalog.All, engineKind, loggedRows.Select(r => r.CollectorName).ToHashSet(StringComparer.Ordinal), messageFor)
            : Array.Empty<object>();

    /// <summary>#14511: why this server does not collect one collector that has no log row, on any engine, or null when it does or the read fails.</summary>
    internal static async Task<string?> NotCollectedMessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, CancellationToken cancellationToken) =>
        (await ReadMessagesAsync(postgres, serverId, serverName, cancellationToken))?.MessageFor(collectorName);

    /// <summary>#14511: the Always On or readable-secondary sentence for a collector with no log row, or null when neither applies to it.</summary>
    internal static string? KnownReasonWithoutARow(string collectorName, bool alwaysOnOff, string? queryStoreSecondary) =>
        alwaysOnOff && IsAlwaysOnCollector(collectorName) ? AlwaysOnOffMessage
        : string.Equals(collectorName, QueryStoreSecondaryCollector, StringComparison.Ordinal) ? queryStoreSecondary
        : null;

    /// <summary>The server's engine kind and its not-collected sentence per collector with no log row, or null when the registry read fails.</summary>
    private static async Task<(string? EngineKind, Func<string, string?> MessageFor)?> ReadMessagesAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        int engineEdition;
        string? engineKind;
        AwsRdsKind awsRdsKind;
        int sqlMajorVersion;
        int postgresMajorVersion;
        bool? postgresIsInRecovery;
        CollectorAddresses? addresses;
        try
        {
            (engineEdition, engineKind, awsRdsKind, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery, addresses) = await DarlingEngineCapability.ReadServerEngineGateFactsAsync(postgres, serverId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }

        return (
            engineKind,
            /* #12296: a collector that runs only on an Aurora or RDS endpoint is shut out of a self-hosted server, which the kind axis cannot see. Rows lists
               only a collector with no log row, so "ranRecently: false" here is the run record: a server that ran it has a row and is left out. */
            name => GooglePostgresCloudGap.Message(serverName, engineKind, name)
                ?? CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, name, awsRdsKind, sqlMajorVersion: sqlMajorVersion, postgresMajorVersion: postgresMajorVersion, postgresIsInRecovery: postgresIsInRecovery)
                ?? CollectorEngineCapability.RdsEndpointGapMessage(serverName, engineKind, name, ranRecently: false)
                ?? CollectorAddresses.MissingMessage(serverName, engineKind, name, addresses));
    }

    /// <summary>
    /// The pure half: one row per PostgreSQL <paramref name="catalog"/> collector that <paramref name="messageFor"/> says is
    /// not collected and that has no row in <paramref name="logged"/>, ordered by collector name (ordinal).
    /// </summary>
    internal static IReadOnlyList<object> Rows(
        IEnumerable<ICollectorSchemaInfo> catalog,
        string? engineKind,
        ISet<string> logged,
        Func<string, string?> messageFor)
    {
        if (!MonitoredEngineKind.IsPostgres(engineKind))
        {
            return Array.Empty<object>();
        }

        var rows = new List<(string Name, string Message)>();
        foreach (var definition in catalog)
        {
            if (definition.TargetEngine != CollectorTargetEngine.PostgreSql || logged.Contains(definition.Name))
            {
                continue;
            }

            var message = messageFor(definition.Name);
            if (message is not null)
            {
                rows.Add((definition.Name, message));
            }
        }

        rows.Sort((a, b) => string.CompareOrdinal(a.Name, b.Name));
        return rows.Select(r => (object)new { collector = r.Name, status = NotCollectedStatus, message = r.Message }).ToList();
    }
}
