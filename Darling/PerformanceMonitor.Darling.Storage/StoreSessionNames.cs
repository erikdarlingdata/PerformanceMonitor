/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The application name each background pass and collector puts on its store connection (#9416), so <c>pg_stat_activity</c>,
/// lock waits and <c>%a</c> log lines say which step is running. Every name starts with <see cref="ServicePrefix"/>, which keeps the
/// <c>PerformanceMonitorDarling</c> prefix the remediation guards match.
///
/// <para>The name is set per lease, not per pool: Npgsql keys a pool by connection string, so a pool per name would
/// multiply connections against the store's <c>max_connections</c>. A pooled connection reset (<c>DISCARD ALL</c>) restores
/// the starting <c>application_name</c>, so no later user inherits a step's name. An idle pooled connection can show its last
/// step's name until it is leased again.</para>
/// </summary>
public static class StoreSessionNames
{
    /// <summary>The service's store connection name, which the pooled connections start with. Every step name begins with it.</summary>
    public const string ServicePrefix = "PerformanceMonitorDarling-Service";

    /// <summary>PostgreSQL cuts <c>application_name</c> to this many bytes (NAMEDATALEN - 1). Names are ASCII, so bytes are characters.</summary>
    public const int MaxLength = 63;

    private const string Slash = ServicePrefix + "/";

    /// <summary>Deadline for the <c>set_config</c> that names a leased connection, so a slow store fails the open and not Npgsql's 30 second default.</summary>
    public const int SetNameTimeoutSeconds = 5;

    // Hourly store-maintenance tick steps (DarlingWorker.Passes.cs and DarlingWorker.Housekeeping.cs).
    public const string TimescaleReprobe = Slash + "timescale-reprobe";
    public const string CompressionHealth = Slash + "compression-health";
    public const string RetentionReevaluate = Slash + "retention-reevaluate";

    // #10580: the Query Store corrected daily copy's long-batch step, a task of its own outside the hourly tick.
    public const string QueryStoreLongBatch = Slash + "qs-copy-long-batch";

    public const string StoreConverge = Slash + "store-converge";
    public const string RoleProvisioning = Slash + "role-provisioning";
    public const string PgIoHourly = Slash + "pg-io-hourly";
    public const string PgFingerprintHourly = Slash + "pg-fingerprint-hourly";
    public const string PgTextStamp = Slash + "pg-text-stamp";
    public const string OverviewBaselines = Slash + "overview-baselines";
    public const string ModuleMap = Slash + "module-map";
    public const string PlanRegression = Slash + "plan-regression";
    public const string QueryStoreTopDaily = Slash + "qs-top-daily";
    public const string ObjectExecutionsDaily = Slash + "object-exec-daily";
    public const string ObjectReferencesDaily = Slash + "object-refs-daily";
    public const string JobOutcomeDaily = Slash + "job-outcome-daily";
    public const string ObjectUsageChain = Slash + "object-usage-chain";
    public const string HoleRepair = Slash + "hole-repair";
    public const string BaselineBackfill = Slash + "baseline-backfill";
    public const string RollupWarm = Slash + "rollup-warm";
    public const string AnalysisInput = Slash + "analysis-input";

    // Startup, before the collection loop runs.
    public const string Startup = Slash + "startup";

    // Timers of their own.
    public const string ComposeRollup = Slash + "compose-rollup";
    public const string ComposeStuckCheck = Slash + "compose-stuck-check";
    public const string QueryStoreClosedDay = Slash + "qs-closed-day";
    public const string QueryStatsHostHourly = Slash + "qstats-host-hourly";
    public const string QueryHeatmapHourly = Slash + "qheatmap-hourly";
    public const string StoreMetrics = Slash + "store-metrics";
    public const string StoreSettings = Slash + "store-settings";
    public const string StoreSize = Slash + "store-size";
    public const string CheckpointSample = Slash + "checkpoint-sample";
    public const string SampleFlush = Slash + "sample-flush";
    public const string SelfAlert = Slash + "self-alert";
    public const string Investigation = Slash + "investigation";
    public const string AlertEngine = Slash + "alert-engine";
    public const string PerfmonRegroup = Slash + "perfmon-regroup";

    // Once per start, after the collectors start.
    public const string ProcedurePlanLocator = Slash + "procplan-locator";

    // Analysis passes: the fact and drill-down collectors, the anomaly detectors and the findings store (#9416).
    public const string AnalysisFacts = Slash + "analysis-facts";
    public const string AnalysisDrillDown = Slash + "analysis-drilldown";
    public const string AnalysisAnomaly = Slash + "analysis-anomaly";
    public const string AnalysisFindings = Slash + "analysis-findings";

    // Alerting.
    public const string AlertDelivery = Slash + "alert-delivery";
    public const string MuteRules = Slash + "mute-rules";
    public const string CustomAlertRules = Slash + "custom-alert-rules";
    public const string ChangeWatch = Slash + "change-watch";
    public const string ExternalAlerts = Slash + "external-alerts";
    public const string CollectionCaveats = Slash + "collection-caveats";

    // Command plane and on-demand work.
    public const string CommandPlane = Slash + "command-plane";
    public const string ActualPlanLookup = Slash + "actual-plan";
    public const string PlanForceAction = Slash + "plan-force-action";

    // Intake that receives the data source directly.
    public const string RdsIntake = Slash + "rds-intake";
    public const string OversizedPlanIntake = Slash + "oversized-plan-intake";

    // Other background passes and store helpers.
    public const string Observability = Slash + "observability";
    public const string StoreConfig = Slash + "store-config";
    public const string QueryStoreBackfill = Slash + "qs-backfill";
    public const string QueryStoreIntervalWarmUp = Slash + "qs-interval-warmup";
    public const string QueryStorePartitions = Slash + "qs-partitions";
    public const string QueryStoreBackgroundIndexes = Slash + "qs-background-indexes";
    public const string QueryStoreSelfKeys = Slash + "qs-self-keys";
    public const string TrigramIndex = Slash + "trigram-index";
    public const string LegacyLongQuery = Slash + "legacy-long-query";
    public const string PasswordKey = Slash + "password-key";
    public const string SchemaCapture = Slash + "schema-capture";
    public const string StallProbe = Slash + "stall-probe";
    public const string MetricsRefresh = Slash + "metrics-refresh";
    public const string RetentionWalPacer = Slash + "retention-wal-pacer";
    public const string DeadlockDedupe = Slash + "deadlock-dedupe";
    public const string DeadlockSignatures = Slash + "deadlock-signatures";
    public const string CollectionAudit = Slash + "collection-audit";
    public const string RemovedServer = Slash + "removed-server";
    public const string DeltaCalculator = Slash + "delta-calculator";
    public const string RelationSizes = Slash + "relation-sizes";
    public const string QueryTags = Slash + "query-tags";
    public const string InstallId = Slash + "install-id";

    // Retention.
    public const string RetentionPurge = Slash + "retention-purge";
    public const string PurgeNow = Slash + "purge-now";
    public const string FindingCleanup = Slash + "finding-cleanup";

    // Collector side work that has no collector of its own.
    public const string CollectorState = Slash + "collector-state";

    private const string CollectPrefix = Slash + "collect-";

    /// <summary>
    /// The name for a collector's store writes: <c>PerformanceMonitorDarling-Service/collect-&lt;collector&gt;</c>, cut to
    /// <see cref="MaxLength"/> so the name the store holds is the name written here and not a silent cut.
    /// </summary>
    public static string ForCollector(string collectorName)
    {
        if (string.IsNullOrWhiteSpace(collectorName))
        {
            return CollectorState;
        }

        var name = CollectPrefix + collectorName;
        return name.Length <= MaxLength ? name : name[..MaxLength];
    }

    /// <summary>
    /// Leases a connection from <paramref name="source"/> and names it <paramref name="applicationName"/>. A source with its own
    /// application name (<see cref="DarlingStoreConnection.WithApplicationName"/> keeps it) or a server that does not report
    /// <c>application_name</c> is left as it is.
    /// </summary>
    public static async ValueTask<NpgsqlConnection> OpenConnectionAsync(
        this NpgsqlDataSource source, string applicationName, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrEmpty(applicationName);

        var connection = await source.OpenConnectionAsync(cancellationToken);
        try
        {
            await NameAsync(connection, applicationName, cancellationToken);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>The name each connection was last given through <see cref="NameAsync"/> (and so through
    /// <see cref="OpenConnectionAsync"/>), held weakly so a disposed connection takes its entry with it.</summary>
    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<NpgsqlConnection, string> s_named = new();

    /// <summary>
    /// The name <paramref name="connection"/> was last given through <see cref="NameAsync"/>, or null. The shared reopen
    /// (<c>TimescaleSupport.ReopenBrokenConnectionAsync</c>) uses it to name the connection again (#11529).
    /// </summary>
    public static string? NameOf(NpgsqlConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return s_named.TryGetValue(connection, out var name) ? name : null;
    }

    /// <summary>
    /// Names an open connection <paramref name="applicationName"/>, under the rules of <see cref="OpenConnectionAsync"/>. A caller that
    /// reopens a connection it leased through that method names it again here, because the reopen starts from the pool's name (#11529).
    /// </summary>
    public static async Task NameAsync(NpgsqlConnection connection, string applicationName, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentException.ThrowIfNullOrEmpty(applicationName);

        s_named.AddOrUpdate(connection, applicationName);
        if (connection.PostgresParameters.TryGetValue("application_name", out var current)
            && current.StartsWith(ServicePrefix, StringComparison.Ordinal))
        {
            await using var command = new NpgsqlCommand("SELECT pg_catalog.set_config('application_name', $1, false)", connection) { CommandTimeout = SetNameTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = applicationName });
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
    }
}
