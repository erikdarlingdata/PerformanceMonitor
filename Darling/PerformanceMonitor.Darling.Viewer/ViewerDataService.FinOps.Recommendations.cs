/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Viewer;

/*
 * FinOps Recommendations sub-tab reads (the last deferred FinOps sub-tab from the #1372 port). Lite's
 * GetRecommendationsAsync (LocalDataService.FinOps.Recommendations.cs) runs ~11 checks, MIXING collected DuckDB
 * reads with LIVE queries against the target. The headless viewer can't reach targets, so every check here runs
 * MONITOR-SIDE over already-collected Postgres data — NO live SQL:
 *   - The time-series checks (CPU/memory right-sizing, dormant DBs, maintenance window, VM right-sizing, storage
 *     tier, reserved capacity) reuse the Utilization/Storage FinOps helpers the port already created, or read the
 *     same v_* views Lite's DuckDB versions did.
 *   - The three checks Lite ran "live" are reproduced from collected data: the Edition/license audit reads the
 *     collected server_properties + database_config.is_encrypted (instead of a live dm_db_persisted_sku_features
 *     probe); Compression candidates come from the collected index_object_stats snapshot (data_compression_desc);
 *     Dev/test detection matches the collected database name list.
 *   - Lite's sp_IndexCleanup-existence check (check 4) is DROPPED — Darling has native monitor-side Index Analysis
 *     (the FinOps Index Analysis sub-tab, #1387), so the "install sp_IndexCleanup" recommendation is obsolete.
 *   - AG-topology nuance (secondary-replica branch, advanced-AG downgrade caveat, AG-driven confidence downgrades)
 *     IS reproduced from the collected server_properties.ag_replica_role + is_hadr_enabled (ServerPropertiesCollector
 *     resolves the role live from sys.dm_hadr_availability_replica_states; is_hadr_enabled is SERVERPROPERTY). The one
 *     Lite input Darling does not collect is the non-basic AG COUNT (sys.availability_groups.basic_features); on an
 *     Enterprise instance a hosted AG (role = Primary) is effectively always advanced — Basic AGs are Standard-only —
 *     so the collected primary role stands in for Lite's advanced-AG count. No AG data is invented.
 * The per-check threshold/severity/confidence logic and wording are ported VERBATIM from Lite (not re-tuned). Each
 * check is independently try/caught (Lite's structure) so one failing read never suppresses the others. SQL kept
 * in public const so tests pin it.
 */

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The server's latest collected edition / product version / logical CPU count for the license audit, plus the
    /// collected AG replica role + Always On master switch that drive the AG-aware branches. $1 server_id.
    /// </summary>
    public const string RecommendationsEditionFactsSql = DarlingFinOpsRecommendationsReader.EditionFactsSql;

    /// <summary>7-day P95 of Total Server Memory (MB) + sample count, for the memory right-sizing checks. $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string RecommendationsMemoryP95Sql = DarlingFinOpsRecommendationsReader.MemoryP95Sql;

    /// <summary>SQL Agent jobs that ran long at least 3 times in the window (maintenance-window efficiency). $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string RecommendationsMaintenanceWindowSql = DarlingFinOpsRecommendationsReader.MaintenanceWindowSql;

    /// <summary>Per-database aggregate read/write I/O + stall over the window (storage-tier optimization). $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string RecommendationsStorageTierSql = DarlingFinOpsRecommendationsReader.StorageTierSql;

    /// <summary>The oldest query-stats sample, and how many complete UTC days in [$2, $3) hold one (idle-database advice needs each of the last 7). $1 server_id, $2 the coverage start (D-7 00:00), $3 the coverage end (today 00:00, exclusive).</summary>
    public const string RecommendationsIdleCoverageSql = DarlingFinOpsOptimizationReader.IdleCoverageSql;

    /// <summary>CPU utilization mean + standard deviation + sample count (reserved-capacity stability). $1 server_id, $2 cutoff (naive UTC).</summary>
    public const string RecommendationsReservedCapacitySql = DarlingFinOpsRecommendationsReader.ReservedCapacitySql;

    /// <summary>
    /// The server's latest collected edition facts for the license audit (null when nothing is collected yet), including the
    /// Availability Group replica role and <c>is_hadr_enabled</c>, which drive the AG-aware branches.
    /// </summary>
    public readonly record struct EditionFacts(
        string Edition, int MajorVersion, int CpuCount, string AgReplicaRole, bool IsHadrEnabled);

    /// <summary>Reads the server's latest collected edition / product-version-major / CPU count + AG role / HADR flag, or null when no server_properties row exists yet.</summary>
    public async Task<EditionFacts?> GetEditionFactsAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var facts = await DarlingFinOpsRecommendationsReader.GetEditionFactsAsync(_dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return facts is { } f ? new EditionFacts(f.Edition, f.MajorVersion, f.CpuCount, f.AgReplicaRole, f.IsHadrEnabled) : null;
    }

    /// <summary>
    /// The server's latest collected <c>SERVERPROPERTY('EngineEdition')</c>, for right-sizing rules that do not apply to Azure SQL Database.
    /// Same row Lite reads (<c>GetSqlEngineEditionAsync</c>). $1 server_id.
    /// </summary>
    public const string RecommendationsEngineEditionSql = DarlingFinOpsRecommendationsReader.EngineEditionSql;

    /// <summary>
    /// The server's latest collected engine edition, or <see cref="CollectorEngineCapability.UnknownEngineEdition"/>
    /// when nothing is collected yet (or the row carries no edition).
    /// </summary>
    public Task<int> GetRecommendationEngineEditionAsync(int serverId, CancellationToken cancellationToken = default) =>
        DarlingFinOpsRecommendationsReader.GetEngineEditionAsync(_dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// Selects the databases running Transparent Data Encryption from a collected database-config snapshot, standing in for Lite's
    /// <c>dm_db_persisted_sku_features</c> probe. System databases (<c>database_id &gt; 4</c>) and non-ONLINE databases are excluded.
    /// </summary>
    public static List<string> SelectTdeDatabaseNames(IEnumerable<DatabaseConfigRow> configRows) =>
        FinOpsRecommendationFigures.SelectTdeDatabaseNames(
            configRows.Select(r => new DatabaseEncryptionFact(r.DatabaseName, r.StateDesc, r.IsEncrypted)));

    /// <summary>
    /// Matches database names against Lite's dev/test patterns (<c>%dev% / %test% / %staging% / %qa%</c>, case-insensitive),
    /// excluding system databases (<c>database_id &gt; 4</c>).
    /// </summary>
    public static List<string> MatchDevTestDatabases(IEnumerable<string> databaseNames) =>
        FinOpsRecommendationFigures.MatchDevTestDatabases(databaseNames);

    /// <summary>
    /// Builds the Edition / license audit recommendations (check 1 and Lite's check 10 license-cost math), ported from Lite.
    /// Empty for non-Enterprise editions. The AG branches follow the collected <paramref name="agReplicaRole"/> and <paramref name="isHadrEnabled"/>.
    /// Lite gates the Basic-AG caveat on <c>GetAdvancedAgCountAsync() &gt; 0</c>, which Darling does not collect. On Enterprise a hosted AG
    /// (role = <c>Primary</c>) is effectively always advanced because Basic AGs are Standard-only, so the primary role stands in.
    /// </summary>
    public static List<RecommendationRow> BuildEditionAuditRecommendations(
        string edition,
        int majorVersion,
        int cpuCount,
        IReadOnlyList<string>? tdeDbNames,
        decimal monthlyCost,
        string agReplicaRole,
        bool isHadrEnabled,
        LicensedCores? licensedCores = null)
    {
        return FinOpsRecommendationFigures.EditionAudit(
            edition, majorVersion, cpuCount, tdeDbNames, monthlyCost, agReplicaRole, isHadrEnabled, licensedCores)
            .Select(RecommendationRow.From).ToList();
    }

    /// <summary>
    /// Builds the Compression-candidate recommendation (check 5) from the collected per-index snapshot, standing in for Lite's live
    /// <c>sys.partitions</c> scan: uncompressed (<c>data_compression_desc = 'NONE'</c>) rowstore indexes and heaps of at least 1 GB reserved.
    /// Returns null when none qualify.
    /// </summary>
    public static RecommendationRow? BuildCompressionRecommendation(IEnumerable<IndexCleanupIndexInput> indexes)
    {
        var recommendation = FinOpsRecommendationFigures.Compression(indexes);
        return recommendation == null ? null : RecommendationRow.From(recommendation);
    }

    /// <summary>
    /// The CPU right-sizing recommendation for one utilization row, or <c>null</c> when it has nothing to say. A window with no CPU
    /// sample (<c>HasCpuSample</c> false) reads a P95 of 0 but is not idle, so it gets no advice. The count is "vCores" for an
    /// Azure SQL Database and "cores" elsewhere. Lite reads the same rule.
    /// </summary>
    internal static RecommendationRow? BuildCpuRightSizingRecommendation(UtilizationEfficiencyRow? util, decimal monthlyCost)
    {
        var recommendation = FinOpsRecommendationFigures.CpuRightSizing(util?.ToDto(), monthlyCost);
        return recommendation == null ? null : RecommendationRow.From(recommendation);
    }

    /// <summary>
    /// Runs every FinOps recommendation check over the collected store, sorted by severity. Each check has its own try/catch so one
    /// failing read drops only that check. <paramref name="monthlyCost"/> is the per-server budget (0 emits findings with no savings estimate).
    /// </summary>
    public async Task<List<RecommendationRow>> GetRecommendationsAsync(int serverId, decimal monthlyCost, CancellationToken cancellationToken = default) =>
        (await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(_dataSource, serverId, monthlyCost, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken: cancellationToken)).Select(RecommendationRow.From).ToList();

    /// <summary>The same checks with the databases in <paramref name="secondaryDatabases"/> (a secondary copy on this node) left to the primary's findings (#5558).</summary>
    public async Task<List<RecommendationRow>> GetRecommendationsAsync(int serverId, decimal monthlyCost, IReadOnlyCollection<string>? secondaryDatabases, CancellationToken cancellationToken = default) =>
        (await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(_dataSource, serverId, monthlyCost, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, secondaryDatabases: secondaryDatabases, cancellationToken: cancellationToken)).Select(RecommendationRow.From).ToList();

    /// <summary>
    /// The recommendations with databases this node holds only as an AG secondary copy left to the primary's findings (#5558), plus the
    /// tab's note and the checks that failed. It throws when every check failed (#13501). The set comes from stored AG snapshots and fails open: stale or missing data, a standalone server and Azure SQL Database skip nothing.
    /// </summary>
    public async Task<(List<RecommendationRow> Rows, string? SkippedNote, FinOpsCheckFailures Failures)> GetRecommendationsWithNoteAsync(
        int serverId, decimal monthlyCost, CancellationToken cancellationToken = default)
    {
        var secondary = await PgSecondaryReplicaScope.ReadAsync(_dataSource, serverId, DateTime.UtcNow, withForwarders: true, logger: null, cancellationToken);
        var failures = new FinOpsCheckFailures();
        var rows = await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(_dataSource, serverId, monthlyCost,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, failures.Add, secondary, cancellationToken: cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        failures.ThrowIfAllFailed(DarlingFinOpsRecommendationsReader.CheckLabels, rows.Count);
        return (rows.Select(RecommendationRow.From).ToList(), AgReplicaScope.SkippedNote(secondary), failures);
    }

    /// <summary>
    /// What the Recommendations sub-tab shows for one server. A PostgreSQL target gets the AWS cost checks when it is on Aurora or
    /// RDS (#12842), with the web page's words, and the not-collected line otherwise.
    /// </summary>
    public async Task<RecommendationsView> GetRecommendationsViewAsync(DarlingServer server, CancellationToken cancellationToken = default)
    {
        if (!server.IsPostgres)
        {
            var (sqlRows, note, failures) = await GetRecommendationsWithNoteAsync(server.ServerId, server.MonthlyCostUsd, cancellationToken);
            var checksFailed = failures.Names.Count > 0;
            return new(sqlRows, failures.NoteWith(note), checksFailed ? null : "No recommendations, or not enough data yet.", ChecksFailed: checksFailed);
        }

        var aws = await DarlingPgAwsCostReader.ReadIfAwsAsync(_dataSource, server.ServerId, server.DisplayName, server.EngineKind,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
        if (aws is not var (answer, _))
        {
            return new([], null, FinOpsServerChoice.PostgresNotCollected, NotCollected: true);
        }

        var rows = answer.Recommendations.Select(RecommendationRow.From).ToList();
        var lines = PgAwsCostFigures.ScreenLines(answer.Checks);
        return new(rows, lines.Count > 0 ? string.Join("\n", lines) : null,
            answer.Checks.All(c => c.Status == PgAwsCostFigures.Ok) ? PgAwsCostFigures.NoFindingsText : null,
            PgAwsCostFigures.NoEstimateText);
    }
}

/// <summary>The Recommendations sub-tab's content. A null <c>EmptyText</c> shows nothing under an empty grid: the note says why.</summary>
public sealed record RecommendationsView(List<RecommendationRow> Rows, string? Note, string? EmptyText,
    string NoEstimateText = RecommendationsView.NoCostEstimateText, bool NotCollected = false, bool ChecksFailed = false)
{
    public const string NoCostEstimateText = "No estimate: set this server's Monthly Cost ($) to see savings.";
}

/// <summary>
/// One FinOps recommendation row, a flat projection mirroring Lite's <c>RecommendationRow</c>, with a formatted savings string
/// and the severity sort key the grid orders by. Copied, not promoted, so Lite stays untouched.
/// </summary>
public sealed class RecommendationRow
{
    public string Category { get; set; } = "";
    public string Severity { get; set; } = "";
    public string Confidence { get; set; } = "";
    public string Finding { get; set; } = "";
    public string Detail { get; set; } = "";
    public decimal? EstMonthlySavings { get; set; }

    /// <summary>The savings as text ("$1,500"), or empty with no estimate. The grid binds the number itself (a dash with a tooltip when empty); this is the plain text form.</summary>
    public string EstMonthlySavingsDisplay => EstMonthlySavings.HasValue ? $"${EstMonthlySavings.Value:N0}" : "";
    public int SeveritySort => FinOpsRecommendationFigures.SeveritySort(Severity);

    /// <summary>The viewer row for a Storage recommendation.</summary>
    public static RecommendationRow From(FinOpsRecommendation r) => new()
    {
        Category = r.Category,
        Severity = r.Severity,
        Confidence = r.Confidence,
        Finding = r.Finding,
        Detail = r.Detail,
        EstMonthlySavings = r.EstMonthlySavings
    };
}
