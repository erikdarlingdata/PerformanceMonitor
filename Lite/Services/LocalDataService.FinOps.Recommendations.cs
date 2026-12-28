/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>The logical count and, where the engine has the columns (2016 SP2 on), the topology <see cref="LicensedCores"/> counts from.</summary>
    internal const string LicensedCoresSql = @"
DECLARE
    @sql nvarchar(max) = N'SELECT cpu_count, NULL, NULL, NULL FROM sys.dm_os_sys_info;';

IF EXISTS
(
    SELECT
        1/0
    FROM sys.all_columns AS ac
    WHERE ac.object_id = OBJECT_ID(N'sys.dm_os_sys_info')
    AND   ac.name = N'cores_per_socket'
)
BEGIN
    SET @sql = N'SELECT cpu_count, socket_count, cores_per_socket, virtual_machine_type_desc FROM sys.dm_os_sys_info;';
END;

EXECUTE sys.sp_executesql
    @sql;";

    // ============================================
    // FinOps Recommendations Engine
    // ============================================

    /// <summary>Returns the Availability Group role of the connected instance: "Primary", "Secondary", or "Standalone". "Standalone" also
    /// covers non-AG instances and platforms without the AG state DMVs (e.g. Azure SQL Database), so callers can treat it as "not a secondary".</summary>
    private static async Task<string> GetAgReplicaRoleAsync(SqlConnection connection, Action<string, Exception> onCheckFailed)
    {
        /* The DMV is referenced only inside dynamic SQL guarded by an OBJECT_ID
           check, so the outer batch still compiles on platforms without it. */
        const string sql = @"
DECLARE @role nvarchar(20) = N'Standalone';
IF CONVERT(integer, ISNULL(SERVERPROPERTY('IsHadrEnabled'), 0)) = 1
   AND OBJECT_ID(N'sys.dm_hadr_availability_replica_states') IS NOT NULL
BEGIN
    DECLARE @detected nvarchar(20);
    EXEC sys.sp_executesql N'
        SELECT @r =
            CASE
                WHEN MAX(CASE WHEN ars.role = 1 THEN 1 ELSE 0 END) = 1 THEN N''Primary''
                WHEN MAX(CASE WHEN ars.role = 2 THEN 1 ELSE 0 END) = 1 THEN N''Secondary''
                ELSE N''Standalone''
            END
        FROM sys.dm_hadr_availability_replica_states AS ars
        WHERE ars.is_local = 1;',
        N'@r nvarchar(20) OUTPUT', @r = @detected OUTPUT;
    SET @role = ISNULL(@detected, N'Standalone');
END;
SELECT @role;";
        try
        {
            using var command = new SqlCommand(sql, connection) { CommandTimeout = 30 };
            return await command.ExecuteScalarAsync(ReadScope.Current) as string ?? "Standalone";
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Error("FinOps", $"AG replica role detection failed: {ex.Message}", ex);
            onCheckFailed("Enterprise features", ex);
            return "Standalone";
        }
    }

    /// <summary>Returns the number of Availability Groups hosted on this instance that use advanced features (NOT Basic AGs, which run on
    /// Standard Edition). Returns 0 for non-AG instances or platforms without the AG catalog views.</summary>
    private static async Task<int> GetAdvancedAgCountAsync(SqlConnection connection, Action<string, Exception> onCheckFailed)
    {
        /* sys.availability_groups returns one row per AG the local instance hosts a
           replica for; basic_features = 0 marks an AG that uses advanced
           (Enterprise-only) features rather than a Basic AG. The view is referenced
           only inside sp_executesql, guarded by IsHadrEnabled + OBJECT_ID, so the
           batch stays safe where the view doesn't exist (e.g. Azure SQL Database).
           basic_features ships in every supported version (2016+), so no
           column-existence check is needed. */
        const string sql = @"
DECLARE @count integer = 0;
IF CONVERT(integer, ISNULL(SERVERPROPERTY('IsHadrEnabled'), 0)) = 1
   AND OBJECT_ID(N'sys.availability_groups') IS NOT NULL
BEGIN
    EXEC sys.sp_executesql
        N'SELECT @c = CONVERT(integer, COUNT_BIG(*)) FROM sys.availability_groups WHERE basic_features = 0;',
        N'@c integer OUTPUT', @c = @count OUTPUT;
END;
SELECT @count;";
        try
        {
            using var command = new SqlCommand(sql, connection) { CommandTimeout = 30 };
            var result = await command.ExecuteScalarAsync(ReadScope.Current);
            return result != null && result != DBNull.Value ? Convert.ToInt32(result) : 0;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Error("FinOps", $"Advanced AG detection failed: {ex.Message}", ex);
            onCheckFailed("Enterprise features", ex);
            return 0;
        }
    }

    /// <summary>
    /// True for an edition paid for as Enterprise, the only editions the licensing advice ("Enterprise may not be required", the downgrade
    /// savings) applies to. Developer and Evaluation editions (including "Enterprise Developer Edition") have no license fee to save. Express
    /// needs no clause: no Express edition string contains "Enterprise".
    /// </summary>
    internal static bool EditionNeedsLicensingAdvice(string? edition) =>
        !string.IsNullOrEmpty(edition)
        && edition.Contains("Enterprise", StringComparison.OrdinalIgnoreCase)
        && !edition.Contains("Developer", StringComparison.OrdinalIgnoreCase)
        && !edition.Contains("Evaluation", StringComparison.OrdinalIgnoreCase);

    /// <summary>#13736: the edition advice for a server over a limit of Standard Edition. It is not urgent and names no saving.</summary>
    internal static RecommendationRow OverStandardLimitRecommendation(StandardEditionFit fit, string agDowngradeCaveat) => new()
    {
        Category = "Licensing",
        Severity = "Low",
        Confidence = "High",
        Finding = StandardEditionFit.OverLimitFinding,
        Detail = fit.OverLimitDetail + agDowngradeCaveat
    };

    /// <summary>The live figures the limits of Standard Edition are compared with. A null or 0 was not read.</summary>
    private readonly record struct EditionHardware(
        int CpuCount, int? SocketCount, int? CoresPerSocket, string? VirtualMachineType, double? BufferPoolMb, double? MaxServerMemoryMb);

    /// <summary>The buffer pool size and max server memory in MB, one row. The counter is the one the memory collector stores.</summary>
    internal const string EditionMemorySql = @"
SELECT
    buffer_pool_mb =
    (
        SELECT MAX(CONVERT(float, pc.cntr_value)) / 1024.
        FROM sys.dm_os_performance_counters AS pc
        WHERE pc.counter_name = N'Database Cache Memory (KB)'
    ),
    max_server_memory_mb =
    (
        SELECT CONVERT(float, c.value_in_use)
        FROM sys.configurations AS c
        WHERE c.name = N'max server memory (MB)'
    );";

    /// <summary>The larger of the live buffer pool size and the largest stored one of the last 7 days, because it is small after a restart.</summary>
    internal async Task<double?> LargestBufferPoolMbAsync(int serverId, double? liveMb)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT CAST(MAX(buffer_pool_mb) AS DOUBLE)
FROM v_memory_stats
WHERE server_id = $1
AND   collection_time >= $2";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-7) });
        return await command.ExecuteScalarAsync() is double stored && !(liveMb >= stored) ? stored : liveMb;
    }

    /// <summary>Reads the cores and the memory apart, so a failed read costs only its own figure.</summary>
    private static async Task<EditionHardware> ReadEditionHardwareAsync(SqlConnection connection, Action<string, Exception> onCheckFailed)
    {
        var hardware = default(EditionHardware);
        try
        {
            using var command = new SqlCommand(LicensedCoresSql, connection) { CommandTimeout = 30 };
            using var reader = await command.ExecuteReaderAsync(ReadScope.Current);
            if (await reader.ReadAsync(ReadScope.Current))
            {
                hardware = hardware with
                {
                    CpuCount = Convert.ToInt32(reader.GetValue(0)),
                    SocketCount = reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1)),
                    CoresPerSocket = reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2)),
                    VirtualMachineType = reader.IsDBNull(3) ? null : reader.GetString(3)
                };
            }
        }
        catch (Exception ex)
        {
            onCheckFailed("Enterprise features", ex);
        }

        try
        {
            using var command = new SqlCommand(EditionMemorySql, connection) { CommandTimeout = 30 };
            using var reader = await command.ExecuteReaderAsync(ReadScope.Current);
            if (await reader.ReadAsync(ReadScope.Current))
            {
                hardware = hardware with
                {
                    BufferPoolMb = reader.IsDBNull(0) ? null : reader.GetDouble(0),
                    MaxServerMemoryMb = reader.IsDBNull(1) ? null : reader.GetDouble(1)
                };
            }
        }
        catch (Exception ex)
        {
            onCheckFailed("Enterprise features", ex);
        }

        return hardware;
    }

    /// <summary>#13429: the edition advice before SQL Server 2019 when the TDE read failed. It names no saving, because TDE there needs Enterprise.</summary>
    internal static RecommendationRow TdeNotCheckedRecommendation(string agDowngradeCaveat) => new()
    {
        Category = "Licensing",
        Severity = "Low",
        Confidence = "Low",
        Finding = "Enterprise Edition: TDE use could not be checked",
        Detail = "Whether a database uses Transparent Data Encryption (TDE) could not be checked, because the read failed on this server. The log has the error. " +
                 "On this version TDE needs Enterprise Edition, so check it before considering a downgrade." + agDowngradeCaveat
    };

    /// <summary>The label of every check, as the failure callback names it.</summary>
    internal static readonly IReadOnlyList<string> RecommendationCheckLabels =
    [
        "Enterprise features",
        "CPU right-sizing",
        "Memory right-sizing",
        "Index analysis",
        "Compression",
        "Dormant databases",
        "Dev/test detection",
        "Maintenance window",
        "VM right-sizing",
        "Storage tier",
        "Reserved capacity",
    ];

    /// <summary>
    /// Runs all Phase 1 recommendation checks and returns a consolidated list.
    /// Uses DuckDB for collected data and live SQL queries for server-specific checks.
    /// </summary>
    public async Task<List<RecommendationRow>> GetRecommendationsAsync(int serverId, string connectionString, string utilityConnectionString, decimal monthlyCost) =>
        (await GetRecommendationsWithNoteAsync(serverId, connectionString, utilityConnectionString, monthlyCost)).Rows;

    /// <summary>
    /// The recommendations plus the note for databases the per-database rules skipped (#5558). An AG secondary copy is judged on the
    /// primary, or every node would repeat the same findings. The AG snapshots fail open. The low IO latency rule keeps every
    /// database, since each replica's storage is its own cost.
    /// <para>The Enterprise edition note keys on <c>GetAgReplicaRoleAsync</c>, because edition is one decision for the whole group. Its
    /// TDE blocker list alone uses the per-database set, so an instance primary for one group and secondary for another still lists the
    /// databases it holds as primary.</para>
    /// <para>It throws when every check failed, and names the failed ones otherwise (#13501).</para>
    /// </summary>
    public async Task<(List<RecommendationRow> Rows, string? SkippedNote, FinOpsCheckFailures Failures)> GetRecommendationsWithNoteAsync(
        int serverId, string connectionString, string utilityConnectionString, decimal monthlyCost)
    {
        var recommendations = new List<RecommendationRow>();
        var failures = new FinOpsCheckFailures();
        void CheckFailed(string label, Exception ex)
        {
            /* A stopped read is no failed check (#13891): it ends the whole pass. */
            ReadScope.Current.ThrowIfCancellationRequested();
            AppLogger.Error("FinOps", $"Recommendation check failed ({label}): {ex.Message}", ex);
            failures.Add(label, ex);
        }

        var secondary = await SecondaryReplicaScope.ReadAsync(_duckDb, serverId, DateTime.UtcNow, withForwarders: true, System.Threading.CancellationToken.None);
        /* #5633 review M3: the databases the server has now (its newest database_states snapshot; null when unknown, which filters
           nothing), as Darling's recommendations reader does. The two rules below read DuckDB history, where a database dropped
           last week still has rows; the live-query rules (1, 4, 5, 7) are current by construction. */
        var currentDatabases = await GetCurrentDatabasesAsync(serverId);

        /* #13799: rule 7 gives no row on an edition with nothing to save. Null while unread. */
        string? serverEdition = null;

        // 1. Enterprise feature usage audit (live SQL query)
        try
        {
            using var sqlConn = new SqlConnection(connectionString);
            await sqlConn.OpenAsync(ReadScope.Current);

            using var editionCmd = new SqlCommand(
                "SELECT CAST(SERVERPROPERTY('Edition') AS nvarchar(128)), " +
                "CAST(SERVERPROPERTY('ProductMajorVersion') AS integer)", sqlConn);
            editionCmd.CommandTimeout = 30;
            using var editionReader = await editionCmd.ExecuteReaderAsync(ReadScope.Current);
            string edition = "";
            int majorVersion = 0;
            if (await editionReader.ReadAsync(ReadScope.Current))
            {
                edition = editionReader.IsDBNull(0) ? "" : editionReader.GetString(0);
                majorVersion = editionReader.IsDBNull(1) ? 0 : editionReader.GetInt32(1);
            }
            serverEdition = edition;

            if (EditionNeedsLicensingAdvice(edition))
            {
                var agRole = await GetAgReplicaRoleAsync(sqlConn, CheckFailed);
                var isForwarder = false;
                try
                {
                    /* #13748: the forwarder of a distributed group reads Primary in its own group, and gets a secondary's advice. */
                    isForwarder = agRole == "Primary" && await IsDistributedForwarderAsync(serverId);
                    if (isForwarder) agRole = "Secondary";
                }
                catch (Exception ex)
                {
                    CheckFailed("Enterprise features", ex);
                }

                /* Standard Edition offers only Basic Availability Groups, so detect
                   advanced (non-basic) AGs to caveat any edition-downgrade guidance:
                   a downgrade would force the workload onto Basic AG limitations (#1085).
                   Skip the probe on a secondary, which gets its own note below. */
                var advancedAgCount = agRole == "Secondary" ? 0 : await GetAdvancedAgCountAsync(sqlConn, CheckFailed);
                string agDowngradeCaveat = advancedAgCount > 0
                    ? $" This instance hosts {advancedAgCount} Always On Availability Group" +
                      (advancedAgCount == 1 ? "" : "s") + " using advanced features. Standard Edition allows only Basic Availability Groups: two replicas, one database per group, and no readable secondary or backups on the secondary (see https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/basic-availability-groups-always-on-availability-groups#limitations)."
                    : "";

                var hardware = agRole == "Secondary" ? default : await ReadEditionHardwareAsync(sqlConn, CheckFailed);
                if (agRole != "Secondary")
                {
                    try
                    {
                        hardware = hardware with { BufferPoolMb = await LargestBufferPoolMbAsync(serverId, hardware.BufferPoolMb) };
                    }
                    catch (Exception ex)
                    {
                        CheckFailed("Enterprise features", ex);
                    }
                }

                var fit = StandardEditionFit.For(majorVersion, hardware.CpuCount, hardware.SocketCount, hardware.CoresPerSocket,
                    hardware.VirtualMachineType, hardware.BufferPoolMb, hardware.MaxServerMemoryMb);

                if (agRole == "Secondary")
                {
                    /* On an Availability Group secondary, a "downgrade to Standard
                       to save money" recommendation is misleading: every replica in
                       an AG must run the same SQL Server edition, so the decision
                       belongs to the AG as a whole and must be evaluated on the
                       primary. Emit an informational note instead and skip the
                       savings estimates (#980). */
                    recommendations.Add(new RecommendationRow
                    {
                        Category = "Licensing",
                        Severity = "Low",
                        Confidence = "High",
                        Finding = "Enterprise Edition: Availability Group secondary replica",
                        Detail = isForwarder
                            ? DistributedGroupRole.EditionDetail
                            : "This is an Availability Group secondary replica, and every replica must run the same SQL Server edition, so decide edition and licensing on the primary. " +
                              "A failover-only secondary may be covered by Software Assurance rather than separately licensed."
                    });
                }
                /* #13736: over a limit there is no saving to name, and TDE does not have to be read first. */
                else if (fit.OverLimit is not null && majorVersion >= 15)
                {
                    recommendations.Add(OverStandardLimitRecommendation(fit, agDowngradeCaveat));
                }
                // SQL Server 2019 (major version 15) moved TDE to Standard Edition.
                // On 2019+, dm_db_persisted_sku_features won't report TDE since it's
                // no longer Enterprise-restricted — so we skip the TDE-specific check
                // and give version-appropriate guidance instead.
                else if (majorVersion >= 15)
                {
                    // 2019+: Most features that were Enterprise-only moved to Standard
                    // in 2016 SP1, and TDE moved in 2019. Very few Enterprise-only
                    // features remain (e.g., certain HA configurations).
                    recommendations.Add(new RecommendationRow
                    {
                        Category = "Licensing",
                        Severity = "High",
                        Confidence = advancedAgCount > 0 ? "Low" : "Medium",
                        Finding = "Enterprise Edition may not be required",
                        Detail = "Since SQL Server 2019, TDE, compression, partitioning, columnstore and most other former Enterprise-only features are in Standard Edition. " +
                                 "Before downgrading, check whether any other Enterprise-only feature is in use, such as Always On availability groups with multiple secondaries." + fit.Note + agDowngradeCaveat,
                        EstMonthlySavings = monthlyCost > 0 ? monthlyCost * 0.40m : null
                    });
                }
                else
                {
                    /*
                    Pre-2019: only TDE is checked (dm_db_persisted_sku_features reports
                    it on these versions), so the confidence stays down.
                    */
                    using var featCmd = new SqlCommand(@"
DECLARE
    @sql nvarchar(max) = N'';

SELECT
    @sql += N'
SELECT N' + QUOTENAME(name, '''') + N' AS database_name
FROM ' + QUOTENAME(name) + N'.sys.dm_db_persisted_sku_features
WHERE feature_name = N''TransparentDataEncryption''
UNION ALL'
FROM sys.databases
WHERE database_id > 4
AND   state_desc = N'ONLINE';

IF @sql <> N''
BEGIN
    SET @sql = LEFT(@sql, LEN(@sql) - 10);
    EXEC sys.sp_executesql @sql;
END;", sqlConn);
                    featCmd.CommandTimeout = 30;

                    var tdeAllNames = new List<string>();
                    var tdeRead = false;
                    try
                    {
                        using var featReader = await featCmd.ExecuteReaderAsync(ReadScope.Current);
                        while (await featReader.ReadAsync(ReadScope.Current))
                        {
                            if (!featReader.IsDBNull(0))
                                tdeAllNames.Add(featReader.GetString(0));
                        }

                        tdeRead = true;
                    }
                    catch (SqlException ex) when (!ReadScope.IsCancelled)
                    {
                        AppLogger.Error("FinOps", $"TDE check failed: {ex.Message}", ex);
                    }

                    /* #5558: a secondary copy's TDE is the primary's to report. */
                    var tdeDbNames = AgReplicaScope.WithoutSecondaries(tdeAllNames, secondary);

                    if (fit.OverLimit is not null && (!tdeRead || tdeAllNames.Count == 0))
                    {
                        recommendations.Add(OverStandardLimitRecommendation(fit, agDowngradeCaveat));
                    }
                    else if (!tdeRead)
                    {
                        recommendations.Add(TdeNotCheckedRecommendation(agDowngradeCaveat));
                    }
                    else if (tdeAllNames.Count > 0 && tdeDbNames.Count == 0)
                    {
                        /* Every TDE database here is a secondary copy: the blocker (and the licensing estimate that follows it) is
                           the primary's finding. "No Enterprise-only features" would be false, so nothing is said. */
                    }
                    else if (tdeDbNames.Count == 0)
                    {
                        recommendations.Add(new RecommendationRow
                        {
                            Category = "Licensing",
                            Severity = "High",
                            Confidence = advancedAgCount > 0 ? "Low" : "Medium",
                            Finding = advancedAgCount > 0
                                ? "Enterprise Edition: review Availability Group requirements before downgrading"
                                : "Enterprise Edition: no database uses TDE (no other feature was checked)",
                            Detail = "No database uses Transparent Data Encryption (TDE), and no other feature was checked. Resource Governor or online index operations " +
                                 "can also need Enterprise on this version, so check your workload against Standard Edition before downgrading to save on licensing." +
                                     fit.Note + agDowngradeCaveat,
                            EstMonthlySavings = monthlyCost > 0 ? monthlyCost * 0.40m : null
                        });
                    }
                    else
                    {
                        recommendations.Add(new RecommendationRow
                        {
                            Category = "Licensing",
                            Severity = "Low",
                            Confidence = "High",
                            Finding = "TDE in use: Enterprise Edition downgrade blocker",
                            Detail = $"The following databases use Transparent Data Encryption: {string.Join(", ", tdeDbNames.Take(20))}" +
                                     (tdeDbNames.Count > 20 ? $" and {tdeDbNames.Count - 20} more" : "") +
                                     ". TDE must be removed before downgrading to Standard Edition."
                        });

                        // Check 10: License cost impact estimate (only when features ARE in use)
                        var licensed = LicensedCores.For(hardware.CpuCount, hardware.SocketCount, hardware.CoresPerSocket, hardware.VirtualMachineType);
                        if (fit.OverLimit is not null)
                        {
                            recommendations.Add(OverStandardLimitRecommendation(fit, agDowngradeCaveat));
                        }
                        else if (licensed.Count > 0)
                        {
                            var monthlySavings = licensed.Count * 5000m / 12m;
                            recommendations.Add(new RecommendationRow
                            {
                                Category = "Licensing",
                                Severity = "Low",
                                Confidence = "Low",
                                Finding = $"Enterprise to Standard would save ~${monthlySavings:N0}/mo at list pricing ({licensed.Count} {licensed.Noun})",
                                Detail = "Based on about $5,000 per core per year between Enterprise and Standard list prices, and your licensing agreement changes the real figure. " +
                                 "Check the Enterprise feature audit for downgrade blockers first." + licensed.Note,
                                EstMonthlySavings = monthlySavings
                            });
                        }
                    }
                }
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Enterprise features", ex);
        }

        /* A server enrolled minutes ago holds only the ring-buffer backfill of its first collect ("68 samples over 4 minutes"), which
           is not a day of load. Both CPU right-sizing rules (2 and 12) read the last 24 hours, the Utilization view's own window and
           P95, and speak only when that view's verdict is OVER_PROVISIONED, so they cannot disagree with it or with each other
           (#5633 item 11, #5644 W18). The advice waits until the oldest sample INSIDE those 24 hours is at least 23 hours old: a
           server collected for two days last week, closed, and restarted with 60 minutes of backfill has a 7-day span of days but a
           24-hour window of one hour. They never both land in the list: the one that keeps more cores wins. */
        var cpuWindowCoversDay = CpuWindowCoversEnough(await GetOldestCpuSampleAgeAsync(serverId, TimeSpan.FromHours(24), CheckFailed));
        RecommendationRow? computeCpuRow = null;
        var computeCpuTarget = 0;
        RecommendationRow? computeMemoryRow = null;
        int? computeMemoryTarget = null;

        /* #11777: rules 2, 3 and 12 share one utilization read, started by the first rule that asks. Each awaits it inside
           its own try block, so a failed read still reports under all three rule labels. */
        Task<UtilizationEfficiencyRow?>? utilizationRead = null;
        Task<UtilizationEfficiencyRow?> ReadUtilizationAsync() => utilizationRead ??= GetUtilizationEfficiencyAsync(serverId);

        // 2. CPU right-sizing score (from DuckDB)
        try
        {
            var util = await ReadUtilizationAsync();
            /* A window with no CPU sample reads a P95 of 0, which is "idle" only because nothing was measured.
               The utilization row gives that window no verdict (HasCpuSample is false); the advice follows it. */
            if (cpuWindowCoversDay && util != null && !util.IsAgSecondary && util.HasCpuSample && util.P95CpuPct < 30 && util.CpuCount > 4
                && util.ProvisioningStatus == ProvisioningVerdict.OverProvisioned)
            {
                var targetCores = Math.Max(4, (int)(util.CpuCount * (util.P95CpuPct / 70m)));
                var savingsPct = 1m - ((decimal)targetCores / util.CpuCount);
                /* The count is the vCores the service objective gives an Azure SQL Database, so it is named as the utilization card
                   names it; everywhere else it is cpu_count, so it is "logical CPUs", not physical cores. */
                var cpuNoun = ServerHardwareScope.CpuCoreNoun(util.EngineEdition);
                computeCpuTarget = targetCores;
                recommendations.Add(computeCpuRow = new RecommendationRow
                {
                    Category = "Compute",
                    Severity = util.P95CpuPct < 15 ? "High" : "Medium",
                    Confidence = "Medium",
                    Finding = $"CPU over-provisioned ({util.CpuCount} {cpuNoun}, P95 = {util.P95CpuPct:N1}%)",
                    Detail = $"P95 CPU utilization is {util.P95CpuPct:N1}% (avg {util.AvgCpuPct:N1}%, max {util.MaxCpuPct}%) across {util.CpuCount} {cpuNoun}. " +
                             $"Consider reducing to ~{targetCores} {cpuNoun}.",
                    EstMonthlySavings = monthlyCost > 0 ? monthlyCost * savingsPct * 0.60m : null
                });
            }
        }
        catch (Exception ex)
        {
            CheckFailed("CPU right-sizing", ex);
        }

        // 3. Memory right-sizing score (from DuckDB)
        try
        {
            /* Use P95 of total_server_memory_mb (perfmon "Total Server Memory" — the
               full set of memory SQL has committed) over 7 days, not a single-sample
               snapshot of buffer_pool_mb (data cache only). The earlier version
               could fire right after a service restart or on servers where plan
               cache / workspace memory dominates, falsely showing "buffer pool 0%". */
            var util = await ReadUtilizationAsync();
            /* No memory advice on an Azure SQL Database (engine_edition 5): its memory comes with its service objective
               and cannot be resized on its own. util.PhysicalMemoryMb is the database's own memory limit there
               (memory_stats, filled from committed_target_kb), not the host's, so the skip is not about a wrong
               denominator: there is nothing to resize. Managed Instance (8) and SQL Server are unchanged. */
            if (util != null && !util.IsAgSecondary && !util.ReplicaRoleChanged && util.PhysicalMemoryMb > 8192
                && await GetSqlEngineEditionAsync(serverId) != CollectorEngineCapability.AzureSqlDatabaseEngineEdition)
            {
                int p95Mb = 0;
                long sampleCount = 0;
                var window = RightSizingWindow.Describe(0, TimeSpan.Zero);
                using (var conn = await OpenConnectionAsync())
                using (var cmd = conn.CreateCommand())
                {
                    cmd.CommandText = @"
SELECT
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY total_server_memory_mb) AS p95_mb,
    COUNT(*) AS sample_count,
    MIN(collection_time) AS first_sample,
    MAX(collection_time) AS last_sample,
    COUNT(total_server_memory_mb) AS window_samples
FROM v_memory_stats
WHERE server_id = $1
AND   collection_time >= $2";
                    cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                    cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-7) });

                    using var reader = await cmd.ExecuteReaderAsync();
                    if (await reader.ReadAsync())
                    {
                        p95Mb = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0));
                        sampleCount = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
                        window = SampleWindow(reader, 2, 4);
                    }
                }

                // Need a handful of samples to compute a meaningful P95 — single
                // readings can be misleading, but ~16 samples is enough to smooth
                // out a single-point anomaly without delaying the recommendation
                // for hours after a fresh install.
                if (sampleCount >= 16)
                {
                    var memRatio = (decimal)p95Mb / util.PhysicalMemoryMb;
                    var targetMb = MemoryRightSizingTargetMb(p95Mb);
                    // Compared in the whole GB the text prints, so the advice never reads "of 8GB RAM ... reducing to ~8GB".
                    if (memRatio < 0.50m && targetMb / 1024 < util.PhysicalMemoryMb / 1024)
                    {
                        computeMemoryTarget = targetMb;
                        recommendations.Add(computeMemoryRow = new RecommendationRow
                        {
                            Category = "Memory",
                            Severity = memRatio < 0.30m ? "High" : "Medium",
                            Confidence = "Medium",
                            Finding = $"Memory over-provisioned (P95 SQL memory uses {PercentText.Of(memRatio)} of {util.PhysicalMemoryMb / 1024}GB RAM)",
                            Detail = $"P95 SQL Server memory from {window} is {p95Mb:N0} MB out of {util.PhysicalMemoryMb:N0} MB physical RAM ({PercentText.Of(memRatio)} utilization). " +
                                     $"Consider reducing to ~{targetMb / 1024}GB.",
                            EstMonthlySavings = monthlyCost > 0 ? monthlyCost * (1m - (decimal)targetMb / util.PhysicalMemoryMb) * 0.30m : null
                        });
                    }
                }
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Memory right-sizing", ex);
        }

        // 4. Unused index cost quantification (live SQL query)
        try
        {
            var spExists = await CheckSpIndexCleanupExistsAsync(utilityConnectionString, ReadScope.Current);
            if (!spExists)
            {
                recommendations.Add(new RecommendationRow
                {
                    Category = "Indexes",
                    Severity = "Low",
                    Confidence = "Low",
                    Finding = "Index analysis unavailable (sp_IndexCleanup not installed)",
                    Detail = "Install sp_IndexCleanup from https://github.com/erikdarlingdata/DarlingData " +
                             "to identify unused and duplicate indexes that waste storage and add write overhead."
                });
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Index analysis", ex);
        }

        // 5. Compression savings estimator (live SQL query)
        try
        {
            using var sqlConn = new SqlConnection(connectionString);
            await sqlConn.OpenAsync(ReadScope.Current);

            /* The query reads the database the connection opens in; when that is a secondary copy here, the primary reports it (#5558). */
            var compressionSkipped = AgReplicaScope.IsSkipped(secondary, sqlConn.Database);
            using var compCmd = new SqlCommand(@"
SELECT
    s.name AS schema_name,
    t.name AS table_name,
    i.name AS index_name,
    i.type_desc,
    p.data_compression_desc,
    SUM(a.total_pages) * 8 / 1024.0 AS size_mb
FROM sys.tables AS t
JOIN sys.schemas AS s ON t.schema_id = s.schema_id
JOIN sys.indexes AS i ON t.object_id = i.object_id
JOIN sys.partitions AS p ON i.object_id = p.object_id AND i.index_id = p.index_id
JOIN sys.allocation_units AS a ON p.partition_id = a.container_id
WHERE p.data_compression_desc = N'NONE'
AND   t.is_ms_shipped = 0
GROUP BY
    s.name,
    t.name,
    i.name,
    i.type_desc,
    p.data_compression_desc
HAVING SUM(a.total_pages) * 8 / 1024.0 >= 1024
ORDER BY
    size_mb DESC", sqlConn);
            compCmd.CommandTimeout = 60;

            var candidates = new List<(string Schema, string Table, string Index, string Type, decimal SizeMb)>();
            if (!compressionSkipped)
            {
                using var compReader = await compCmd.ExecuteReaderAsync(ReadScope.Current);
                while (await compReader.ReadAsync(ReadScope.Current))
                {
                    candidates.Add((
                        compReader.IsDBNull(0) ? "" : compReader.GetString(0),
                        compReader.IsDBNull(1) ? "" : compReader.GetString(1),
                        compReader.IsDBNull(2) ? "" : compReader.GetString(2),
                        compReader.IsDBNull(3) ? "" : compReader.GetString(3),
                        compReader.IsDBNull(5) ? 0m : Convert.ToDecimal(compReader.GetValue(5))
                    ));
                }
            }

            if (candidates.Count > 0)
            {
                var totalGb = candidates.Sum(c => c.SizeMb) / 1024m;
                var topItems = candidates.Take(5)
                    .Select(c => $"{c.Schema}.{c.Table} ({c.SizeMb / 1024:N1}GB)")
                    .ToList();
                recommendations.Add(new RecommendationRow
                {
                    Category = "Storage",
                    Severity = totalGb > 50 ? "High" : totalGb > 10 ? "Medium" : "Low",
                    Confidence = "High",
                    // #7690: words written out, a space before the unit, and the singular for one object.
                    Finding = $"{candidates.Count} uncompressed {(candidates.Count == 1 ? "object" : "objects")} over 1 GB ({totalGb:N1} GB total)",
                    Detail = $"Large uncompressed tables/indexes: {string.Join("; ", topItems)}" +
                             (candidates.Count > 5 ? $" and {candidates.Count - 5} more" : "") +
                             ". Consider PAGE or ROW compression to reduce storage and improve I/O."
                });
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Compression", ex);
        }

        // 6. Dormant database detection with cost impact (from DuckDB)
        try
        {
            /* "No query activity in 7 days" is only true once 7 days of query stats exist: a server enrolled hours
               ago has not been watched long enough to call any database idle. */
            var idleDbs = await HasQueryStatsCoverageAsync(serverId)
                ? await GetIdleDatabasesAsync(serverId)
                : new List<IdleDatabaseRow>();
            /* #5558: zero reads on a secondary copy is not idleness (its readers may be elsewhere). */
            idleDbs = idleDbs.Where(d => !AgReplicaScope.IsSkipped(secondary, d.DatabaseName)
                && !IsDroppedDatabase(currentDatabases, d.DatabaseName)).ToList();
            if (idleDbs.Count > 0)
            {
                var totalSizeGb = idleDbs.Sum(d => d.TotalSizeMb) / 1024m;
                var dbNames = string.Join(", ", idleDbs.Take(5).Select(d => d.DatabaseName));
                var costShare = 0m;
                if (monthlyCost > 0)
                {
                    var allDbSizes = await GetDatabaseSizeLatestAsync(serverId);
                    var totalMb = DatabaseSizeRow.AllocatedTotalMb(allDbSizes);
                    if (totalMb > 0)
                        costShare = (idleDbs.Sum(d => d.TotalSizeMb) / totalMb) * monthlyCost;
                }

                recommendations.Add(new RecommendationRow
                {
                    Category = "Databases",
                    Severity = idleDbs.Count >= 3 ? "High" : "Medium",
                    Confidence = "High",
                    Finding = string.Create(CultureInfo.InvariantCulture, $"{CountText.Plural(idleDbs.Count, "idle database")} consuming {totalSizeGb:N1}GB"),
                    Detail = $"No query activity in 7 days: {dbNames}" +
                             (idleDbs.Count > 5 ? $" and {idleDbs.Count - 5} more" : "") +
                             ". Consider archiving or removing these databases.",
                    EstMonthlySavings = costShare > 0 ? costShare : null
                });
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Dormant databases", ex);
        }

        // 7. Dev/test workload detection (live SQL query)
        try
        {
            using var sqlConn = new SqlConnection(connectionString);
            await sqlConn.OpenAsync(ReadScope.Current);

            using var devTestCmd = new SqlCommand(@"
SELECT name
FROM sys.databases
WHERE (name LIKE N'%dev%' OR name LIKE N'%test%' OR name LIKE N'%staging%' OR name LIKE N'%qa%')
AND   database_id > 4", sqlConn);
            devTestCmd.CommandTimeout = 30;

            var devDbs = new List<string>();
            using var devReader = await devTestCmd.ExecuteReaderAsync(ReadScope.Current);
            while (await devReader.ReadAsync(ReadScope.Current))
            {
                if (!devReader.IsDBNull(0))
                    devDbs.Add(devReader.GetString(0));
            }
            devDbs = AgReplicaScope.WithoutSecondaries(devDbs, secondary);

            if (devDbs.Count > 0 && DevTestDatabaseAdvice.Applies(serverEdition))
            {
                recommendations.Add(new RecommendationRow
                {
                    Category = "Environment",
                    Severity = "Medium",
                    Confidence = "Low",
                    Finding = DevTestDatabaseAdvice.Finding(devDbs.Count),
                    Detail = DevTestDatabaseAdvice.Detail(devDbs)
                });
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Dev/test detection", ex);
        }

        // 11. Maintenance window efficiency — jobs running long (from DuckDB)
        try
        {
            using var jobConn = await OpenConnectionAsync();
            using var jobCmd = jobConn.CreateCommand();
            jobCmd.CommandText = @"
SELECT
    job_name,
    COUNT(*) AS avg_runs,
    AVG(current_duration_seconds) AS avg_duration_seconds,
    MAX(current_duration_seconds) AS max_duration_seconds,
    AVG(avg_duration_seconds) AS avg_historical,
    SUM(CASE WHEN is_running_long THEN 1 ELSE 0 END) AS times_ran_long
FROM v_running_jobs
WHERE server_id = $1
AND   collection_time >= $2
AND   avg_duration_seconds > 0
GROUP BY job_name
HAVING SUM(CASE WHEN is_running_long THEN 1 ELSE 0 END) >= 3
ORDER BY times_ran_long DESC
LIMIT 10";
            jobCmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            jobCmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow.AddDays(-7) });

            using var jobReader = await jobCmd.ExecuteReaderAsync();
            while (await jobReader.ReadAsync())
            {
                var jobName = jobReader.IsDBNull(0) ? "" : jobReader.GetString(0);
                var avgDuration = jobReader.IsDBNull(2) ? 0L : ToInt64(jobReader.GetValue(2));
                var maxDuration = jobReader.IsDBNull(3) ? 0L : ToInt64(jobReader.GetValue(3));
                var avgHistorical = jobReader.IsDBNull(4) ? 0L : ToInt64(jobReader.GetValue(4));
                var timesLong = jobReader.IsDBNull(5) ? 0 : (int)ToInt64(jobReader.GetValue(5));

                recommendations.Add(new RecommendationRow
                {
                    Category = "Maintenance",
                    Severity = timesLong >= 5 ? "Medium" : "Low",
                    Confidence = "High",
                    Finding = $"{jobName} ran long {timesLong} times in 7 days",
                    Detail = $"Average duration: {FormatDuration(avgDuration)}, max: {FormatDuration(maxDuration)}, " +
                             $"historical average: {FormatDuration(avgHistorical)}. " +
                             "Review whether this job's schedule or operations need tuning."
                });
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Maintenance window", ex);
        }

        // 12. VM right-sizing — prescriptive core/memory targets (from DuckDB)
        try
        {
            var vmUtil = await ReadUtilizationAsync();
            /* #7705: an Availability Group secondary's load is only its work as a secondary, not the load it must carry after a
               failover, so it gets one informational row in place of the CPU and memory rows below. So does a server whose role changed (#13432). */
            if (vmUtil != null && (vmUtil.IsAgSecondary || vmUtil.ReplicaRoleChanged))
            {
                recommendations.Add(new RecommendationRow
                {
                    Category = "Hardware",
                    Severity = "Low",
                    Confidence = "High",
                    Finding = vmUtil.ReplicaRoleChanged ? ProvisioningVerdict.NotJudgedRoleChangedFinding : ProvisioningVerdict.NotJudgedSecondaryFinding,
                    Detail = vmUtil.ReplicaRoleChanged ? ProvisioningVerdict.NotJudgedRoleChanged24HoursExplanation : ProvisioningVerdict.NotJudgedSecondaryExplanation
                });
            }
            /* No VM to resize on Azure SQL Database (its cores and memory come with its service objective),
               and no advice from a window with no CPU sample (its P95 of 0 is not a measurement). */
            else if (vmUtil != null && vmUtil.HasCpuSample
                && await GetSqlEngineEditionAsync(serverId) != CollectorEngineCapability.AzureSqlDatabaseEngineEdition)
            {
                /* Memory side previously read util.BufferPoolMb (a single snapshot
                   of perfmon "Database Cache Memory") — only the data-cache slice
                   of the buffer pool, ignoring plan cache / workspace / locks /
                   CLR — and could trigger right after a service restart. Now use
                   7-day P95 of total_server_memory_mb from v_memory_stats, the
                   same signal the Utilization tab shows. */
                decimal p95Cpu24h = vmUtil.P95CpuPct;
                int cpuCount = vmUtil.CpuCount;
                int p95MemMb = 0;
                long memSampleCount = 0;
                var cpuWindow = "the last 24 hours"; // the Utilization view's own window and P95; the memory row below keeps its 7 days
                var memWindow = RightSizingWindow.Describe(0, TimeSpan.Zero);
                int physMb = vmUtil.PhysicalMemoryMb;

                try
                {
                    using var memConn = await OpenConnectionAsync();
                    using var memCmd = memConn.CreateCommand();
                    memCmd.CommandText = @"
SELECT
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY total_server_memory_mb) AS p95_mb,
    COUNT(*) AS sample_count,
    MIN(collection_time) AS first_sample,
    MAX(collection_time) AS last_sample,
    COUNT(total_server_memory_mb) AS window_samples
FROM v_memory_stats
WHERE server_id = $1
AND   collection_time >= $2";
                    memCmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                    memCmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-7) });

                    using var memReader = await memCmd.ExecuteReaderAsync();
                    if (await memReader.ReadAsync())
                    {
                        p95MemMb = memReader.IsDBNull(0) ? 0 : Convert.ToInt32(memReader.GetValue(0));
                        memSampleCount = memReader.IsDBNull(1) ? 0L : ToInt64(memReader.GetValue(1));
                        memWindow = SampleWindow(memReader, 2, 4);
                    }
                }
                catch { /* if we cannot get 7-day P95 memory, skip the memory prescription */ }

                // CPU prescription: only if >= 4 cores
                if (cpuCount >= 4 && vmUtil.ProvisioningStatus == ProvisioningVerdict.OverProvisioned)
                {
                    int targetCores = 0;
                    if (p95Cpu24h < 15)
                        targetCores = Math.Max(2, cpuCount / 4);
                    else if (p95Cpu24h < 30)
                        targetCores = Math.Max(2, cpuCount / 2);

                    /* One CPU right-sizing row per server: rule 2 may already have added its row, and this one then takes its
                       place only when it keeps more cores. */
                    if (cpuWindowCoversDay && targetCores > 0 && targetCores < cpuCount
                        && PrescriptiveCpuRowWins(computeCpuRow == null ? null : computeCpuTarget, targetCores))
                    {
                        if (computeCpuRow != null)
                            recommendations.Remove(computeCpuRow);
                        recommendations.Add(new RecommendationRow
                        {
                            Category = "Hardware",
                            Severity = "Medium",
                            Confidence = "Medium",
                            Finding = $"CPU: reduce from {cpuCount} to {targetCores} logical CPUs (P95 CPU {p95Cpu24h:N1}%)",
                            Detail = $"From {cpuWindow}, P95 CPU utilization was {p95Cpu24h:N1}%. " +
                                     $"Current allocation of {cpuCount} logical CPUs can safely be reduced to {targetCores} logical CPUs.",
                            EstMonthlySavings = monthlyCost > 0
                                ? monthlyCost * (1m - (decimal)targetCores / cpuCount) * 0.50m
                                : null
                        });
                    }
                }

                // Memory prescription. One memory row per server, by the CPU pair's rule.
                if (VmMemoryTargetMb(physMb, p95MemMb, memSampleCount) is int targetMb
                    && PrescriptiveMemoryRowWins(computeMemoryTarget, targetMb))
                {
                    var memRatio = (decimal)p95MemMb / physMb;
                    if (computeMemoryRow != null)
                        recommendations.Remove(computeMemoryRow);
                    recommendations.Add(new RecommendationRow
                    {
                        Category = "Hardware",
                        Severity = "Medium",
                        Confidence = "Medium",
                        Finding = $"Memory: reduce from {physMb / 1024}GB to {targetMb / 1024}GB (P95 SQL memory uses {PercentText.Of(memRatio)})",
                        Detail = $"P95 SQL Server memory from {memWindow} is {p95MemMb:N0} MB of {physMb:N0} MB physical RAM ({PercentText.Of(memRatio)}). " +
                                 $"Reducing to {targetMb / 1024}GB would still leave headroom.",
                        EstMonthlySavings = monthlyCost > 0
                            ? monthlyCost * (1m - (decimal)targetMb / physMb) * 0.30m
                            : null
                    });
                }
            }
        }
        catch (Exception ex)
        {
            CheckFailed("VM right-sizing", ex);
        }

        // 13. Storage tier optimization — flag databases with low IO latency (from DuckDB)
        try
        {
            using var ioConn = await OpenConnectionAsync();
            using var ioCmd = ioConn.CreateCommand();
            ioCmd.CommandText = @"
SELECT
    database_name,
    SUM(delta_reads) AS total_reads,
    SUM(delta_stall_read_ms) AS total_stall_read_ms,
    SUM(delta_writes) AS total_writes,
    SUM(delta_stall_write_ms) AS total_stall_write_ms,
    MIN(collection_time) FILTER (WHERE delta_reads > 0) AS first_sample,
    MAX(collection_time) FILTER (WHERE delta_reads > 0) AS last_sample,
    COUNT(*) FILTER (WHERE delta_reads > 0) AS window_samples
FROM v_file_io_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   (delta_reads > 0 OR delta_writes > 0)
GROUP BY database_name
HAVING SUM(delta_reads) > 1000";
            ioCmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            ioCmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-7) });
            /* #7706: the qualifying test and both sentences are StorageTierFigures', the one definition Darling's rule calls too. */
            var ioRows = new List<StorageTierIo>();
            using var ioReader = await ioCmd.ExecuteReaderAsync();
            while (await ioReader.ReadAsync())
            {
                var dbName = ioReader.IsDBNull(0) ? "" : ioReader.GetString(0);
                /* Review M3: a dropped database keeps its history here; Darling's storage-tier rule leaves it out. */
                if (IsDroppedDatabase(currentDatabases, dbName))
                {
                    continue;
                }

                ioRows.Add(new StorageTierIo(
                    dbName,
                    ioReader.IsDBNull(1) ? 0L : ToInt64(ioReader.GetValue(1)),
                    ioReader.IsDBNull(2) ? 0L : ToInt64(ioReader.GetValue(2)),
                    ioReader.IsDBNull(3) ? 0L : ToInt64(ioReader.GetValue(3)),
                    ioReader.IsDBNull(4) ? 0L : ToInt64(ioReader.GetValue(4)),
                    ioReader.IsDBNull(5) ? null : Convert.ToDateTime(ioReader.GetValue(5)),
                    ioReader.IsDBNull(6) ? null : Convert.ToDateTime(ioReader.GetValue(6)),
                    ioReader.IsDBNull(7) ? 0L : ToInt64(ioReader.GetValue(7))));
            }

            if (StorageTierFigures.Evaluate(ioRows) is { } storageTier)
            {
                recommendations.Add(new RecommendationRow
                {
                    Category = "Storage",
                    Severity = "Low",
                    Confidence = "Medium",
                    Finding = storageTier.Finding,
                    Detail = storageTier.Detail
                });
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Storage tier", ex);
        }

        // 14. Reserved capacity candidates — stable CPU utilization (from DuckDB). Read through the archive view,
        // like every other CPU reader: the hot table alone holds only what was collected since the last 512 MB reset.
        try
        {
            using var rcConn = await OpenConnectionAsync();
            using var rcCmd = rcConn.CreateCommand();
            rcCmd.CommandText = @"
SELECT
    AVG(sqlserver_cpu_utilization) AS avg_cpu,
    STDDEV(sqlserver_cpu_utilization) AS stddev_cpu,
    COUNT(*) AS sample_count
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2
HAVING COUNT(*) >= 24";
            rcCmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            rcCmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-7) });

            using var rcReader = await rcCmd.ExecuteReaderAsync();
            if (await rcReader.ReadAsync() && !rcReader.IsDBNull(0))
            {
                var avgCpu = Convert.ToDecimal(rcReader.GetValue(0));
                var stddevCpu = rcReader.IsDBNull(1) ? 0m : Convert.ToDecimal(rcReader.GetValue(1));

                if (avgCpu > 20 && stddevCpu > 0)
                {
                    var cv = stddevCpu / avgCpu;
                    if (cv < 0.3m)
                    {
                        var confidence = cv < 0.15m ? "High" : "Medium";
                        recommendations.Add(new RecommendationRow
                        {
                            Category = "Cloud",
                            Severity = "Low",
                            Confidence = confidence,
                            Finding = $"Stable CPU utilization (avg {avgCpu:N1}%, CV {cv:N2}): reserved capacity candidate",
                            Detail = $"CPU utilization is consistently {avgCpu:N1}% with low variance (±{stddevCpu:N1}%). " +
                                     "Reserved pricing typically saves 30-40% over pay-as-you-go for predictable workloads."
                        });
                    }
                }
            }
        }
        catch (Exception ex)
        {
            CheckFailed("Reserved capacity", ex);
        }

        failures.ThrowIfAllFailed(RecommendationCheckLabels, recommendations.Count);
        return (recommendations.OrderBy(r => r.SeveritySort).ToList(), AgReplicaScope.SkippedNote(secondary), failures);
    }

    /// <summary>The window the samples a rule read cover: their count and the oldest-to-newest span, in the right-sizing wording. Columns <paramref name="firstOrdinal"/> and the next are MIN and MAX of collection_time; <paramref name="countOrdinal"/> is the count of the value rows the rule's percentile read.</summary>
    private static string SampleWindow(System.Data.Common.DbDataReader reader, int firstOrdinal, int countOrdinal)
    {
        var count = reader.IsDBNull(countOrdinal) ? 0L : ToInt64(reader.GetValue(countOrdinal));
        if (reader.IsDBNull(firstOrdinal) || reader.IsDBNull(firstOrdinal + 1))
            return RightSizingWindow.Describe(count, TimeSpan.Zero);
        return RightSizingWindow.Describe(count, Convert.ToDateTime(reader.GetValue(firstOrdinal + 1)) - Convert.ToDateTime(reader.GetValue(firstOrdinal)));
    }

    /// <summary>How old the oldest CPU sample inside rule 2's 24-hour window must be: most of the window, so its P95 is a day's load and not the minutes since a restart.</summary>
    internal static readonly TimeSpan CpuWindowMinOldestAge = TimeSpan.FromHours(23);

    /// <summary>True when the oldest CPU sample inside the 24-hour window is at least 23 hours old, so the window's P95 describes most of a day.</summary>
    internal static bool CpuWindowCoversEnough(TimeSpan oldestSampleAge) => oldestSampleAge >= CpuWindowMinOldestAge;

    /// <summary>
    /// True when the prescriptive CPU row (rule 12) replaces the compute row (rule 2) or stands alone: it does when no compute row
    /// exists (<paramref name="computeTargetCores"/> null) or when it keeps MORE cores than that row. At a tie the compute row stays.
    /// </summary>
    internal static bool PrescriptiveCpuRowWins(int? computeTargetCores, int prescriptiveTargetCores) =>
        computeTargetCores is not int compute || prescriptiveTargetCores > compute;

    /// <summary>The memory the compute row advises keeping, and the floor of the prescriptive row.</summary>
    internal static int MemoryRightSizingTargetMb(int p95Mb) => Math.Max(8192, p95Mb * 2);

    /// <summary>The memory the prescriptive row advises keeping, or null when it advises nothing.</summary>
    internal static int? VmMemoryTargetMb(int physMb, int p95MemMb, long memSampleCount)
    {
        if (physMb < 4096 || memSampleCount < 16) return null;
        var memRatio = (decimal)p95MemMb / physMb;
        if (memRatio >= 0.40m) return null;
        var targetMb = Math.Max(memRatio < 0.25m ? physMb / 4 : physMb / 2, MemoryRightSizingTargetMb(p95MemMb));
        return targetMb / 1024 < physMb / 1024 ? targetMb : null;
    }

    /// <summary>The memory twin of <see cref="PrescriptiveCpuRowWins"/>: more memory kept wins, and a tie keeps the compute row.</summary>
    internal static bool PrescriptiveMemoryRowWins(int? computeTargetMb, int prescriptiveTargetMb) =>
        computeTargetMb is not int compute || prescriptiveTargetMb > compute;

    /// <summary>How long ago the oldest CPU sample inside the last <paramref name="window"/> was taken (rule 2 reads the last 24 hours): zero when there is none or the read fails.</summary>
    private async Task<TimeSpan> GetOldestCpuSampleAgeAsync(int serverId, TimeSpan window, Action<string, Exception> onCheckFailed)
    {
        try
        {
            var now = DateTime.UtcNow;
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = @"
SELECT MIN(collection_time)
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   sqlserver_cpu_utilization IS NOT NULL";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = now - window });
            var oldest = await command.ExecuteScalarAsync();
            if (oldest != null && oldest != DBNull.Value)
                return now - Convert.ToDateTime(oldest);
        }
        catch (Exception ex)
        {
            onCheckFailed("CPU right-sizing", ex); // with no window age that check gives no advice
        }

        return TimeSpan.Zero;
    }

    /// <summary>The number of complete UTC days (the seven before today) that must each hold a query-stats sample before a database is called idle for 7 days.</summary>
    internal const int IdleCoverageDays = 7;

    /// <summary>
    /// The bounds of the idle-coverage check at <paramref name="nowUtc"/>: the first UTC day that must hold a sample, the start of today
    /// (exclusive end, so coverage does not vanish from 00:00 UTC until the day's first sample), and the instant the oldest query-stats sample
    /// must be at or before. The per-server check and the fleet read share it.
    /// </summary>
    internal static (DateTime StartDay, DateTime EndDay, DateTime OldestCutoff) IdleCoverageBounds(DateTime nowUtc) =>
        (nowUtc.Date.AddDays(-IdleCoverageDays), nowUtc.Date, nowUtc.AddDays(-IdleCoverageDays));

    /// <summary>What the Optimization tab's Idle Databases grid says when it is empty: that no database is idle, or (when the query
    /// stats do not cover the last 7 UTC days) that idle cannot be judged yet. An empty grid after a collection gap must not read as
    /// a clean bill.</summary>
    internal static string IdleDatabasesEmptyText(bool hasCoverage) => hasCoverage
        ? "No idle databases detected"
        : "Idle databases cannot be judged yet: query stats do not cover each of the last 7 days.";

    /// <summary>
    /// True when query stats cover 7 days: the oldest sample is at or before now minus 7 days AND each of the 7 complete UTC days
    /// before today holds a sample. The advice claims "no query activity in 7 days". The oldest sample alone fails after a collection
    /// gap (every database reads as idle), and the per-day check alone fails because seven dates can follow six days of history. Today
    /// is not required, so coverage holds just after 00:00 UTC. Without coverage there is no idle row at all.
    /// </summary>
    internal async Task<bool> HasQueryStatsCoverageAsync(int serverId) =>
        (await IdleCoveredServerIdsAsync(DateTime.UtcNow, serverId)).Contains(serverId);

    /// <summary>
    /// The servers meeting the idle-coverage rule at <paramref name="nowUtc"/>, shared by the per-server check and the fleet read
    /// (#7014): each of the 7 complete UTC days holds a sample (a range count, so Parquet row groups prune), and the oldest sample is
    /// at or before now minus 7 days (an existence probe, not a MIN). The hot read and day count share one connection and the archive
    /// probes use a second. The profile reports only the last statement per connection, harmless for the hot read (no Parquet).
    /// </summary>
    internal async Task<HashSet<int>> IdleCoveredServerIdsAsync(DateTime nowUtc, int? serverId)
    {
        var (startDay, endDay, oldestCutoff) = IdleCoverageBounds(nowUtc);
        /* serverId is an int from this process, never text. */
        var serverFilter = serverId is { } id ? " AND server_id = " + id.ToString(System.Globalization.CultureInfo.InvariantCulture) : "";

        var covered = new HashSet<int>();
        var oldEnoughInHot = new HashSet<int>();
        using (var connection = await OpenConnectionAsync())
        {
            using (var hot = connection.CreateCommand())
            {
                hot.CommandText = "SELECT DISTINCT server_id FROM query_stats WHERE collection_time <= $1" + serverFilter;
                hot.Parameters.Add(new DuckDBParameter { Value = oldestCutoff });
                using var hotReader = await hot.ExecuteReaderAsync();
                while (await hotReader.ReadAsync())
                    oldEnoughInHot.Add(Convert.ToInt32(hotReader.GetValue(0)));
            }

            using var days = connection.CreateCommand();
            days.CommandText = @"
SELECT server_id
FROM v_query_stats
WHERE collection_time >= $1 AND collection_time < $2" + serverFilter + @"
GROUP BY server_id
HAVING COUNT(DISTINCT CAST(collection_time AS DATE)) >= $3";
            days.Parameters.Add(new DuckDBParameter { Value = startDay });
            days.Parameters.Add(new DuckDBParameter { Value = endDay });
            days.Parameters.Add(new DuckDBParameter { Value = (long)IdleCoverageDays });
            using var daysReader = await days.ExecuteReaderAsync();
            while (await daysReader.ReadAsync())
                covered.Add(Convert.ToInt32(daysReader.GetValue(0)));
        }

        var undecided = covered.Where(c => !oldEnoughInHot.Contains(c)).ToList();
        var result = covered.Where(oldEnoughInHot.Contains).ToHashSet();
        if (undecided.Count == 0)
            return result;

        /* One uncorrelated LIMIT 1 branch per server. A correlated EXISTS or a join would be a semi-join over the whole archive
           up to the cutoff; a LIMIT 1 over the filtered scan stops at the first row it finds. */
        using (var connection = await OpenConnectionAsync())
        {
            using var probe = connection.CreateCommand();
            probe.CommandText = string.Join(" UNION ALL ", undecided.Select(u =>
                "SELECT " + u.ToString(System.Globalization.CultureInfo.InvariantCulture)
                + " AS server_id FROM (SELECT 1 FROM v_query_stats WHERE server_id = " + u.ToString(System.Globalization.CultureInfo.InvariantCulture)
                + " AND collection_time <= $1 LIMIT 1)"));
            probe.Parameters.Add(new DuckDBParameter { Value = oldestCutoff });
            using var probeReader = await probe.ExecuteReaderAsync();
            while (await probeReader.ReadAsync())
                result.Add(Convert.ToInt32(probeReader.GetValue(0)));
        }

        return result;
    }

    private static string FormatDuration(long seconds)
    {
        if (seconds >= 3600)
            return $"{seconds / 3600}h {(seconds % 3600) / 60}m {seconds % 60}s";
        if (seconds >= 60)
            return $"{seconds / 60}m {seconds % 60}s";
        return $"{seconds}s";
    }
}
