/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgFactCollector
{
    // Latest value PER configuration_name (ROW_NUMBER, not LIMIT N): server_config accumulates
    // a row per capture, so LIMIT-N-ORDER-BY-time returns the newest N ROWS — which collapses to
    // one config when captures are frequent, silently dropping settings. Partition by name and
    // take rn = 1 so each requested setting is its latest value at or before $2, the analysis window's end.
    // #11009: the read takes only the newest capture for each server within the bound, which is why unchanged hours (no rows
    // written) do not hide the current values: the newest capture still holds every setting as it stands.
    // #11009: the read is held to the server's newest capture at or before $2 (a capture writes every setting), through a
    // scalar subquery TimescaleDB runs as an InitPlan so it drops the older chunks at run time. Without it the only index is on
    // capture_time, so the read walked every capture the server had ever written to return seven rows.
    public const string ServerConfigSql = @"
WITH latest AS (
    SELECT
        configuration_name,
        value_in_use,
        ROW_NUMBER() OVER (PARTITION BY configuration_name ORDER BY capture_time DESC) AS rn
    FROM server_config
    WHERE server_id = $1
    AND   capture_time <= $2
    AND   capture_time = (SELECT MAX(capture_time) FROM server_config WHERE server_id = $1 AND capture_time <= $2)
    AND   configuration_name IN (
        'cost threshold for parallelism',
        'max degree of parallelism',
        'max server memory (MB)',
        'min server memory (MB)',
        'max worker threads',
        'priority boost',
        'lightweight pooling'
    )
)
SELECT configuration_name, value_in_use
FROM latest
WHERE rn = 1";

    /// <summary>
    /// Collects server configuration settings relevant to analysis.
    /// These become facts that amplifiers and the config audit tool can reference
    /// to make recommendations specific (e.g., "your CTFP is 50" vs "check CTFP").
    /// </summary>
    private async Task CollectServerConfigFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

        using var cmd = new NpgsqlCommand(ServerConfigSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

        // max/min server memory are read alongside the rooted CONFIG_* facts so the
        // narrow-memory derivation below can compare them without a second query.
        double? maxMemoryMb = null;
        double? minMemoryMb = null;

        using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
        {
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var configName = reader.GetString(0);
                var value = Convert.ToDouble(reader.GetValue(1));

                if (configName == "max server memory (MB)") maxMemoryMb = value;
                if (configName == "min server memory (MB)") minMemoryMb = value;

                var factKey = configName switch
                {
                    "cost threshold for parallelism" => "CONFIG_CTFP",
                    "max degree of parallelism" => "CONFIG_MAXDOP",
                    "max server memory (MB)" => "CONFIG_MAX_MEMORY_MB",
                    "min server memory (MB)" => "CONFIG_MIN_MEMORY_MB",
                    "max worker threads" => "CONFIG_MAX_WORKER_THREADS",
                    "priority boost" => "CONFIG_PRIORITY_BOOST",
                    "lightweight pooling" => "CONFIG_LIGHTWEIGHT_POOLING",
                    _ => null
                };

                if (factKey == null) continue;

                facts.Add(new Fact
                {
                    Source = "config",
                    Key = factKey,
                    Value = value,
                    ServerId = context.ServerId,
                    Metadata = new Dictionary<string, double>
                    {
                        ["value_in_use"] = value
                    }
                });
            }
        }

        // CONFIG_MIN_MAX_MEMORY_NARROW: emitted only when max is configured AND min is pinned
        // near it (shared rule so Dashboard/Lite/Darling agree).
        var narrow = FactRemediation.BuildNarrowMemoryFact(context.ServerId, maxMemoryMb, minMemoryMb);
        if (narrow is not null)
            facts.Add(narrow);
    }

    public const string ServerMetadataSql = @"
SELECT engine_edition,
       CAST(SPLIT_PART(product_version, '.', 1) AS INTEGER) AS major_version
FROM server_properties
WHERE server_id = $1
AND   collection_time <= $2
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// Collects SQL Server edition and major version from the server_properties table.
    /// These are persisted by the collection service after connection check.
    /// </summary>
    private async Task CollectServerMetadataFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(ServerMetadataSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var edition = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0));
            var majorVersion = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1));

            if (edition > 0)
                facts.Add(new Fact { Source = "config", Key = "SERVER_EDITION", Value = edition, ServerId = context.ServerId });
            if (majorVersion > 0)
                facts.Add(new Fact { Source = "config", Key = "SERVER_MAJOR_VERSION", Value = majorVersion, ServerId = context.ServerId });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Columns may not exist yet (pre-migration). An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /* #3896: the NEWEST capture only. database_config is an on-load snapshot — every database in one
       capture shares its capture_time — so a database dropped since is simply absent from the newest one,
       and a per-database latest-ever read kept counting it (and its auto_shrink, its recovery model) until
       retention aged its old captures out. The drill-down that lists these databases
       (PgDrillDownCollector.ConfigIssuesSql) was already anchored this way. No lookback bound: an on-load
       capture can be weeks old on a healthy, long-connected server.

       #9587: master, msdb, model, tempdb and rdsadmin are left out of every count. rdsadmin is the platform's own
       database on Amazon RDS for SQL Server: the customer cannot change its settings, so an RCSI-off count that
       included it would raise DB_CONFIG on a server whose user databases are all fine. The drill-down
       (PgDrillDownCollector.ConfigIssuesSql) leaves out the same five. */
    public const string DatabaseConfigSql = @"
WITH latest AS (
    SELECT database_name, recovery_model, is_auto_shrink_on, is_auto_close_on,
           is_read_committed_snapshot_on, is_auto_create_stats_on, is_auto_update_stats_on,
           is_query_store_on, compatibility_level, page_verify_option,
           is_accelerated_database_recovery_on,
           ROW_NUMBER() OVER (PARTITION BY database_name ORDER BY capture_time DESC) AS rn
    FROM database_config
    WHERE server_id = $1
    AND   capture_time = (SELECT MAX(capture_time) FROM database_config WHERE server_id = $1 AND capture_time <= $2)
    /*SEC*/
)
SELECT
    COUNT(*) AS database_count,
    COUNT(CASE WHEN is_auto_shrink_on THEN 1 END) AS auto_shrink_count,
    COUNT(CASE WHEN is_auto_close_on THEN 1 END) AS auto_close_count,
    COUNT(CASE WHEN NOT is_read_committed_snapshot_on THEN 1 END) AS rcsi_off_count,
    COUNT(CASE WHEN NOT is_auto_create_stats_on THEN 1 END) AS auto_create_stats_off_count,
    COUNT(CASE WHEN NOT is_auto_update_stats_on THEN 1 END) AS auto_update_stats_off_count,
    COUNT(CASE WHEN page_verify_option != 'CHECKSUM' THEN 1 END) AS page_verify_not_checksum_count,
    COUNT(CASE WHEN recovery_model = 'FULL' THEN 1 END) AS full_recovery_count,
    COUNT(CASE WHEN recovery_model = 'SIMPLE' THEN 1 END) AS simple_recovery_count,
    COUNT(CASE WHEN is_query_store_on THEN 1 END) AS query_store_on_count
FROM latest WHERE rn = 1
AND database_name NOT IN ('master', 'msdb', 'model', 'tempdb', 'rdsadmin')";

    /// <summary>
    /// Collects database configuration facts: RCSI status, auto_shrink, auto_close,
    /// recovery model. Aggregates counts across databases.
    /// </summary>
    private async Task CollectDatabaseConfigFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        await AddQueryStoreErrorFactAsync(context, facts);
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(DatabaseConfigSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));
            /* #5558: a database this node holds only as a secondary copy is the primary's to report (and drops out of
               every count here, database_count included). */
            PgSecondaryReplicaScope.Apply(cmd, context, "DB_CONFIG", "database_name");

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var dbCount = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
            if (dbCount == 0) return;

            var autoShrink = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            var autoClose = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var rcsiOff = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
            var autoCreateOff = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
            var autoUpdateOff = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
            var pageVerifyBad = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
            var fullRecovery = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
            var simpleRecovery = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8));
            var queryStoreOn = reader.IsDBNull(9) ? 0L : ToInt64(reader.GetValue(9));

            facts.Add(new Fact
            {
                Source = "database_config",
                Key = "DB_CONFIG",
                Value = dbCount,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["database_count"] = dbCount,
                    ["auto_shrink_on_count"] = autoShrink,
                    ["auto_close_on_count"] = autoClose,
                    ["rcsi_off_count"] = rcsiOff,
                    ["auto_create_stats_off_count"] = autoCreateOff,
                    ["auto_update_stats_off_count"] = autoUpdateOff,
                    ["page_verify_not_checksum_count"] = pageVerifyBad,
                    ["full_recovery_count"] = fullRecovery,
                    ["simple_recovery_count"] = simpleRecovery,
                    ["query_store_on_count"] = queryStoreOn
                }
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// #7675: ONE <c>QUERY_STORE_ERROR</c> fact when the newest <c>query_store_health</c> capture holds a database whose actual state is
    /// <c>ERROR</c>: the store stopped on an internal error, so its newest rows are old and nothing else in the analysis says so. The
    /// capture is read whatever the window, as the <c>DB_CONFIG</c> fact's is. <c>read_write_count</c> counts the databases that WANT to
    /// record (desired state READ_WRITE), which the scorer ranks above a store that was turned OFF and then errored; the database names ride
    /// <see cref="Fact.ObjectName"/>. The same shape, key and metadata in Lite and Darling.
    /// </summary>
    public const string QueryStoreErrorSql = @"
SELECT database_name, desired_state
FROM v_query_store_health
WHERE server_id = $1
AND   capture_time = (SELECT MAX(capture_time) FROM v_query_store_health WHERE server_id = $1)
AND   upper(trim(actual_state)) = 'ERROR'
/*SEC*/
ORDER BY database_name";

    private async Task AddQueryStoreErrorFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(QueryStoreErrorSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            PgSecondaryReplicaScope.Apply(cmd, context, "QUERY_STORE_ERROR", "database_name");

            var names = new List<string>();
            long wantsRecording = 0;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                names.Add(reader.GetString(0));
                if (!reader.IsDBNull(1) && string.Equals(reader.GetString(1).Trim(), "READ_WRITE", StringComparison.OrdinalIgnoreCase))
                    wantsRecording++;
            }

            if (names.Count == 0) return;

            facts.Add(new Fact
            {
                Source = "database_config",
                Key = "QUERY_STORE_ERROR",
                Value = names.Count,
                ServerId = context.ServerId,
                ObjectName = string.Join(", ", names),
                Metadata = new Dictionary<string, double>
                {
                    ["error_count"] = names.Count,
                    ["read_write_count"] = wantsRecording
                }
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /* #3929: bounded by capture_time BETWEEN $2 AND $3 (the on-load-aware lookback PgLatestValueBounds stamps,
       and the window's end), NOT unbounded across all retained history like before. Without the lower bound, a
       flag's ROW_NUMBER partition never gets a fresh row once the flag is turned off (DBCC TRACESTATUS(-1)
       lists only flags that are ON), so its last ON row stayed rn = 1 for the rest of the table's 30-day
       retention. With it, a flag missing from every capture inside the window has no row there at all and
       simply never appears - including a server with NO flags on, where the window can be entirely empty. The
       upper bound matches every other latest-value read (#3896): a historical window (compare_analysis,
       analyze_server's anchored mode) must read the state as it stood AT ITS END, not pick up a flag flipped
       after it. The flags are the ones in the window's NEWEST capture, not each flag's own newest row: a flag
       turned off while another stays on drops out at the next daily capture instead of lingering until its
       last ON row leaves the window. Only a capture that finds every flag off, which writes no row, still
       falls back to the capture before it, and the window bounds that too. */
    public const string TraceFlagsSql = @"
SELECT trace_flag
FROM trace_flags
WHERE server_id = $1
AND   is_global = true
AND   status = true
AND   capture_time =
(
    SELECT MAX(capture_time)
    FROM trace_flags
    WHERE server_id = $1
    AND   capture_time >= $2
    AND   capture_time <= $3
)
ORDER BY trace_flag";

    /// <summary>
    /// Collects active global trace flags. Context for the AI to factor into recommendations.
    /// </summary>
    private async Task CollectTraceFlagFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(TraceFlagsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.LatestValueStartFor("trace_flags"), DateTimeKind.Unspecified));
            cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            var metadata = new Dictionary<string, double>();
            var flagCount = 0;

            while (await reader.ReadAsync(context.CancellationToken))
            {
                var flag = Convert.ToInt32(reader.GetValue(0));
                metadata[$"TF_{flag}"] = 1;
                flagCount++;
            }

            if (flagCount == 0) return;

            metadata["flag_count"] = flagCount;

            facts.Add(new Fact
            {
                Source = "config",
                Key = "TRACE_FLAGS",
                Value = flagCount,
                ServerId = context.ServerId,
                Metadata = metadata
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// The newest <c>server_properties</c> row for the SERVER_HARDWARE fact. On an Azure SQL Database (engine_edition 5) the CPU
    /// count is the vcore_count parsed from the service objective (NULL for a DTU objective or an elastic pool, which leaves no
    /// fact), not the stored cpu_count: that is the number of schedulers the database can see, which can be higher than its vCores
    /// (a 1-vCore database reads 2). There hyperthread_ratio, physical_memory_mb, socket_count and cores_per_socket describe the
    /// HOST, and <see cref="FactCollectorHelpers.BuildServerHardwareFact"/> carries none of them; the recommended MAXDOP is taken
    /// from the vCores. A Managed Instance (engine_edition 8) keeps its cpu_count with its vCores recorded (#10566), the count its ring
    /// buffer CPU percent is a share of. Every other edition reads as it always did. Lite's DuckDbFactCollector carries the same CASE.
    /// </summary>
    public const string ServerPropertiesSql = @"
SELECT CASE WHEN engine_edition = 5 THEN vcore_count WHEN engine_edition = 8 THEN cpu_count ELSE COALESCE(vcore_count, cpu_count) END AS cpu_count, hyperthread_ratio, physical_memory_mb,
       socket_count, cores_per_socket, is_hadr_enabled, edition, product_version,
       lock_pages_in_memory, instant_file_initialization_enabled, memory_dump_count, engine_edition
FROM server_properties
WHERE server_id = $1
AND   collection_time <= $2
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// Collects server hardware properties: CPU count, cores, sockets, memory.
    /// Critical context for MAXDOP and memory recommendations.
    /// </summary>
    private async Task CollectServerPropertiesFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(ServerPropertiesSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(DateTime.SpecifyKind(context.TimeRangeEnd, DateTimeKind.Unspecified));

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var cpuCount = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0));
            var htRatio = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1));
            var physicalMemMb = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var socketCount = reader.IsDBNull(3) ? 0 : Convert.ToInt32(reader.GetValue(3));
            var coresPerSocket = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4));
            var hadrEnabled = !reader.IsDBNull(5) && Convert.ToBoolean(reader.GetValue(5));
            var edition = reader.IsDBNull(6) ? string.Empty : reader.GetString(6);
            bool? lpim = reader.IsDBNull(8) ? (bool?)null : Convert.ToBoolean(reader.GetValue(8));
            bool? ifi = reader.IsDBNull(9) ? (bool?)null : Convert.ToBoolean(reader.GetValue(9));
            int? dumpCount = reader.IsDBNull(10) ? (int?)null : Convert.ToInt32(reader.GetValue(10));
            int? engineEdition = reader.IsDBNull(11) ? (int?)null : Convert.ToInt32(reader.GetValue(11));
            var hardwareIsTheHosts = ServerHardwareScope.HardwareIsTheHosts(engineEdition);

            var hardwareFact = FactCollectorHelpers.BuildServerHardwareFact(
                context, hardwareIsTheHosts, cpuCount, htRatio, physicalMemMb, socketCount, coresPerSocket, hadrEnabled);
            if (hardwareFact is null) return;

            facts.Add(hardwareFact);

            // WS5 server-health advisories (advise-only). Gating mirrors the Lite/Dashboard
            // collectors so all consumers agree on what is worth flagging; a fact that would
            // score 0 is simply never emitted (noise control).
            FactCollectorHelpers.EmitServerHealthFacts(context, facts, edition, physicalMemMb, lpim, ifi, dumpCount, hardwareIsTheHosts);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

}
