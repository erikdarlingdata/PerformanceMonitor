using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpServerInfoTools
{
    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_server_properties"), Description("Gets SQL Server instance properties: edition, version, CPU count, memory, socket/core topology, HADR, clustering, the clock (utc_offset_minutes, time_zone_id), and sqlserver_start_time (UTC). LATEST IS A TIME: the newest snapshot, not a window; captured_at is when it was collected, and on a stalled collector it is the only sign of staleness. time_zone_id is CURRENT_TIMEZONE_ID() (SQL Server 2022+/Azure SQL only); null means a pre-2022 engine, so only the offset in force at captured_at is known, and an instant across a DST transition from it can read an hour off. <<GUIDE>> Gets SQL Server instance properties: edition, version, CPU count, physical memory, socket/core topology, HADR status, clustering, and the server's clock: utc_offset_minutes is the UTC offset in force when the snapshot was collected, and time_zone_id is the engine's own time-zone name (CURRENT_TIMEZONE_ID(), SQL Server 2022+ and Azure SQL only) - a null time_zone_id means a pre-2022 engine, where only the offset is known and any instant on the far side of a DST transition from the snapshot is placed an hour off by that offset. Use for capacity planning and edition-aware recommendations. LATEST IS A TIME: this reads the newest properties snapshot, not a window, and captured_at is the instant it was collected - a core count or memory figure here is what the server reported AT that stamp, and on a server whose collector has stalled the stamp is the only thing that says how stale it is. sqlserver_start_time is when the instance last started, in UTC, an ISO 8601 instant (the stored value is the server's own local time, moved to UTC with this snapshot's time zone, else its offset); read it before you compare a window before a change with one after it, because a restart empties the plan cache, starts memory cold and resets the wait counters, so a rise right after a restart can be the restart and not the change. It is null when the engine did not report it (a login without VIEW SERVER STATE, or VIEW DATABASE STATE on an Azure SQL Database) and when the snapshot recorded neither an offset nor a zone, because a start time with no clock cannot be placed in UTC. ON AN AZURE SQL DATABASE (engine_edition 5) sqlserver_start_time is the start of the engine process on the node hosting the database, so a failover or platform maintenance moves it and it is not a restart of the database itself, and the host's hardware is not the database's allocation: hyperthread_ratio, socket_count, cores_per_socket and physical_memory_mb come back null with a hardware_note, cpu_count is the database's own scheduler count (it can be higher than its vCores), and service_objective with vcore_count says what the database is given.")]
    public static async Task<string> GetServerProperties(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var row = await dataService.GetLatestServerPropertiesAsync(resolved.ServerId);
            if (row == null)
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "server_properties")
                    ?? McpHelpers.Status("unavailable", $"No server properties available for {resolved.DisplayName}. The properties collector may not have run yet. Check get_collection_health for {resolved.DisplayName} to see if the collector is failing or still waiting for its first run.");

            return ServerPropertiesPayload(resolved.DisplayName, row);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_server_properties", ex);
        }
    }

    /// <summary>
    /// The <c>get_server_properties</c> payload for one snapshot. On an Azure SQL Database (edition 5) the stored
    /// <c>hyperthread_ratio</c>, <c>socket_count</c>, <c>cores_per_socket</c> and <c>physical_memory_mb</c> are the host's, so they are
    /// null, <c>cpu_count</c> passes through, <c>vcore_count</c> rides beside <c>service_objective</c>, and a <c>hardware_note</c> says
    /// why. Darling's tool emits the same shape in the same words.
    /// </summary>
    internal static string ServerPropertiesPayload(string serverName, ServerPropertiesRow row)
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
               named allowance on both SKUs; a cut-over rather than an alias, because the census is the
               contract and a second key for one instant is the drift it exists to refuse. */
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
            /* v63 (#3653 item 13, Q8): the clock pair. The offset is the one IN FORCE at captured_at,
               which is exact for an instant on the same side of a DST transition and an hour wrong for
               one on the other (#3231); the zone is what can tell the two apart. NULL is a real answer
               for the zone - CURRENT_TIMEZONE_ID() is SQL Server 2022+ / Azure SQL only - and the note
               says what it means rather than leaving a caller to read it as "not collected". Byte-for-byte
               the keys Darling's tool emits. */
            utc_offset_minutes = row.UtcOffsetMinutes,
            time_zone_id = string.IsNullOrEmpty(row.TimeZoneId) ? null : row.TimeZoneId,
            time_zone_note = string.IsNullOrEmpty(row.TimeZoneId)
                ? "time_zone_id is null: a pre-2022 engine (CURRENT_TIMEZONE_ID() is SQL Server 2022+ / Azure SQL only), so only the offset in force at captured_at is known."
                : "time_zone_id is the engine's own zone (CURRENT_TIMEZONE_ID()); utc_offset_minutes is the offset that zone had at captured_at.",
            /* #11197: the instance start, in UTC and null when it cannot be placed (see startedUtc above). It is the same key in Darling's tool. */
            sqlserver_start_time = startedUtc?.ToString("o")
        };

        if (!ServerHardwareScope.HardwareIsTheHosts(row.EngineEdition))
            return JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);

        var scoped = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
        return ServerHardwareScope.ScopeServerPropertiesPayload(scoped, row.VcoreCount).ToJsonString(McpHelpers.JsonOptions);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_database_sizes"), Description("Gets database file sizes, space usage, and volume free space. Shows each database file with total size, used space, auto-growth settings, and the underlying volume's capacity. Use for capacity planning and identifying space pressure. LATEST IS A TIME: this reads the newest size snapshot (with as_of, the newest at or before it), not a window, and captured_at is the instant it was collected - a volume's free space here is what it was AT that stamp, and a file that grew since is not reflected until the next collection.")]
    public static async Task<string> GetDatabaseSizes(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        try
        {
            /* #5244: database_name appended LAST (H1). A blank is "no filter"; any other value is kept exactly (no trim) and matches
               exactly, as on Darling. The filter is on the newest snapshot's ROWS, so captured_at is the server's whatever the filter. */
            var names = string.IsNullOrWhiteSpace(database_name) ? null : new[] { database_name };
            var rows = await dataService.GetLatestDatabaseSizeStatsAsync(resolved.ServerId, names, asOfUtc);
            if (rows.Count == 0)
            {
                /* A filter that matches no database in a snapshot that exists is an answer about the chosen database, not about
                   collection: the probe is the same newest-snapshot read, unfiltered (Darling's twin words it the same). */
                if (names != null && await dataService.GetLatestDatabaseSizeStatsAsync(resolved.ServerId, asOfUtc: asOfUtc) is { Count: > 0 } snapshot)
                    return McpHelpers.StatusForDatabase("empty",
                        $"No database size rows for {McpDatabaseSelection.Scope(names)} on {resolved.DisplayName} in the snapshot captured at "
                        + $"{snapshot[0].CollectionTime:o}. Check the database name against the server's unfiltered get_database_sizes: the filter "
                        + "matches exactly, and an excluded or renamed database looks identical to one with no files.",
                        McpDatabaseSelection.Describe(names));

                /* #5244: every answer shape says which database it was limited to (null for every database). */
                return McpHelpers.WithDatabase(
                           await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "database_size_stats"),
                           McpDatabaseSelection.Describe(names))
                    ?? (asOfUtc is DateTime at
                        ? await McpQueryTools.AddedAfterRangeOrAnswerAsync(dataService, resolved.ServerId, at - AsOfSnapshot.HourlyLookback, at,
                            McpHelpers.StatusForDatabase("unavailable", AsOfSnapshot.NoneMessage("database size", AsOfSnapshot.HourlyLookback, at), McpDatabaseSelection.Describe(names)))
                        : null)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                    ?? McpHelpers.WithDatabase(
                        await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "database_size_stats"),
                        McpDatabaseSelection.Describe(names))
                    ?? McpHelpers.StatusForDatabase("unavailable", "No database size data available. The size collector may not have run yet.", McpDatabaseSelection.Describe(names));
            }

            var serverIsHyperscale = await McpEngineCapability.IsHyperscaleAsync(dataService, resolved.ServerId);
            return DatabaseSizesPayload(resolved.DisplayName, rows, McpDatabaseSelection.Describe(names), serverIsHyperscale);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_database_sizes", ex);
        }
    }

    /// <summary>
    /// The get_database_sizes payload, apart from the read so tests need no store. A file with no allocated size (Azure Hyperscale LOG)
    /// keeps a null <c>total_size_mb</c>, adds nothing to the total, and adds <see cref="HyperscaleLogSize.Note"/>. The one row another
    /// database on an Azure SQL Database server gets holds data size only: that row and its database entry carry
    /// <see cref="AzureSiblingDatabaseSize.LogNote"/> under <see cref="AzureSiblingDatabaseSize.RowNoteKey"/>, and so does the
    /// top-level note. Darling's twin gives the same words and shape. <paramref name="databaseEcho"/> (#5244) is always written.
    /// </summary>
    internal static string DatabaseSizesPayload(string serverName, IReadOnlyList<DatabaseSizeStatsRow> rows, string? databaseEcho = null, bool serverIsHyperscale = false)
    {
        /* #6178: a data file's max size is a per-file cap on Hyperscale. The stored server properties say so when the read has
           them; a log file with no size says so in the rows (and is the fallback when the properties are missing). */
        var hyperscaleDatabases = HyperscaleLogSize.HyperscaleDatabases(
            rows.Select(r => (r.DatabaseName, (string?)r.FileTypeDesc, r.TotalSizeMb is not null)), serverIsHyperscale);
        var databases = rows
            .GroupBy(r => r.DatabaseName)
            .Select(g =>
            {
                var database = new Dictionary<string, object?>
                {
                    ["database_name"] = g.Key,
                    /* A file with no allocated size (the Hyperscale log file, in the log service) adds nothing,
                       so a Hyperscale database's total is its data file alone, and used sums over the same files.
                       Used is null when none of those files has a used size: that is unknown, not 0 MB. */
                    /* #8572: summed doubles carry float noise (985829.2999999999), so the totals are rounded to the two places a megabyte
                       figure carries elsewhere. */
                    ["total_size_mb"] = Math.Round(g.Sum(r => r.TotalSizeMb ?? 0), 2),
                    ["used_size_mb"] = McpHelpers.RoundTo(UsedSizeTotalMb(g), 2)
                };
                if (g.Any(r => r.IsAzureSiblingRow))
                    database[AzureSiblingDatabaseSize.RowNoteKey] = AzureSiblingDatabaseSize.LogNote;
                var hyperscale = hyperscaleDatabases.Contains(g.Key);
                database["files"] = g.Select(r => FilePayload(r, hyperscale)).ToList();
                return database;
            })
            .ToList();

        /* A null total_size_mb is the Hyperscale log file, whose size is n/a (log service) rather than a
           storage figure; a sibling row holds data size only. The note rides only on a payload that has one of
           the two, so every other server's shape is unchanged. */
        var note = AzureSiblingDatabaseSize.DatabaseSizesNote(
            hasLogServiceFile: rows.Any(r => r.TotalSizeMb is null),
            hasSiblingRow: rows.Any(r => r.IsAzureSiblingRow),
            hasHyperscaleDataFileCap: rows.Any(r => !r.IsAzureSiblingRow
                && HyperscaleLogSize.IsDataFileWithFileCap(r.FileTypeDesc, hyperscaleDatabases.Contains(r.DatabaseName), r.MaxSizeMb is > 0)));
        if (note is not null)
        {
            return JsonSerializer.Serialize(new
            {
                server = serverName,
                database_name = databaseEcho,
                /* #3653: captured_at - see GetServerProperties above for why it is a cut-over, not an alias. */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                file_count = rows.Count,
                note,
                databases
            }, McpHelpers.JsonOptions);
        }

        return JsonSerializer.Serialize(new
        {
            server = serverName,
            database_name = databaseEcho,
            /* #3653: captured_at - see GetServerProperties above for why it is a cut-over, not an alias. */
            captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
            file_count = rows.Count,
            databases
        }, McpHelpers.JsonOptions);
    }

    /// <summary>One file of a database in the payload. The note key is added to the one row another database on an
    /// Azure SQL Database server gets, and to no other.</summary>
    private static Dictionary<string, object?> FilePayload(DatabaseSizeStatsRow r, bool hyperscaleDatabase)
    {
        var file = new Dictionary<string, object?>
        {
            ["file_name"] = r.FileName,
            ["file_type"] = r.FileTypeDesc,
            ["total_size_mb"] = McpHelpers.RoundTo(r.TotalSizeMb, 2),
            ["used_size_mb"] = McpHelpers.RoundTo(r.UsedSizeMb, 2)
        };
        if (r.IsAzureSiblingRow)
            file[AzureSiblingDatabaseSize.RowNoteKey] = AzureSiblingDatabaseSize.LogNote;
        else if (HyperscaleLogSize.IsDataFileWithFileCap(r.FileTypeDesc, hyperscaleDatabase, r.MaxSizeMb is > 0))
            file[AzureSiblingDatabaseSize.RowNoteKey] = HyperscaleLogSize.DataFileMaxSizeNote;
        file["auto_growth_mb"] = r.AutoGrowthMb;
        /* #5633 item 6: a file that grows by a percentage has no fixed MB step; is_percent_growth says which, growth_pct is the step. */
        file["is_percent_growth"] = r.IsPercentGrowth;
        file["growth_pct"] = r.GrowthPct;
        file["max_size_mb"] = r.MaxSizeMb;
        file["volume_mount_point"] = r.VolumeMountPoint;
        file["volume_total_mb"] = r.VolumeTotalMb;
        file["volume_free_mb"] = r.VolumeFreeMb;
        return file;
    }

    /// <summary>The used space of the files whose size counts toward their database's total, or null when none of
    /// them has a used size: a database whose used space is not known is not using 0 MB.</summary>
    private static double? UsedSizeTotalMb(IEnumerable<DatabaseSizeStatsRow> files)
    {
        double? used = null;
        foreach (var file in files)
        {
            if (file.TotalSizeMb is not null && file.UsedSizeMb is double fileUsed)
                used = (used ?? 0) + fileUsed;
        }

        return used;
    }
}
