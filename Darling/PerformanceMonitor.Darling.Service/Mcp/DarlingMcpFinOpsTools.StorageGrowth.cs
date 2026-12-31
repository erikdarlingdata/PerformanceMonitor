/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpFinOpsTools
{
    internal const string StorageGrowthView = "storage_growth";

    internal const string StorageGrowthViewLine =
        "storage_growth: database sizes, growth, fastest-growing tables.";

    internal const string StorageGrowthViewGuide =
        "storage_growth answers one level at a time, picked by parameters, beside server, view, level and hours_back; hours_back sets the objects window: 24 (the default) means 30 days, otherwise a whole number of days from 7 to 90 (168 to 2160 hours) is the window; any other value is refused, and the databases level ignores it (its past sizes are fixed at 7 and 30 days). The window is window_days; an object's growth runs from growth_from, the snapshot nearest window_days before the database's newest (within 25h, else the earliest in the window), to growth_to, the newest, and its daily rate is that growth divided by the days between the two (null under half a day). growth_from is null with one snapshot only. The daily rate of get_table_index_sizes is over all stored history. A window over 30 days returns at most 12 objects (truncated says so), so 90 days of cells fit the 32 KB answer. No database_name: level databases, the section databases (status, message, captured_at, snapshot_is_old, database_count, truncated, rows) with up to 50 rows (limit sets the count here: 1 to 500, the default 10 meaning 50), ordered by growth_30d_mb descending (null last), then growth_7d_mb descending (null last), then current_size_mb descending, then database_name; database_count is the count before the cap; captured_at is the server's newest size snapshot, which every row is from, and snapshot_is_old true means it is older than the collection should leave it, so the growth is not current. Rows are database_name, current_size_mb, size_7d_ago_mb, size_30d_ago_mb, growth_7d_mb, growth_30d_mb, daily_growth_rate_mb (2 places), growth_pct_30d (1 place), has_sibling_row, has_log_service_file and note (the desktop's note text, null when none); the past sizes, growth, rate and percent are counted back from the server's newest snapshot, and null when the database is not in the snapshot nearest that mark, or none lies within 25h of it, never 0; the rate is over the 30-day span, else the 7-day one. database_name: level objects, the section database (status, message, captured_at, snapshot_is_old, row: that database's row, or status empty when it is not in the latest snapshot) and the section objects (status, message, window_days, growth_from, growth_to, object_count, truncated, days, rows). object_count is the number of tables and indexed views in the database's newest snapshot, counted before the limit, and truncated says that rows leaves some of them out. limit is the object top-N here, 1-20, default 10, and is refused above 20; the indexes level refuses any limit other than the default. Rows are in the desktop's growth order (growth over the window descending with null counted as 0, then reserved_mb descending, then schema_name and table_name) and carry object_name ('schema.table'), schema_name, table_name, reserved_mb, used_mb (1 place), total_rows, index_count, growth_mb (1 place; a table created in the window counts its whole size; null when the database has one snapshot only or the table's size is unknown), growth_pct (1 place), daily_growth_rate_mb (2 places) and cells. days lists each UTC day with a sample, ascending, as yyyy-MM-ddTHH:mm:ss.fffffffZ; cells has one [mb, band] per day, aligned to days: mb is the table's reserved MB at the day's last snapshot (1 place), band an integer 0-7 from log1p(mb) scaled across all the cells from the smallest positive mb (band 0) to the largest (band 7; every cell is band 0 when all the positive cells are equal, or there is only one); with fewer than 20 rows shown (limit below 20, or a window over 30 days (at most 12 objects)) the bands scale over the rows shown; a day without a size there, or with 0 MB, is [null, null]. database_name plus object_name ('schema.table', exactly as a row of the objects level, from the 20 fastest growers; the key is matched ordinal and case-sensitive; only a name that holds a dot or a bracket stands in brackets, as in 'dbo.[a.b]'): level indexes, the section database and the section indexes (status, index_count, truncated, rows) with up to 30 rows ordered by index_id then index_name; rows are database_name, schema_name, table_name, index_name, index_type_desc, index_id, reserved_mb (1 place), total_rows, user_seeks, user_scans, user_lookups, total_reads, user_updates, last_user_access_server_local, and classification (Unused, Write-only or Active). last_user_access_server_local is the monitored server's own clock, not UTC, printed yyyy-MM-ddTHH:mm:ss with no Z, null when none. object_name without database_name, or an object_name not among those objects, is refused. Each section's status is ok, empty or not_collected; the whole answer is not_collected only when every section is gated for the server's engine, and unavailable when nothing was collected for either section. Times are UTC and end in Z except last_user_access_server_local.";

    /// <summary>The database list a default call returns: a response sized to the 32 KB target. A <c>limit</c> other than the default
    /// sets the count instead (#5238), up to <see cref="MaxStorageGrowthDatabaseRows"/>.</summary>
    internal const int MaxStorageGrowthDatabases = 50;

    /// <summary>The most databases a caller may ask the databases level to list (#5238). The web Storage Growth tab asks for it, as the
    /// Database Sizes tab asks for its 500 files, because the desktop grid lists every database.</summary>
    internal const int MaxStorageGrowthDatabaseRows = 500;

    /// <summary>The row count a <c>limit</c> asks the databases level for: the default <c>limit</c> means <see cref="MaxStorageGrowthDatabases"/>,
    /// any other value is the count (the rule database_sizes uses for its 70).</summary>
    internal static int StorageGrowthDatabaseCap(int limit) => limit == DefaultLimit ? MaxStorageGrowthDatabases : limit;

    /// <summary>The fixed ceiling on the index list of one table.</summary>
    internal const int MaxStorageGrowthIndexes = 30;

    /// <summary>The most objects the objects level returns, and the set <c>object_name</c> is resolved against.</summary>
    internal const int MaxStorageGrowthObjects = 20;

    /// <summary>The heatmap's fixed window, the desktop's default.</summary>
    internal const int StorageGrowthWindowDays = 30;

    /// <summary>The longest window the objects level reads: 90 days, as hours.</summary>
    internal const int MaxStorageGrowthHoursBack = 2160;

    /// <summary>The shortest explicit window: 7 days, as hours. hours_back 24 stays the default 30 days.</summary>
    internal const int MinStorageGrowthWindowHours = 168;

    /// <summary>Windows over this many days return fewer objects, so the answer stays inside <see cref="McpResponseBudget.DefaultBytes"/>.</summary>
    internal const int StorageGrowthLongWindowDays = 30;

    /// <summary>The most objects a window over <see cref="StorageGrowthLongWindowDays"/> returns: 12 rows of 90 cells measure under the 32 KB budget at their widest, 20 do not.</summary>
    internal const int MaxStorageGrowthLongWindowObjects = 12;

    /// <summary>
    /// The objects window in days for an hours_back, or null when the view does not take it: 24 (the default) is the
    /// desktop's 30 days; otherwise a whole number of days from 7 to 90.
    /// </summary>
    internal static int? StorageGrowthWindowDaysFor(int hoursBack) =>
        hoursBack == 24 ? StorageGrowthWindowDays
        : hoursBack >= MinStorageGrowthWindowHours && hoursBack <= MaxStorageGrowthHoursBack && hoursBack % 24 == 0 ? hoursBack / 24
        : null;

    /// <summary>The most objects the objects level shows for a window of this many days.</summary>
    internal static int StorageGrowthObjectCap(int windowDays) =>
        windowDays > StorageGrowthLongWindowDays ? MaxStorageGrowthLongWindowObjects : MaxStorageGrowthObjects;

    /// <summary>How many discrete bands the heatmap cells fall into.</summary>
    internal const int StorageGrowthBandCount = 8;

    /// <summary>The database ordering: 30-day growth descending (null last), then 7-day growth the same way, then current size, largest first, then name, so the order is total.</summary>
    internal static List<StorageGrowthDto> OrderStorageGrowthDatabases(IEnumerable<StorageGrowthDto> rows) =>
        rows.OrderBy(r => r.Growth30dMb is null)
            .ThenByDescending(r => r.Growth30dMb ?? 0m)
            .ThenBy(r => r.Growth7dMb is null)
            .ThenByDescending(r => r.Growth7dMb ?? 0m)
            .ThenByDescending(r => r.CurrentSizeMb)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ToList();

    /// <summary>The index ordering: index id, then name.</summary>
    internal static List<IndexUsageDto> OrderStorageGrowthIndexes(IEnumerable<IndexUsageDto> rows) =>
        rows.OrderBy(r => r.IndexId)
            .ThenBy(r => r.IndexName, StringComparer.Ordinal)
            .ToList();

    private static decimal? RoundGrowth(decimal? value, int places) =>
        value is decimal v ? FinOpsWireFigures.Clean(Math.Round(v, places, MidpointRounding.AwayFromZero)) : null;

    /// <summary>One database's row; the note is the desktop's text.</summary>
    internal static object StorageGrowthDatabaseRow(StorageGrowthDto r) => new
    {
        database_name = r.DatabaseName,
        current_size_mb = RoundGrowth(r.CurrentSizeMb, 2),
        size_7d_ago_mb = RoundGrowth(r.Size7dAgoMb, 2),
        size_30d_ago_mb = RoundGrowth(r.Size30dAgoMb, 2),
        growth_7d_mb = RoundGrowth(r.Growth7dMb, 2),
        growth_30d_mb = RoundGrowth(r.Growth30dMb, 2),
        daily_growth_rate_mb = RoundGrowth(r.DailyGrowthRateMb, 2),
        growth_pct_30d = RoundGrowth(r.GrowthPct30d, 1),
        size_7d_ago_note = DarlingFinOpsStorageGrowthReader.NoBaselineNote(7, r.Size7dAgoMb),
        size_30d_ago_note = DarlingFinOpsStorageGrowthReader.NoBaselineNote(30, r.Size30dAgoMb),
        has_sibling_row = r.HasSiblingRow,
        has_log_service_file = r.HasLogServiceFile,
        note = AzureSiblingDatabaseSize.StorageGrowthNote(r.HasLogServiceFile, r.HasSiblingRow),
    };

    /// <summary>The key an object is known by (<see cref="FinOpsHeatmapBuilder.ObjectKey"/>).</summary>
    internal static string StorageGrowthObjectKey(ObjectSizeGrowthDto o) => FinOpsHeatmapBuilder.ObjectKey(o.SchemaName, o.TableName);

    /// <summary>
    /// The objects in the desktop's order (<see cref="FinOpsHeatmapBuilder.RankTopGrowers"/>), cut to <paramref name="limit"/>;
    /// the second value says whether more were left out.
    /// </summary>
    internal static (List<ObjectSizeGrowthDto> Ranked, bool Truncated) RankStorageGrowthObjects(IReadOnlyCollection<ObjectSizeGrowthDto> objects, int limit)
    {
        var byKey = objects.GroupBy(StorageGrowthObjectKey, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.First(), StringComparer.Ordinal);
        var keys = FinOpsHeatmapBuilder.RankTopGrowers(
            objects.Select(o => (StorageGrowthObjectKey(o), (double)(o.Growth30dMb ?? 0m))), objects.Count);
        var distinct = keys.Distinct(StringComparer.Ordinal).ToList();
        return (distinct.Take(limit).Select(k => byKey[k]).ToList(), distinct.Count > limit);
    }

    /// <summary>
    /// The ranked objects' rows with heatmap cells, built the viewer's way. Rows run bottom to top, so the biggest grower is the last matrix row.
    /// A day with no sample keeps its place with empty cells.
    /// </summary>
    internal static (List<string> Days, List<object> Rows) StorageGrowthObjectRows(
        IReadOnlyList<ObjectSizeGrowthDto> ranked, IEnumerable<FinOpsObjectDaySample> samples)
    {
        var keysTopFirst = ranked.Select(StorageGrowthObjectKey).ToList();
        var shown = keysTopFirst.ToHashSet(StringComparer.Ordinal);
        var matrix = FinOpsHeatmapBuilder.WithEveryCalendarDay(
            FinOpsHeatmapBuilder.BuildMatrix(Enumerable.Reverse(keysTopFirst).ToList(), samples.Where(x => shown.Contains(x.ObjectKey))));
        var bands = FinOpsHeatmapBuilder.MatrixLogBands(matrix, StorageGrowthBandCount);
        var days = matrix.Days.Select(McpHelpers.FormatEffectiveStart).ToList();
        var rows = new List<object>();
        for (var i = 0; i < ranked.Count; i++)
        {
            var o = ranked[i];
            var matrixRow = ranked.Count - 1 - i;
            var cells = new List<object?[]>();
            for (var c = 0; c < matrix.Days.Length; c++)
            {
                var mb = matrix.Intensities[matrixRow, c];
                cells.Add(mb > 0 ? [Math.Round((decimal)mb, 1, MidpointRounding.AwayFromZero), bands[matrixRow, c]] : [null, null]);
            }
            rows.Add(new
            {
                object_name = keysTopFirst[i],
                schema_name = o.SchemaName,
                table_name = o.TableName,
                reserved_mb = RoundGrowth(o.CurrentReservedMb, 1),
                used_mb = RoundGrowth(o.CurrentUsedMb, 1),
                total_rows = o.TotalRows,
                index_count = o.IndexCount,
                growth_mb = RoundGrowth(o.Growth30dMb, 1),
                growth_pct = RoundGrowth(o.GrowthPct30d, 1),
                daily_growth_rate_mb = RoundGrowth(o.DailyGrowthRateMb, 2),
                cells,
            });
        }
        return (days, rows);
    }

    /// <summary>One index's row: every field of the read, plus the SQL's classification. The access time is the server's own clock.</summary>
    internal static object StorageGrowthIndexRow(IndexUsageDto r) => new
    {
        database_name = r.DatabaseName,
        schema_name = r.SchemaName,
        table_name = r.TableName,
        index_name = r.IndexName,
        index_type_desc = r.IndexTypeDesc,
        index_id = r.IndexId,
        reserved_mb = RoundGrowth(r.ReservedMb, 1),
        total_rows = r.TotalRows,
        user_seeks = r.UserSeeks,
        user_scans = r.UserScans,
        user_lookups = r.UserLookups,
        total_reads = r.TotalReads,
        user_updates = r.UserUpdates,
        /* The monitored server's own clock, read verbatim: no Z, no shifting. */
        last_user_access_server_local = r.LastUserAccess?.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture),
        classification = r.Classification,
    };

    internal static string BuildStorageGrowthDatabasesPayload(string server, int hoursBack, List<StorageGrowthDto> databases, int rowCap = MaxStorageGrowthDatabases)
    {
        var ordered = OrderStorageGrowthDatabases(databases);
        var first = ordered.FirstOrDefault();
        return JsonSerializer.Serialize(new
        {
            server,
            view = StorageGrowthView,
            level = "databases",
            hours_back = hoursBack,
            databases = new
            {
                status = "ok",
                message = (string?)null,
                captured_at = first?.SnapshotTime is DateTime capturedAt ? McpHelpers.FormatEffectiveStart(capturedAt) : null,
                snapshot_is_old = first?.SnapshotIsOld ?? false,
                database_count = ordered.Count,
                truncated = ordered.Count > rowCap,
                rows = ordered.Take(rowCap).Select(StorageGrowthDatabaseRow).ToList(),
            },
        }, McpHelpers.JsonOptions);
    }

    internal static string BuildStorageGrowthObjectsPayload(
        string server, int hoursBack, object database, IReadOnlyList<ObjectSizeGrowthDto> ranked, int objectCount,
        IEnumerable<FinOpsObjectDaySample> samples, string? objectGate, int windowDays = StorageGrowthWindowDays,
        DateTime? growthFrom = null, DateTime? growthTo = null)
    {
        var (days, rows) = StorageGrowthObjectRows(ranked, samples);
        return JsonSerializer.Serialize(new
        {
            server,
            view = StorageGrowthView,
            level = "objects",
            hours_back = hoursBack,
            database,
            objects = new
            {
                status = SectionStatus(objectGate, ranked.Count),
                message = objectGate == null ? null : NotCollectedMessage(objectGate),
                window_days = windowDays,
                growth_from = McpHelpers.FormatEffectiveStart(growthFrom),
                growth_to = McpHelpers.FormatEffectiveStart(growthTo),
                object_count = objectCount,
                truncated = objectCount > ranked.Count,
                days,
                rows,
            },
        }, McpHelpers.JsonOptions);
    }

    internal static string BuildStorageGrowthIndexesPayload(
        string server, int hoursBack, object database, List<IndexUsageDto> indexes, string? indexGate)
    {
        var ordered = OrderStorageGrowthIndexes(indexes);
        return JsonSerializer.Serialize(new
        {
            server,
            view = StorageGrowthView,
            level = "indexes",
            hours_back = hoursBack,
            database,
            indexes = new
            {
                status = SectionStatus(indexGate, indexes.Count),
                message = indexGate == null ? null : NotCollectedMessage(indexGate),
                /* The snapshot every row came from: one anchor, so one stamp for the section. The read has no time bound,
                   so a database that left collection scope answers with an old snapshot and this says how old. Absent
                   when no row came back. */
                captured_at = indexes.Count == 0 ? null : McpHelpers.FormatEffectiveStart(indexes[0].CollectionTime),
                index_count = ordered.Count,
                truncated = ordered.Count > MaxStorageGrowthIndexes,
                rows = ordered.Take(MaxStorageGrowthIndexes).Select(StorageGrowthIndexRow).ToList(),
            },
        }, McpHelpers.JsonOptions);
    }

    internal static object StorageGrowthDatabaseSection(List<StorageGrowthDto> rows, string databaseName, string? gate)
    {
        var row = rows.FirstOrDefault(r => string.Equals(r.DatabaseName, databaseName, StringComparison.Ordinal));
        return new
        {
            status = SectionStatus(gate, row == null ? 0 : 1),
            message = gate == null ? null : NotCollectedMessage(gate),
            captured_at = row?.SnapshotTime is DateTime capturedAt ? McpHelpers.FormatEffectiveStart(capturedAt) : null,
            snapshot_is_old = row?.SnapshotIsOld ?? false,
            row = row == null ? null : StorageGrowthDatabaseRow(row),
        };
    }

    /// <summary>
    /// The span storage_growth reads, noted on the <see cref="ReadScope"/> for its slow-read row (#5814): its window is not
    /// <c>hours_back</c>. The databases level compares snapshots nearest 7 and <see cref="StorageGrowthWindowDays"/> days back, the objects and
    /// indexes levels read <paramref name="windowDays"/>.
    /// </summary>
    internal static void NoteStorageGrowthWindow(string? databaseName, int windowDays, DateTime nowUtc) =>
        ReadScope.NoteWindow(nowUtc.AddDays(-(databaseName == null ? StorageGrowthWindowDays : windowDays)), nowUtc);

    internal static async Task<string> ReadStorageGrowthAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, int limit,
        string? databaseName, string? objectName, CancellationToken ct, ILogger? logger = null)
    {
        if (StorageGrowthWindowDaysFor(hoursBack) is not int windowDays)
            return McpHelpers.Refusal("hours_back",
                $"Invalid hours_back value '{hoursBack}': view {StorageGrowthView} takes 24 (the default, a {StorageGrowthWindowDays}-day window) or a whole number of days from 7 to 90, as {MinStorageGrowthWindowHours} to {MaxStorageGrowthHoursBack} hours.");
        if (databaseName == null && objectName != null)
            return McpHelpers.Refusal("object_name", $"object_name needs database_name: {objectName} is a table in one database. Pass database_name too, or omit object_name.");
        var objectsLevel = databaseName != null && objectName == null;
        if (objectsLevel && limit > MaxStorageGrowthObjects)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}': the objects level of view {StorageGrowthView} returns at most {MaxStorageGrowthObjects} objects.");
        if (databaseName != null && !objectsLevel && limit != DefaultLimit)
            return McpHelpers.Refusal("limit",
                $"limit applies only to the databases and objects levels of view {StorageGrowthView}; omit it for the indexes level (database_name with object_name).");

        var now = DateTime.UtcNow;
        NoteStorageGrowthWindow(databaseName, windowDays, now);
        var timeout = McpCommandDeadlines.ReadSeconds;
        var databases = await DarlingFinOpsStorageGrowthReader.GetStorageGrowthAsync(postgres, resolved.ServerId, timeout, ct);
        var dbGate = databases.Count == 0 ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_size_stats", ct) : null;

        if (databaseName == null)
        {
            if (dbGate != null) return dbGate;
            if (IsBareEmpty([databases.Count], [dbGate]))
                return McpHelpers.Status("unavailable", "No database size snapshot was found for this server, so there is no storage growth to show. Check get_collection_health for the database_size_stats collector.");
            return BuildStorageGrowthDatabasesPayload(resolved.DisplayName, hoursBack, databases, StorageGrowthDatabaseCap(limit));
        }

        var windowStart = DateTime.SpecifyKind(now.AddDays(-windowDays), DateTimeKind.Unspecified);
        /* Always the desktop's 20: the summary read and RankTopGrowers agree except when growth is null, which happens in two cases:
           the database has a single snapshot (every row is null and the order is by size), or a table's current size is unknown (the SQL sorts that row last,
           the desktop's order counts it as 0); the re-rank keeps the desktop's order in both.
           limit and object_name are applied to that re-ranked set. */
        var topN = MaxStorageGrowthObjects;
        var heatmap = await DarlingFinOpsStorageGrowthReader.GetObjectGrowthHeatmapDataAsync(
            postgres, resolved.ServerId, databaseName, windowStart, windowDays, topN, timeout, ct);
        var (objects, samples) = heatmap;
        var objectGate = objects.Count == 0 ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "index_object_stats", ct) : null;

        if (dbGate != null && objectGate != null) return dbGate;
        if (IsBareEmpty([databases.Count, objects.Count], [dbGate, objectGate]))
            return McpHelpers.Status("unavailable", $"No database size snapshot was found for this server, and no object sizes for {databaseName} in the last {windowDays} days, so there is no storage growth to show. Check get_collection_health for the database_size_stats and index_object_stats collectors.");

        if (!objectsLevel && objectGate != null) return objectGate;

        var (ranked, _) = RankStorageGrowthObjects(objects, MaxStorageGrowthObjects);
        var database = StorageGrowthDatabaseSection(databases, databaseName, dbGate);

        if (objectsLevel)
        {
            return BuildStorageGrowthObjectsPayload(resolved.DisplayName, hoursBack, database, ranked.Take(Math.Min(limit, StorageGrowthObjectCap(windowDays))).ToList(), heatmap.ObjectCount, samples, objectGate, windowDays, heatmap.GrowthFrom, heatmap.GrowthTo);
        }

        var match = ranked.FirstOrDefault(o => string.Equals(StorageGrowthObjectKey(o), objectName, StringComparison.Ordinal));
        if (match == null)
            return McpHelpers.Refusal("object_name",
                $"object_name '{objectName}' is not among the {MaxStorageGrowthObjects} fastest-growing objects of database '{databaseName}'. Read the objects level (database_name only) and pass an object_name from its rows.");

        var indexes = await DarlingFinOpsStorageGrowthReader.GetObjectIndexDetailAsync(
            postgres, resolved.ServerId, databaseName, match.SchemaName, match.TableName, timeout, ct);
        var indexGate = indexes.Count == 0 ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "index_object_stats", ct) : null;
        /* The role only explains the counters, so its failure never costs the rows (#13879). */
        var secondary = await ExplainingRead.OrElseAsync(
            token => DarlingReadableSecondaryDatabases.ReadAsync(postgres, resolved.ServerId, indexes.Select(i => ((string?)i.DatabaseName, i.CollectionTime)), timeout, token),
            SecondaryCopies.NotKnown,
            ex => logger?.LogWarning(ex, "The readable-secondary role could not be read, so {Tool} answers that it is not known.", "get_finops storage_growth"), ct);
        return McpHelpers.WithReadableSecondaryNote(
            BuildStorageGrowthIndexesPayload(resolved.DisplayName, hoursBack, database, indexes, indexGate),
            secondary.NoteFor(indexes.Select(i => i.DatabaseName)));
    }
}
