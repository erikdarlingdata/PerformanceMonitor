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
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>What one Query Store archive file holds for one server, database and UTC day (#12953): the columns the object usage plan and
/// span aggregate. The day is the interval start's, or the collection time's for a row without one.</summary>
internal sealed record ArchiveDayRow(
    int ServerId, string? Database, DateTime Day, long Rows, long? NewestId, BigInteger? Executions,
    DateTime OldestCollected, DateTime NewestCollected, long NoStartRows, DateTime OldestStart);

/// <summary>The day rows of every listed Query Store archive file (#12953), and the SQL that reads them beside the hot table.</summary>
internal sealed class ArchiveDayRows(IReadOnlyList<(ArchiveFileStamp File, IReadOnlyList<ArchiveDayRow> Rows)> files)
{
    private const string DayKey = "COALESCE(interval_start_time_utc, collection_time)";

    /// <summary>The aggregates of one group of raw rows, in the column order of <see cref="SourceSql"/>.</summary>
    internal const string Aggregates = "count(*) AS row_count, max(collection_id) AS max_collection_id, sum(execution_count) AS exec_sum,"
        + " min(collection_time) AS min_ct, max(collection_time) AS max_ct, count(*) FILTER (WHERE interval_start_time_utc IS NULL) AS null_starts,"
        + " min(" + DayKey + ") AS min_start";

    /// <summary>
    /// The files that hold a row of the server on a day from the window start's on, collected inside the window's bounds, leaving out
    /// <paramref name="summedDays"/>. Whole files, so the caller's statement keeps its own filters.
    /// </summary>
    internal List<ArchiveFileStamp> FilesHolding(int serverId, DateTime windowStartUtc, DateTime? throughUtc, IReadOnlyCollection<DateOnly> summedDays)
    {
        var summed = summedDays.ToHashSet();
        var start = DuckDbInitializer.CutToMicrosecond(windowStartUtc);
        return files
            .Where(f => f.Rows.Any(r => InReach(r, serverId, null, start, throughUtc) && !summed.Contains(DateOnly.FromDateTime(r.Day))))
            .Select(f => f.File)
            .ToList();
    }

    /// <summary>
    /// The window's rows as groups (day, row_count, max_collection_id, exec_sum, min_ct, max_ct, null_starts, min_start), more than one per day:
    /// the hot table read live, the kept rows of each day that lies whole inside the bounds, and the other days (the window start's own)
    /// read from the files that hold them. $1 is the server, <paramref name="startParameter"/> the window start and
    /// <paramref name="databaseParameter"/> the name in <paramref name="database"/>.
    /// </summary>
    internal string SourceSql(
        int serverId, DateTime windowStartUtc, string startParameter, DateTime? throughUtc = null, string? database = null, string? databaseParameter = null)
    {
        var start = DuckDbInitializer.CutToMicrosecond(windowStartUtc);
        var reached = files
            .SelectMany(f => f.Rows.Where(r => InReach(r, serverId, database, start, throughUtc)).Select(r => (f.File, Row: r)))
            .ToList();
        var cutDays = reached
            .Where(x => x.Row.Day < start || x.Row.OldestCollected < start.AddDays(-1) || x.Row.NewestCollected > throughUtc)
            .Select(x => x.Row.Day)
            .ToHashSet();

        var select = "SELECT CAST(" + DayKey + " AS DATE) AS day, " + Aggregates;
        var where = " WHERE server_id = $1"
            + (databaseParameter is null ? string.Empty : " AND database_name = " + databaseParameter)
            + " AND " + DayKey + " >= " + startParameter
            + " AND collection_time >= " + startParameter + " - INTERVAL '1 day'"
            + (throughUtc is { } through ? " AND collection_time <= TIMESTAMP " + Quoted(through) : string.Empty);
        var sql = select + " FROM query_store_stats" + where + " GROUP BY 1";
        if (cutDays.Count > 0)
        {
            var holding = reached.Where(x => cutDays.Contains(x.Row.Day)).Select(x => x.File).Distinct().ToList();
            sql += " UNION ALL " + select + " FROM " + FilesSql(holding) + where
                + " AND CAST(" + DayKey + " AS DATE) IN (" + string.Join(", ", cutDays.Order().Select(d => "DATE " + QuotedDay(d))) + ") GROUP BY 1";
        }

        var kept = reached.Where(x => !cutDays.Contains(x.Row.Day)).GroupBy(x => x.Row.Day, x => x.Row).OrderBy(g => g.Key).Select(KeptDaySql).ToList();
        if (kept.Count > 0)
        {
            sql += " UNION ALL SELECT CAST(day AS DATE), CAST(row_count AS BIGINT), CAST(max_collection_id AS BIGINT), CAST(exec_sum AS HUGEINT),"
                + " CAST(min_ct AS TIMESTAMP), CAST(max_ct AS TIMESTAMP), CAST(null_starts AS BIGINT), CAST(min_start AS TIMESTAMP)"
                + " FROM (VALUES " + string.Join(", ", kept)
                + ") AS kept(day, row_count, max_collection_id, exec_sum, min_ct, max_ct, null_starts, min_start)";
        }

        return "(" + sql + ")";
    }

    /// <summary>The archive files alone. The empty hot arm gives a file from before a column was added that column, as the view does.</summary>
    internal static string FilesSql(IReadOnlyList<ArchiveFileStamp> files, string options = "") =>
        "(SELECT * FROM query_store_stats WHERE false UNION ALL BY NAME SELECT * FROM read_parquet("
        + DuckDbInitializer.ParquetSourceSql(files.Select(f => f.Path).ToList()) + ", union_by_name=true" + options + "))";

    private static bool InReach(ArchiveDayRow row, int serverId, string? database, DateTime start, DateTime? throughUtc) =>
        row.ServerId == serverId
        && (database is null || string.Equals(row.Database, database, StringComparison.Ordinal))
        && row.Day >= start.Date
        && row.NewestCollected >= start.AddDays(-1)
        && !(row.OldestCollected > throughUtc);

    private static string KeptDaySql(IGrouping<DateTime, ArchiveDayRow> day)
    {
        var executions = day.Where(r => r.Executions is not null).Select(r => r.Executions!.Value).ToList();
        return string.Create(
            CultureInfo.InvariantCulture,
            $"({QuotedDay(day.Key)}, {day.Sum(r => r.Rows)}, {day.Max(r => r.NewestId)?.ToString(CultureInfo.InvariantCulture) ?? "NULL"}, {(executions.Count == 0 ? "NULL" : "'" + executions.Aggregate(BigInteger.Add).ToString(CultureInfo.InvariantCulture) + "'")}, {Quoted(day.Min(r => r.OldestCollected))}, {Quoted(day.Max(r => r.NewestCollected))}, {day.Sum(r => r.NoStartRows)}, {Quoted(day.Min(r => r.OldestStart))})");
    }

    private static string QuotedDay(DateTime day) => "'" + day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'";

    private static string Quoted(DateTime at) => "'" + at.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";
}

public partial class DuckDbInitializer
{
    private const string DayRowsTable = "query_store_stats";

    /// <summary>The most day rows kept in memory, about 15 MB (#12953). A store with more keeps none, and its reads use the archive view.</summary>
    internal const int MaxArchiveDayRows = 100_000;

    /// <summary>The kept rows per archive file. The dictionary is replaced, never changed, so a reader needs no lock of its own.</summary>
    private volatile Dictionary<ArchiveFileStamp, IReadOnlyList<ArchiveDayRow>> _archiveDayRows = [];

    private readonly SemaphoreSlim _archiveDayRowsFill = new(1, 1);
    private bool _archiveDayRowsOverLimit;

    /// <summary>
    /// The kept day rows of the Query Store archive as it is listed now, or null when a listed file has none yet, the view leaves a file out
    /// (#12596) or removes copies, or the folder cannot be listed: the caller reads the view (#12953). It reads no archive file.
    /// Call it with the read lock held, so no archive pass changes the files before the caller's statement ends.
    /// </summary>
    internal ArchiveDayRows? ArchiveDayRowsNow()
    {
        if (ListDayRowFiles() is not { } listed)
        {
            return null;
        }

        var kept = _archiveDayRows;
        var files = new List<(ArchiveFileStamp, IReadOnlyList<ArchiveDayRow>)>(listed.Count);
        foreach (var file in listed)
        {
            if (!kept.TryGetValue(file, out var rows))
            {
                return null;
            }

            files.Add((file, rows));
        }

        return new ArchiveDayRows(files);
    }

    private List<ArchiveFileStamp>? ListDayRowFiles()
    {
        try
        {
            return ArchiveViewDedups(DayRowsTable) || !ArchiveViewReads(DayRowsTable, ArchiveParquetGlobs(DayRowsTable))
                ? null
                : (ArchiveListingForTests ?? ArchiveParquetFiles)(DayRowsTable);
        }
        catch (Exception ex) when (ex is System.IO.IOException or UnauthorizedAccessException)
        {
            AppLogger.Warn("ArchiveDayRows", $"Could not list the {DayRowsTable} archive ({ex.GetType().Name}: {ex.Message}); reading the archive view instead");
            return null;
        }
    }

    /// <summary>
    /// Reads the day rows of the Query Store archive files that have none kept, all in one statement, and drops those of files no longer
    /// listed (#12953). It runs with the archive read warm, never in a person's call. It holds no lock on entry, then takes a limiter slot,
    /// then the read lock, as <see cref="GetArchiveSpanAsync"/> does. A failed read is logged and leaves the reads on the archive view.
    /// Returns the number of files read.
    /// </summary>
    internal async Task<int> WarmArchiveDayRowsAsync(CancellationToken cancellationToken, ArchiveReadLimiter? limiter = null, int maxRows = MaxArchiveDayRows)
    {
        await _archiveDayRowsFill.WaitAsync(cancellationToken);
        try
        {
            if (_archiveDayRowsOverLimit || ListDayRowFiles() is not { } listed)
            {
                return 0;
            }

            if (listed.All(_archiveDayRows.ContainsKey))
            {
                _archiveDayRows = listed.ToDictionary(f => f, f => _archiveDayRows[f]);
                return 0;
            }

            using var slot = await (limiter ?? ArchiveReadLimiter.Shared).EnterAsync(cancellationToken);
            using var connection = await OpenSpanConnectionAsync(cancellationToken);
            /* Listed again under the read lock: an archive pass can have changed the files during the waits. */
            listed = ListDayRowFiles() ?? [];
            var kept = listed.Where(_archiveDayRows.ContainsKey).ToDictionary(f => f, f => _archiveDayRows[f]);
            var added = listed.Where(f => !kept.ContainsKey(f)).ToList();
            if (added.Count > 0)
            {
                var read = await ReadArchiveDayRowsAsync(connection, added, maxRows - kept.Values.Sum(r => r.Count), cancellationToken);
                if (read is null)
                {
                    _archiveDayRowsOverLimit = true;
                    _archiveDayRows = [];
                    AppLogger.Warn("ArchiveDayRows", $"The {DayRowsTable} archive has more than {maxRows} rows per file, server, database and day; get_object_usage reads the whole archive until the next start");
                    return 0;
                }

                foreach (var file in added)
                {
                    kept[file] = read[file.Name];
                }
            }

            _archiveDayRows = kept;
            return added.Count;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("ArchiveDayRows", $"Could not read the day rows of the {DayRowsTable} archive ({ex.GetType().Name}: {ex.Message}); get_object_usage reads the archive view");
            return 0;
        }
        finally
        {
            _archiveDayRowsFill.Release();
        }
    }

    /// <summary>The day rows of <paramref name="files"/> by file name, or null when there are more than <paramref name="room"/>.</summary>
    private static async Task<Dictionary<string, List<ArchiveDayRow>>?> ReadArchiveDayRowsAsync(
        LockedConnection connection, List<ArchiveFileStamp> files, int room, CancellationToken cancellationToken)
    {
        var rows = files.ToDictionary(f => f.Name, _ => new List<ArchiveDayRow>(), StringComparer.OrdinalIgnoreCase);
        var databases = new Dictionary<string, string>(StringComparer.Ordinal);
        using var command = connection.CreateCommand();
        /* A row with no time is outside every window. The sum is read as text: it is wider than a long. */
        command.CommandText = "SELECT filename, server_id, database_name, CAST(day AS TIMESTAMP), row_count, max_collection_id, CAST(exec_sum AS VARCHAR), min_ct, max_ct, null_starts, min_start"
            + " FROM (SELECT filename, server_id, database_name, CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) AS day, " + ArchiveDayRows.Aggregates
            + " FROM " + ArchiveDayRows.FilesSql(files, ", filename=true")
            + " WHERE server_id IS NOT NULL AND collection_time IS NOT NULL GROUP BY ALL)"
            + " LIMIT " + (room + 1).ToString(CultureInfo.InvariantCulture);
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        while (await reader.ReadAsync(cancellationToken))
        {
            if (++count > room)
            {
                return null;
            }

            string? database = null;
            if (!reader.IsDBNull(2))
            {
                database = reader.GetString(2);
                if (!databases.TryAdd(database, database))
                {
                    database = databases[database];
                }
            }

            rows[System.IO.Path.GetFileName(reader.GetString(0).Replace("\\", "/"))].Add(new ArchiveDayRow(
                reader.GetInt32(1),
                database,
                reader.GetDateTime(3),
                reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetInt64(5),
                reader.IsDBNull(6) ? null : BigInteger.Parse(reader.GetString(6), CultureInfo.InvariantCulture),
                reader.GetDateTime(7),
                reader.GetDateTime(8),
                reader.GetInt64(9),
                reader.GetDateTime(10)));
        }

        return rows;
    }
}
