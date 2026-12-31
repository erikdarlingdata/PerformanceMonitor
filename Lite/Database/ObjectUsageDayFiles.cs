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
using System.IO;
using System.Linq;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using DuckDB.NET.Data;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// The Parquet files that hold the day sums of object usage (#14293): one file per server and closed UTC day, and per month the statement
/// texts the days name by hash. A day file's name carries the fingerprint of the rows it was built from, so the name is the validity check.
/// The caller decides which days are due and what may go. No method takes a lock: each names the one its caller holds.
/// </summary>
internal static class ObjectUsageDayFiles
{
    /// <summary>The archive subfolder. The archive views, compaction, retention and import list the top level only, so none sees these files.</summary>
    internal const string DirectoryName = "object_usage_days";

    internal const string TempSuffix = ".tmp";

    private const string FormatVersion = "v1";
    private const string TextsMark = "texts";
    private const string SumsExtension = "parquet";
    private const string MarkerExtension = "raw";
    private const int HexChars = 16;

    /// <summary>What makes two snapshots the same interval.</summary>
    internal const string IntervalKey = "database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role";

    private static readonly Lazy<string> TokenOfThisEngine = new(ReadToken, LazyThreadSafetyMode.PublicationOnly);

    private static long s_lastStamp;

    /// <summary>A day's file. <see cref="IsMarker"/>: the day is read from its rows, and is not due.</summary>
    internal sealed record DayFile(DateOnly Day, string Fingerprint, string Stamp, bool IsMarker, string Path);

    /// <summary>A file of texts. <see cref="Month"/> is the first day of its month.</summary>
    internal sealed record TextFile(DateOnly Month, string Stamp, string Path);

    /// <summary>One server's current files: the newest per day and fingerprint, and every text file.</summary>
    internal sealed record Listing(IReadOnlyDictionary<(DateOnly Day, string Fingerprint), DayFile> Days, IReadOnlyList<TextFile> Texts);

    /// <summary>One day being written: the two final paths and their temps.</summary>
    internal sealed class DayWrite(int serverId, DateOnly day, string folder, string dayPath, string textsPath)
    {
        internal int ServerId { get; } = serverId;
        internal DateOnly Day { get; } = day;
        internal string Folder { get; } = folder;
        internal string DayPath { get; } = dayPath;
        internal string TextsPath { get; } = textsPath;
        internal string DayTempPath => DayPath + TempSuffix;
        internal string TextsTempPath => TextsPath + TempSuffix;

        /// <summary>True once <see cref="CopyNewTexts"/> wrote a text the month lacks. False: the day needs no text file.</summary>
        internal bool HasNewTexts { get; set; }
    }

    /// <summary>The format and hash generation in every name. The rows and the files are merged by DuckDB's <c>hash()</c>, which can change
    /// with the engine, so a file of another token is never read. Needs no lock.</summary>
    internal static string Token => TokenOfThisEngine.Value;

    /// <summary>The fingerprint of a day's rows, from the aggregates the fingerprint queries return. Needs no lock.</summary>
    internal static string Fingerprint(DateOnly day, long rowCount, long? maxCollectionId, BigInteger? executionSum, DateTime minCollectionTime, DateTime maxCollectionTime)
    {
        var text = string.Create(CultureInfo.InvariantCulture,
            $"{day:yyyyMMdd}|{rowCount}|{maxCollectionId}|{executionSum}|{minCollectionTime.Ticks}|{maxCollectionTime.Ticks}");
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)))[..HexChars];
    }

    /// <summary>The first day of the month whose text files hold <paramref name="day"/>'s texts. Needs no lock.</summary>
    internal static DateOnly MonthOf(DateOnly day) => new(day.Year, day.Month, 1);

    /// <summary>The folder of one server's files. Needs no lock.</summary>
    internal static string FolderFor(string archivePath, int serverId) =>
        Path.Combine(archivePath, DirectoryName, serverId.ToString(CultureInfo.InvariantCulture));

    /// <summary>The servers that have a folder, whether or not they are still registered. Needs no lock.</summary>
    internal static IReadOnlyList<int> ServersWithFolder(string archivePath)
    {
        var root = Path.Combine(archivePath, DirectoryName);
        var servers = new List<int>();
        if (Directory.Exists(root))
        {
            foreach (var folder in Directory.EnumerateDirectories(root))
            {
                if (int.TryParse(Path.GetFileName(folder), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var serverId))
                {
                    servers.Add(serverId);
                }
            }
        }

        return servers;
    }

    /// <summary>The server's files of this engine's <see cref="Token"/>. Of two for one day and fingerprint the newer stamp wins. Needs no lock.</summary>
    internal static Listing ListServer(string archivePath, int serverId)
    {
        var days = new Dictionary<(DateOnly Day, string Fingerprint), DayFile>();
        var texts = new List<TextFile>();
        var folder = FolderFor(archivePath, serverId);
        string[] paths;
        try
        {
            paths = Directory.GetFiles(folder);
        }
        catch (DirectoryNotFoundException)
        {
            /* No day is built yet, or the sweep removed the empty folder. */
            return new Listing(days, texts);
        }

        foreach (var path in paths)
        {
            if (ParseDay(path) is { } day && day.Token == Token)
            {
                var key = (day.File.Day, day.File.Fingerprint);
                if (!days.TryGetValue(key, out var other) || string.CompareOrdinal(day.File.Stamp, other.Stamp) > 0)
                {
                    days[key] = day.File;
                }
            }
            else if (ParseTexts(path) is { } text && text.Token == Token)
            {
                texts.Add(text.File);
            }
        }

        return new Listing(days, texts);
    }

    /// <summary>Starts a day: creates the server's folder and picks paths no file has had. Writes no file and needs no lock.</summary>
    internal static DayWrite Begin(string archivePath, int serverId, DateOnly day, string fingerprint)
    {
        var folder = FolderFor(archivePath, serverId);
        Directory.CreateDirectory(folder);
        var stamp = NextStamp();
        return new DayWrite(serverId, day, folder,
            Path.Combine(folder, DayName(day, fingerprint, stamp, SumsExtension)),
            Path.Combine(folder, string.Create(CultureInfo.InvariantCulture, $"{day:yyyyMM}.{TextsMark}.{stamp}.{Token}.{SumsExtension}")));
    }

    /// <summary>
    /// Copies the day's texts that no text file of its month holds to a temp file, and leaves none when there are none. A damaged text file
    /// of the month makes it throw: <see cref="DeleteUnreadable"/> removes it. The caller holds the store's read lock over
    /// <paramref name="connection"/>, and calls <see cref="Discard"/> when this throws.
    /// </summary>
    /// <param name="connection">The connection that can read <paramref name="relation"/>.</param>
    /// <param name="relation">The Query Store rows: a relation name or a query in parentheses, with no parameters.</param>
    /// <param name="write">The day from <see cref="Begin"/>.</param>
    internal static void CopyNewTexts(DuckDBConnection connection, string relation, DayWrite write)
    {
        var month = MonthOf(write.Day);
        var held = Directory.EnumerateFiles(write.Folder)
            .Select(ParseTexts)
            .Where(t => t is { } text && text.Token == Token && text.File.Month == month)
            .Select(t => t!.Value.File.Path)
            .ToList();
        Execute(connection, CopyTextsSql(relation, write.ServerId, write.Day, held, write.TextsTempPath));
        write.HasNewTexts = Convert.ToInt64(Scalar(connection, $"SELECT count(*) FROM read_parquet({SqlPath(write.TextsTempPath)})"), CultureInfo.InvariantCulture) > 0;
        if (!write.HasNewTexts)
        {
            File.Delete(write.TextsTempPath);
        }
    }

    /// <summary>Copies the day's statement and module sums to a temp file. The caller holds the store's read lock over
    /// <paramref name="connection"/>, and calls <see cref="Discard"/> when this throws. The parameters are those of <see cref="CopyNewTexts"/>.</summary>
    internal static void CopyDay(DuckDBConnection connection, string relation, DayWrite write) =>
        Execute(connection, CopyDaySql(relation, write.ServerId, write.Day, write.DayTempPath));

    /// <summary>
    /// Flushes the temps to disk and moves them to their names, the texts first, so no listed day names a text that is not there. Deletes
    /// the temps and throws when a step fails. The caller holds no lock and has checked that the day's fingerprint did not change.
    /// </summary>
    internal static void Commit(DayWrite write, ILogger? logger)
    {
        try
        {
            /* A rename can survive a power loss that the file's data does not. */
            if (write.HasNewTexts)
            {
                FlushToDisk(write.TextsTempPath);
            }

            FlushToDisk(write.DayTempPath);
            MoveTexts(write);
            MoveDay(write);
        }
        catch
        {
            Discard(write, logger);
            throw;
        }
    }

    /// <summary>The first move of <see cref="Commit"/>. Needs no lock.</summary>
    internal static void MoveTexts(DayWrite write)
    {
        if (write.HasNewTexts)
        {
            File.Move(write.TextsTempPath, write.TextsPath, overwrite: false);
        }
    }

    /// <summary>The second move of <see cref="Commit"/>: the day is listed from here on. Needs no lock.</summary>
    internal static void MoveDay(DayWrite write) => File.Move(write.DayTempPath, write.DayPath, overwrite: false);

    /// <summary>Deletes the day's temps. Needs no lock.</summary>
    internal static void Discard(DayWrite write, ILogger? logger)
    {
        TryDelete(write.TextsTempPath, logger);
        TryDelete(write.DayTempPath, logger);
    }

    /// <summary>Writes the empty marker that says to read the day with this fingerprint from its rows. Needs no lock.</summary>
    internal static void WriteMarker(string archivePath, int serverId, DateOnly day, string fingerprint)
    {
        var folder = FolderFor(archivePath, serverId);
        Directory.CreateDirectory(folder);
        using var marker = new FileStream(Path.Combine(folder, DayName(day, fingerprint, NextStamp(), MarkerExtension)), FileMode.CreateNew);
    }

    /// <summary>Deletes every server's temp files, which only a stopped process leaves. The caller has no day between <see cref="Begin"/> and
    /// <see cref="Commit"/>, and needs no lock. Returns how many went.</summary>
    internal static int DeleteTemps(string archivePath, ILogger? logger) =>
        ServersWithFolder(archivePath).Sum(serverId => DeleteWhere(
            FolderFor(archivePath, serverId), path => path.EndsWith(TempSuffix, StringComparison.OrdinalIgnoreCase), logger));

    /// <summary>
    /// Deletes the server's files the caller lets go, and those <see cref="ListServer"/> never returns: another token's, and the older of two for
    /// one day and fingerprint. Removes the folder when it is empty. A file a reader has open stays for the next sweep. The caller has no
    /// write in progress and needs no lock. Returns how many files went.
    /// </summary>
    /// <param name="archivePath">The archive folder.</param>
    /// <param name="serverId">The server.</param>
    /// <param name="dayMayGo">Asked for each current day file and marker.</param>
    /// <param name="textsMayGo">Asked with the first day of the month of each current text file.</param>
    /// <param name="logger">Gets a warning for each file that could not be deleted.</param>
    internal static int Sweep(string archivePath, int serverId, Func<DayFile, bool> dayMayGo, Func<DateOnly, bool> textsMayGo, ILogger? logger)
    {
        var folder = FolderFor(archivePath, serverId);
        if (!Directory.Exists(folder))
        {
            return 0;
        }

        var current = ListServer(archivePath, serverId);
        var deleted = DeleteWhere(folder, path =>
        {
            if (ParseDay(path) is { } day)
            {
                return !current.Days.TryGetValue((day.File.Day, day.File.Fingerprint), out var newest) || newest != day.File || dayMayGo(day.File);
            }

            return ParseTexts(path) is { } text && (text.Token != Token || textsMayGo(text.File.Month));
        }, logger);

        try
        {
            if (!Directory.EnumerateFileSystemEntries(folder).Any())
            {
                Directory.Delete(folder);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger?.LogWarning(ex, "Could not remove the empty folder {Folder}; the next pass retries", folder);
        }

        return deleted;
    }

    /// <summary>
    /// Reads every value of each file alone and deletes the files that cannot be read, so the next pass builds them again. A file that is
    /// gone is skipped. Cancelled, it throws and deletes nothing. The caller holds no lock: the read has its own connection. Returns how many went.
    /// </summary>
    internal static int DeleteUnreadable(IEnumerable<string> paths, ILogger? logger, CancellationToken cancellationToken)
    {
        var unreadable = new List<string>();
        using (var connection = new DuckDBConnection("DataSource=:memory:"))
        {
            connection.Open();
            Execute(connection, "SET threads = 1");
            foreach (var path in paths.Where(File.Exists))
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    using var command = connection.CreateCommand();
                    /* A count is answered from the footer. The hash of the whole row makes DuckDB decode every page. */
                    command.CommandText = $"SELECT max(hash(f)) FROM read_parquet({SqlPath(path)}) AS f";
                    using var cancel = cancellationToken.Register(command.Cancel);
                    command.ExecuteScalar();
                }
                catch (DuckDBException ex) when (ex.ErrorType == DuckDBErrorType.OutOfMemory)
                {
                    /* Says nothing about the file. */
                    logger?.LogWarning(ex, "Could not check the object usage file {File} for lack of memory; it stays", path);
                }
                catch (Exception ex) when (ex is DuckDBException or IOException or UnauthorizedAccessException)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    logger?.LogWarning(ex, "Could not read the object usage file {File}; the next pass builds its day again", path);
                    unreadable.Add(path);
                }
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        return unreadable.Count(path => TryDelete(path, logger));
    }

    /// <summary>Deletes the server's day files of a month, for a day that names a text no file holds: the next builds write the text again.
    /// The caller holds no lock. Returns how many went.</summary>
    internal static int DeleteDaysOfMonth(string archivePath, int serverId, DateOnly month, ILogger? logger)
    {
        var folder = FolderFor(archivePath, serverId);
        return Directory.Exists(folder)
            ? DeleteWhere(folder, path => ParseDay(path) is { } day && !day.File.IsMarker && MonthOf(day.File.Day) == MonthOf(month), logger)
            : 0;
    }

    /// <summary>
    /// Deletes the server's day files of each month in which a day names a text that no text file of the month holds: the next builds write it
    /// again. Cancelled, it throws and deletes nothing. The caller holds no lock: the read has its own connection. Returns how many went.
    /// </summary>
    internal static int DeleteDaysOfMonthsMissingTexts(
        string archivePath, int serverId, IEnumerable<DateOnly> months, ILogger? logger, CancellationToken cancellationToken)
    {
        /* The days are listed first: a day's texts are in place before the day, so the second listing has the texts of every day here. */
        var days = ListServer(archivePath, serverId).Days.Values.Where(d => !d.IsMarker).ToLookup(d => MonthOf(d.Day), d => d.Path);
        var texts = ListServer(archivePath, serverId).Texts.ToLookup(t => t.Month, t => t.Path);
        var missing = new List<DateOnly>();
        using (var connection = new DuckDBConnection("DataSource=:memory:"))
        {
            connection.Open();
            Execute(connection, "SET threads = 1");
            foreach (var month in months.Distinct().Where(m => days[m].Any()))
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    using var command = connection.CreateCommand();
                    command.CommandText = $@"
SELECT count(*) FROM {RowsOf(days[month])} AS d
WHERE d.has_text
AND   NOT EXISTS (SELECT 1 FROM {TextsOf([.. texts[month]])} AS t WHERE t.text_hash = d.text_hash)";
                    using var cancel = cancellationToken.Register(command.Cancel);
                    if (Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture) > 0)
                    {
                        missing.Add(month);
                    }
                }
                catch (DuckDBException ex)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    logger?.LogWarning(ex, "Could not check the object usage texts of {Month:yyyy-MM} for server {ServerId}", month, serverId);
                }
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        return missing.Sum(month => DeleteDaysOfMonth(archivePath, serverId, month, logger));
    }

    /// <summary>The relation over one or more files of one kind.</summary>
    internal static string RowsOf(IEnumerable<string> paths) => $"read_parquet([{string.Join(", ", paths.Select(SqlPath))}])";

    /// <summary>The relation over text files. With none it is empty and has the same columns.</summary>
    internal static string TextsOf(IReadOnlyCollection<string> paths) => paths.Count == 0
        ? "(SELECT CAST(NULL AS UBIGINT) AS text_hash, CAST(NULL AS VARCHAR) AS query_text WHERE false)"
        : RowsOf(paths);

    private static string CopyTextsSql(string relation, int serverId, DateOnly day, List<string> heldPaths, string targetPath)
    {
        var held = heldPaths.Count == 0
            ? ""
            : $@"
    AND   NOT EXISTS (SELECT 1 FROM {RowsOf(heldPaths)} AS h WHERE h.text_hash = hash(r.query_text))";
        return $@"
COPY
(
    SELECT hash(r.query_text) AS text_hash, any_value(r.query_text) AS query_text
    {DayRows(relation, serverId, day)}
    AND   r.query_text IS NOT NULL{held}
    GROUP BY hash(r.query_text)
) TO {SqlPath(targetPath)} ({ParquetCompaction.ArchiveCopyOptions})";
    }

    /* An interval counts for the newest text it was stored with: arg_max skips a NULL hash (#14155). A text all of whose intervals have a
       newer one keeps a row with no executions, because the reads still search it. */
    private static string CopyDaySql(string relation, int serverId, DateOnly day, string targetPath)
    {
        var rows = DayRows(relation, serverId, day);
        return $@"
COPY
(
    SELECT module_name, database_name, query_id, text_hash, executions, last_execution_time, has_text
    FROM
    (
        SELECT CAST(NULL AS VARCHAR) AS module_name, database_name, query_id, text_hash,
               CAST(SUM(interval_executions) AS BIGINT) AS executions,
               MAX(interval_last_execution) AS last_execution_time,
               bool_or(stored_text) AS has_text
        FROM
        (
            SELECT database_name, query_id, text_hash,
                   struct_extract(newest, 'execution_count') AS interval_executions,
                   struct_extract(newest, 'last_execution_time') AS interval_last_execution,
                   false AS stored_text
            FROM
            (
                SELECT database_name, query_id,
                       arg_max(CASE WHEN query_text IS NOT NULL THEN hash(query_text) END, (collection_time, COALESCE(execution_count, -1))) AS text_hash,
                       arg_max(struct_pack(execution_count := execution_count, last_execution_time := last_execution_time), (collection_time, COALESCE(execution_count, -1))) AS newest
                {rows}
                GROUP BY {IntervalKey}
            )
            UNION ALL
            SELECT DISTINCT database_name, query_id, hash(query_text), CAST(NULL AS BIGINT), CAST(NULL AS TIMESTAMP), true
            {rows}
            AND   query_text IS NOT NULL
        )
        GROUP BY database_name, query_id, text_hash
        UNION ALL
        SELECT struct_extract(newest, 'module_name'), database_name, CAST(NULL AS BIGINT), CAST(NULL AS UBIGINT),
               CAST(SUM(struct_extract(newest, 'execution_count')) AS BIGINT),
               MAX(struct_extract(newest, 'last_execution_time')),
               false
        FROM
        (
            SELECT database_name,
                   arg_max(struct_pack(module_name := module_name, execution_count := execution_count, last_execution_time := last_execution_time), (collection_time, COALESCE(execution_count, -1))) AS newest
            {rows}
            GROUP BY {IntervalKey}
        )
        WHERE struct_extract(newest, 'module_name') IS NOT NULL
        AND   struct_extract(newest, 'module_name') NOT IN ('Adhoc', 'Unknown')
        GROUP BY database_name, struct_extract(newest, 'module_name')
    )
    ORDER BY module_name, database_name, query_id
) TO {SqlPath(targetPath)} ({ParquetCompaction.BuildArchiveCopyOptions(ParquetCompaction.SortedArchiveRowGroupSize)})";
    }

    private static string DayRows(string relation, int serverId, DateOnly day) => string.Create(CultureInfo.InvariantCulture, $@"FROM {relation} AS r
    WHERE server_id = {serverId}
    AND   COALESCE(interval_start_time_utc, collection_time) >= TIMESTAMP '{day:yyyy-MM-dd} 00:00:00'
    AND   COALESCE(interval_start_time_utc, collection_time) < TIMESTAMP '{day.AddDays(1):yyyy-MM-dd} 00:00:00'
    AND   collection_time >= TIMESTAMP '{day.AddDays(-1):yyyy-MM-dd} 00:00:00'
    AND   database_name IS NOT NULL");

    private static string DayName(DateOnly day, string fingerprint, string stamp, string extension) =>
        string.Create(CultureInfo.InvariantCulture, $"{day:yyyyMMdd}.{fingerprint}.{stamp}.{Token}.{extension}");

    private static (DayFile File, string Token)? ParseDay(string path)
    {
        var parts = Path.GetFileName(path).Split('.');
        return parts.Length == 5 && parts[4] is SumsExtension or MarkerExtension
            && DateOnly.TryParseExact(parts[0], "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var day)
            && IsHex(parts[1]) && IsHex(parts[2])
            ? (new DayFile(day, parts[1], parts[2], parts[4] == MarkerExtension, path), parts[3])
            : null;
    }

    private static (TextFile File, string Token)? ParseTexts(string path)
    {
        var parts = Path.GetFileName(path).Split('.');
        return parts.Length == 5 && parts[4] == SumsExtension && parts[1] == TextsMark
            && DateOnly.TryParseExact(parts[0], "yyyyMM", CultureInfo.InvariantCulture, DateTimeStyles.None, out var month)
            && IsHex(parts[2])
            ? (new TextFile(month, parts[2], path), parts[3])
            : null;
    }

    private static bool IsHex(string part) => part.Length == HexChars && part.All(char.IsAsciiHexDigitLower);

    /* DuckDB can serve a path it has read from its cache, so no path is ever written twice: two stamps in one tick differ too. */
    private static string NextStamp()
    {
        while (true)
        {
            var last = Interlocked.Read(ref s_lastStamp);
            var next = Math.Max(last + 1, DateTime.UtcNow.Ticks);
            if (Interlocked.CompareExchange(ref s_lastStamp, next, last) == last)
            {
                return next.ToString("x16", CultureInfo.InvariantCulture);
            }
        }
    }

    private static string ReadToken()
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        var hash = Convert.ToUInt64(Scalar(connection, "SELECT hash('object usage')"), CultureInfo.InvariantCulture);
        return string.Create(CultureInfo.InvariantCulture, $"{FormatVersion}-{hash >> 32:x8}");
    }

    private static string SqlPath(string path) => $"'{DuckDbInitializer.EscapeSqlPath(path.Replace("\\", "/"))}'";

    private static void Execute(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static object? Scalar(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteScalar();
    }

    private static void FlushToDisk(string path)
    {
        using var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
        stream.Flush(flushToDisk: true);
    }

    private static int DeleteWhere(string folder, Func<string, bool> mayGo, ILogger? logger) =>
        Directory.GetFiles(folder).Where(mayGo).Count(path => TryDelete(path, logger));

    private static bool TryDelete(string path, ILogger? logger)
    {
        try
        {
            File.Delete(path);
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger?.LogWarning(ex, "Could not delete the object usage file {File}; the next pass retries", path);
            return false;
        }
    }
}
