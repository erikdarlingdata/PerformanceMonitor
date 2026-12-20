/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The day files of closed days the hot table still holds rows of (#9994). The hot table keeps <see cref="ArchiveService.HotDataDays"/> days, so
/// each of the newest 5 or 6 closed days has its rows in the hot table and is read interval by interval: the archive's pass builds a day file only
/// from the derived files, which hold a day's rows once they are archived. This builds the file of such a day from the hot rows and the derived
/// files together, the same newest row of each interval the read by day takes (<see cref="QueryStoreDayFiles.BuildCopySql(DateOnly, string, string)"/>).
///
/// <para><b>The name is the validity check.</b> The file's name carries <see cref="Fingerprint"/> of the day's hot rows besides the hash of the derived
/// files that hold the day (<see cref="QueryStoreDayFiles.NameFor"/>). The read computes the fingerprint in its hot count hold, and lists the file
/// of a day that has hot rows under that name only, so a file built before a hot row of the day arrived or left is never read. A day with no hot row
/// keeps the name it always had.</para>
///
/// <para><b>One day for each hold.</b> A build takes the store's read lock for one day: it reads the fingerprints, the day's newest rows and bounds
/// from the newest table, the pending rows and the derived files, and writes one Parquet file, in one read transaction, so the name and the rows are
/// of one snapshot. It does not touch the store's settings. It holds the folder gate the derived and day file passes hold, so a pass never sweeps its
/// temp. A store whose newest table is not ready builds nothing: the day is read as intervals.</para>
/// </summary>
internal static class QueryStoreHotDayFiles
{
    private const int FingerprintChars = 16;

    private static readonly string Columns = string.Join(", ",
        QueryStoreIntervalNewestSql.KeyColumns
            .Concat(["execution_type_desc"])
            .Concat(QueryStoreIntervalNewestSql.PayloadColumns));

    /// <summary>
    /// The fingerprint of each day's Regular hot rows, over every server (a day file holds every server), for the days with a first_execution_time:
    /// how many rows, the newest collection id and collection time, and the sum of their execution counts. Rows only arrive (a later collection id and
    /// time) or leave (the archive pass), and either changes the count, so the fingerprint of an unchanged day never changes. Runs on the caller's
    /// connection, under the caller's read lock.
    /// </summary>
    internal static Dictionary<DateOnly, string> ReadFingerprints(DuckDBConnection connection)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"SELECT date_trunc('day', first_execution_time), count(*)::BIGINT, max(collection_id)::BIGINT, max(collection_time),
       coalesce(sum(execution_count), 0)::BIGINT
FROM query_store_stats
WHERE execution_type_desc = 'Regular' AND first_execution_time IS NOT NULL
GROUP BY 1";
        var fingerprints = new Dictionary<DateOnly, string>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var day = DateOnly.FromDateTime(Convert.ToDateTime(reader.GetValue(0), CultureInfo.InvariantCulture));
            var text = string.Create(CultureInfo.InvariantCulture,
                $"{reader.GetValue(1)}|{(reader.IsDBNull(2) ? "" : reader.GetValue(2))}|{(reader.IsDBNull(3) ? "" : Convert.ToDateTime(reader.GetValue(3), CultureInfo.InvariantCulture).Ticks)}|{reader.GetValue(4)}");
            fingerprints[day] = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)))[..FingerprintChars];
        }

        return fingerprints;
    }

    /// <summary>
    /// Builds the file of each closed day (before <paramref name="today"/>, UTC, and no more than <see cref="QueryStoreDayFiles.MaxDays"/> back: <see cref="QueryStoreDayFiles.IsHotFileDay"/>) the hot table holds rows of and that has none under its current name,
    /// newest day first, at most <paramref name="maxDays"/>, one hold of the read lock for each. Returns the days built. <paramref name="waitForGate"/>
    /// false (the read's build) builds nothing when a pass holds the folder gate, and the pass builds after it. It never throws but for a cancellation.
    /// </summary>
    internal static async Task<int> BuildAsync(
        DuckDbInitializer duckDb, string archivePath, ILogger? logger, int maxDays, bool waitForGate, DateOnly? today, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(archivePath);
        var gate = QueryStoreDerivedFiles.FolderGateFor(archivePath);
        if (waitForGate) await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        else if (!await gate.WaitAsync(0, cancellationToken).ConfigureAwait(false)) return 0;
        var built = 0;
        try
        {
            var limit = today ?? DateOnly.FromDateTime(DateTime.UtcNow);
            var tried = new HashSet<DateOnly>();
            while (built < maxDays)
            {
                cancellationToken.ThrowIfCancellationRequested();
                /* The hold is one synchronous call: the read lock is thread-affine and is released on the thread that took it. */
                if (BuildNextDay(duckDb, archivePath, logger, limit, tried, cancellationToken) is null) break;
                built++;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not ArchiveService.SimulatedKillException)
        {
            logger?.LogWarning(ex, "Could not build a Query Store day file from the hot rows; a compare reads that day's intervals until the next pass builds it");
        }
        finally
        {
            gate.Release();
        }

        return built;
    }

    /// <summary>
    /// True when a closed day the hot table holds rows of (<see cref="QueryStoreDayFiles.IsHotFileDay"/>) has no file under its current name (#9994),
    /// so a start builds them instead of leaving the first reads of the hour to build one day each. It is the check <see cref="BuildNextDay"/> makes
    /// before it builds, and costs the one hold of the read lock a build takes: the fingerprints (one grouped read of the hot table's days) and a
    /// file-exists test for each day, with no file read. False while the newest table is not ready or the derived files cannot be told (a source with
    /// no derived file or no kept day map): the pass that builds those follows, and then the hot build.
    /// </summary>
    internal static bool AnyClosedDayLacksFile(DuckDbInitializer duckDb, string archivePath, DateOnly? today, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(archivePath);
        var limit = today ?? DateOnly.FromDateTime(DateTime.UtcNow);
        using var readLock = duckDb.AcquireReadLock(cancellationToken);
        using var connection = duckDb.CreateConnection();
        connection.Open();
        Run(connection, "BEGIN TRANSACTION");
        try
        {
            using (var ready = connection.CreateCommand())
            {
                ready.CommandText = $"SELECT coalesce(bool_or(ready), false) FROM {QueryStoreIntervalNewestSql.StateTable}";
                if (ready.ExecuteScalar() is not true) return false;
            }

            var folder = QueryStoreDayFiles.FolderFor(archivePath);
            foreach (var (day, fingerprint) in ReadFingerprints(connection).Where(f => QueryStoreDayFiles.IsHotFileDay(f.Key, limit)))
            {
                if (QueryStoreDayFiles.PlanHotDay(archivePath, day, fingerprint) is not { } plan) return false;
                if (!File.Exists(Path.Combine(folder, plan.FileName))) return true;
            }

            return false;
        }
        finally
        {
            try { Run(connection, "COMMIT"); }
            catch (DuckDBException) { /* a read transaction with nothing to lose */ }
        }
    }

    /// <summary>One hold of the read lock: the newest closed hot day that has no file under its current name, built, or null when there is none.</summary>
    private static DateOnly? BuildNextDay(DuckDbInitializer duckDb, string archivePath, ILogger? logger, DateOnly today, HashSet<DateOnly> tried, CancellationToken token)
    {
        using var readLock = duckDb.AcquireReadLock(token);
        using var connection = duckDb.CreateConnection();
        connection.Open();
        Run(connection, "BEGIN TRANSACTION");
        try
        {
            using (var ready = connection.CreateCommand())
            {
                ready.CommandText = $"SELECT coalesce(bool_or(ready), false) FROM {QueryStoreIntervalNewestSql.StateTable}";
                if (ready.ExecuteScalar() is not true)
                {
                    Run(connection, "COMMIT");
                    return null;
                }
            }

            var fingerprints = ReadFingerprints(connection);
            foreach (var day in fingerprints.Keys.Where(d => QueryStoreDayFiles.IsHotFileDay(d, today) && !tried.Contains(d)).OrderByDescending(d => d).ToList())
            {
                tried.Add(day);
                /* Unknown while a source has no derived file or a derived file has no kept day map: no day can be named, and the pass that builds them follows. */
                if (QueryStoreDayFiles.PlanHotDay(archivePath, day, fingerprints[day]) is not { } plan)
                {
                    Run(connection, "COMMIT");
                    return null;
                }

                var folder = QueryStoreDayFiles.FolderFor(archivePath);
                var finalPath = Path.Combine(folder, plan.FileName);
                if (File.Exists(finalPath)) continue;

                var watch = Stopwatch.StartNew();
                var reason = QueryStoreDayFiles.HotBuildReason(archivePath, day, plan.FileName);
                Directory.CreateDirectory(folder);
                var tempPath = finalPath + QueryStoreDayFiles.TempSuffix;
                try
                {
                    using (var copy = connection.CreateCommand())
                    {
                        copy.CommandText = QueryStoreDayFiles.BuildCopySql(day, HotSourceSql(day, plan.DerivedPaths), tempPath);
                        copy.ExecuteNonQuery();
                    }

                    Run(connection, "COMMIT");
                    File.Move(tempPath, finalPath, overwrite: false);
                }
                catch (Exception ex) when (ex is not ArchiveService.SimulatedKillException)
                {
                    TryDelete(tempPath);
                    throw;
                }

                QueryStoreDayFiles.DeleteOtherHotFiles(archivePath, day, plan.FileName, logger);
                logger?.LogInformation("Query Store day file of {Day} built from the hot rows and {Derived} derived file(s) in {Elapsed} ms: {Reason}", day, plan.DerivedPaths.Count, watch.ElapsedMilliseconds, reason);
                return day;
            }

            Run(connection, "COMMIT");
            return null;
        }
        catch
        {
            try { Run(connection, "ROLLBACK"); }
            catch (DuckDBException) { /* no transaction left to roll back */ }
            throw;
        }
    }

    /// <summary>
    /// The newest-row rows of <paramref name="day"/>: the newest table's, the pending rows (a row is its own bounds), and the derived files' that
    /// hold the day, in the columns <see cref="QueryStoreDayFiles.BuildCopySql(DateOnly, string, string)"/> reads.
    /// </summary>
    private static string HotSourceSql(DateOnly day, IReadOnlyList<string> derivedPaths)
    {
        var from = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + " 00:00:00";
        var to = day.AddDays(1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + " 00:00:00";
        var range = $"first_execution_time >= TIMESTAMP '{from}' AND first_execution_time < TIMESTAMP '{to}'";
        var branches = new List<string>
        {
            $"SELECT {Columns}, min_let, max_let FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE {range}",
            $"SELECT {Columns}, last_execution_time AS min_let, last_execution_time AS max_let FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE {range}",
        };
        if (derivedPaths.Count > 0)
        {
            branches.Add($"SELECT {Columns}, min_let, max_let FROM read_parquet([{QueryStoreDayFiles.DerivedFileList(derivedPaths)}])");
        }

        return "(\n" + string.Join("\nUNION ALL BY NAME\n", branches) + "\n)";
    }

    private static void Run(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static void TryDelete(string path)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* The next pass sweeps it: a temp is no day's name. */
        }
    }
}
