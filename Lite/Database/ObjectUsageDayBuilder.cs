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
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitorLite.Database;

/// <summary>What a pass of <see cref="ObjectUsageDayBuilder"/> did. <paramref name="Built"/> counts the day files, <paramref name="Marked"/> the
/// markers, <paramref name="Left"/> the due days that still have neither, without the skipped ones. <paramref name="Failed"/>: an IO error ended
/// the pass, so the next one waits.</summary>
internal readonly record struct ObjectUsageDayPass(int Built, int Marked, int Left, bool Failed)
{
    /// <summary>Due days are left that the next pass can build.</summary>
    internal bool MoreDue => Left > 0 && !Failed;

    /// <summary>The next pass can follow at once: days are left, and this pass finished some.</summary>
    internal bool GoesOn => MoreDue && Built + Marked > 0;
}

/// <summary>
/// Finds the closed days of object usage whose sums have no file for the rows they hold now, and writes them (#14293, <see cref="ObjectUsageDayFiles"/>).
/// Keep one instance per store: it remembers the days that failed. Run one pass at a time.
/// </summary>
internal sealed class ObjectUsageDayBuilder(DuckDbInitializer duckDb, string archivePath, ILogger? logger)
{
    private const string DayKey = "COALESCE(interval_start_time_utc, collection_time)";

    /// <summary>The days of <c>collection_time</c> one hold of the due scan reads from the archive view.</summary>
    private const int ScanSliceDays = 2;

    /// <summary>The days of <c>collection_time</c> one hold of the server list reads (#14023).</summary>
    private const int ServerListSliceDays = 31;

    private readonly HashSet<(int ServerId, DateOnly Day, string Fingerprint)> _skipped = [];
    private bool _ioWarned;

    /// <summary>The aggregates of one day of one server, merged from any number of groups of its rows.</summary>
    private sealed record DayRows(long Rows, long? NewestId, BigInteger? Executions, DateTime Oldest, DateTime Newest, long NoStart)
    {
        internal DayRows With(DayRows other) => new(
            Rows + other.Rows,
            NewestId is null || other.NewestId > NewestId ? other.NewestId ?? NewestId : NewestId,
            Executions is null ? other.Executions : Executions + (other.Executions ?? BigInteger.Zero),
            other.Oldest < Oldest ? other.Oldest : Oldest,
            other.Newest > Newest ? other.Newest : Newest,
            NoStart + other.NoStart);

        internal string Fingerprint(DateOnly day) => ObjectUsageDayFiles.Fingerprint(day, Rows, NewestId, Executions, Oldest, Newest);
    }

    /// <summary>What a server's rows were known by before its scan: when neither moved, the scan saw one state of them.</summary>
    private readonly record struct RowsMark(QueryStoreWriteMark Writes, long Generation);

    private sealed record ServerScan(int ServerId, RowsMark Before, IReadOnlyDictionary<DateOnly, string> Fingerprints);

    private sealed record DueDay(int ServerId, DateOnly Day, string Fingerprint, RowsMark Before);

    private enum DayOutcome
    {
        Built,
        Marked,
        Moved
    }

    /// <summary>
    /// One pass: deletes old temps, finds the due days, sweeps files no read can use, and builds the due days newest first until
    /// <paramref name="budget"/> is used, at least one. The scan does not count against the budget. An IO error ends the pass and is returned.
    /// </summary>
    /// <param name="nowUtc">Decides which days are closed and which are kept.</param>
    /// <param name="budget">How long the pass goes on starting days.</param>
    /// <param name="cancellationToken">Ends the pass between two steps.</param>
    /// <param name="time">Measures the budget.</param>
    /// <param name="afterStep">A test seam called after each hold.</param>
    internal async Task<ObjectUsageDayPass> RunAsync(
        DateTime nowUtc, TimeSpan budget, CancellationToken cancellationToken, TimeProvider? time = null, Action<string>? afterStep = null)
    {
        ObjectUsageDayFiles.DeleteTemps(archivePath, logger);
        await duckDb.WarmArchiveDayRowsAsync(cancellationToken).ConfigureAwait(false);
        return await Task.Run(() => Run(nowUtc, budget, time ?? TimeProvider.System, afterStep, cancellationToken), cancellationToken).ConfigureAwait(false);
    }

    private ObjectUsageDayPass Run(DateTime nowUtc, TimeSpan budget, TimeProvider time, Action<string>? afterStep, CancellationToken cancellationToken)
    {
        var holds = new ObjectUsagePassHolds(duckDb, logger, afterStep, cancellationToken);
        var pass = default(ObjectUsageDayPass);
        try
        {
            var due = FindDueDays(holds, nowUtc, cancellationToken);
            BuildDueDays(holds, due, budget, time, ref pass, cancellationToken);
            _ioWarned = false;
        }
        catch (Exception ex) when (IsIoError(ex))
        {
            pass = pass with { Failed = true };
            logger?.Log(
                _ioWarned ? LogLevel.Debug : LogLevel.Warning, ex,
                "Could not write the object usage day files in {Folder}; the days are read from their rows and a later pass tries again",
                Path.Combine(archivePath, ObjectUsageDayFiles.DirectoryName));
            _ioWarned = true;
        }
        finally
        {
            holds.ReportLongest();
        }

        return pass;
    }

    /// <summary>True for an error of the disk or the path, which says nothing about the day being built.</summary>
    private static bool IsIoError(Exception ex) => ex is IOException or UnauthorizedAccessException or DuckDBException { ErrorType: DuckDBErrorType.Io };

    private void BuildDueDays(
        ObjectUsagePassHolds holds, List<DueDay> due, TimeSpan budget, TimeProvider time, ref ObjectUsageDayPass pass, CancellationToken cancellationToken)
    {
        var started = time.GetTimestamp();
        var textsChecked = new HashSet<(int ServerId, DateOnly Month)>();
        pass = pass with { Left = due.Count };
        for (var i = 0; i < due.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (i > 0 && time.GetElapsedTime(started) >= budget)
            {
                return;
            }

            var day = due[i];
            try
            {
                switch (BuildDay(holds, day))
                {
                    case DayOutcome.Built:
                        pass = pass with { Built = pass.Built + 1, Left = pass.Left - 1 };
                        break;
                    case DayOutcome.Marked:
                        pass = pass with { Marked = pass.Marked + 1, Left = pass.Left - 1 };
                        break;
                }
            }
            catch (DuckDBException ex)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (textsChecked.Add((day.ServerId, ObjectUsageDayFiles.MonthOf(day.Day))) && DeleteDamagedTexts(day, cancellationToken))
                {
                    /* The day stays left: the next pass writes its texts again. */
                }
                else if (IsIoError(ex))
                {
                    throw;
                }
                else
                {
                    pass = pass with { Left = pass.Left - 1 };
                    _skipped.Add((day.ServerId, day.Day, day.Fingerprint));
                    logger?.LogWarning(ex, "Could not build the object usage sums of {Day:yyyy-MM-dd} for server {ServerId}; the day is read from its rows", day.Day, day.ServerId);
                }
            }
        }
    }

    /// <summary>Deletes the text files of the day's month that cannot be read, with the month's day files, which name texts that are gone.</summary>
    private bool DeleteDamagedTexts(DueDay day, CancellationToken cancellationToken)
    {
        var month = ObjectUsageDayFiles.MonthOf(day.Day);
        var texts = ObjectUsageDayFiles.ListServer(archivePath, day.ServerId).Texts.Where(t => t.Month == month).Select(t => t.Path);
        if (ObjectUsageDayFiles.DeleteUnreadable(texts, logger, cancellationToken) == 0)
        {
            return false;
        }

        ObjectUsageDayFiles.DeleteDaysOfMonth(archivePath, day.ServerId, month, logger);
        return true;
    }

    /// <summary>Scans and sweeps each server that has rows or files, and returns the due days, newest first over all servers.</summary>
    private List<DueDay> FindDueDays(ObjectUsagePassHolds holds, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var today = DateTime.SpecifyKind(nowUtc.Date, DateTimeKind.Unspecified);
        var floor = ObjectUsageDayPlan.FirstKeptDay(nowUtc);
        var kept = holds.Run("servers", connection => duckDb.ArchiveDayRowsNow() is { } rows
            ? rows.ServerIds().Union(ReadInts(connection, "SELECT DISTINCT server_id FROM query_store_stats")).ToList()
            : null);
        var servers = (kept ?? ReadServerIds(holds, floor.AddDays(-1), today)).Union(ObjectUsageDayFiles.ServersWithFolder(archivePath)).Order().ToList();

        var due = new List<DueDay>();
        foreach (var scan in kept is null ? ScanView(holds, servers, floor, today, cancellationToken) : ScanKept(holds, servers, floor, today))
        {
            cancellationToken.ThrowIfCancellationRequested();
            Sweep(scan, floor, today);
            var files = ObjectUsageDayFiles.ListServer(archivePath, scan.ServerId).Days;
            due.AddRange(scan.Fingerprints
                .Where(d => !files.ContainsKey((d.Key, d.Value)) && !_skipped.Contains((scan.ServerId, d.Key, d.Value)))
                .Select(d => new DueDay(scan.ServerId, d.Key, d.Value, scan.Before)));
        }

        return [.. due.OrderByDescending(d => d.Day).ThenBy(d => d.ServerId)];
    }

    /// <summary>Deletes what no read can use. A scan that rows moved under can hold a fingerprint of no state of the day, so it decides about no kept day.</summary>
    private void Sweep(ServerScan scan, DateTime floor, DateTime today)
    {
        var (first, end) = (DateOnly.FromDateTime(floor), DateOnly.FromDateTime(today));
        var still = NothingMoved(scan.ServerId, scan.Before);
        ObjectUsageDayFiles.Sweep(
            archivePath, scan.ServerId,
            file => file.Day < first || (still && file.Day < end && scan.Fingerprints.GetValueOrDefault(file.Day) != file.Fingerprint),
            month => month.AddMonths(1) <= first,
            logger);
    }

    private RowsMark MarkOf(int serverId) => new(duckDb.QueryStoreRuns.Mark(serverId), duckDb.ArchiveRowsGeneration("query_store_stats"));

    private bool NothingMoved(int serverId, RowsMark before) =>
        duckDb.QueryStoreRuns.NoWriteSince(serverId, before.Writes) && duckDb.ArchiveRowsGeneration("query_store_stats") == before.Generation;

    /// <summary>The scan over the hot table and the kept day rows of the archive, one hold per server. A server whose kept rows went meanwhile waits for the next pass.</summary>
    private IEnumerable<ServerScan> ScanKept(ObjectUsagePassHolds holds, List<int> servers, DateTime floor, DateTime today)
    {
        foreach (var serverId in servers)
        {
            var before = MarkOf(serverId);
            var days = holds.Run("due scan", connection =>
            {
                if (duckDb.ArchiveDayRowsNow() is not { } kept)
                {
                    return null;
                }

                var found = new Dictionary<(int, DateOnly), DayRows>();
                ReadDays(connection, $"SELECT CAST($1 AS INTEGER), g.* FROM {kept.SourceSql(serverId, floor, "$2")} AS g", found, serverId, floor);
                /* A group can hold a row collected over a day before its own day, which the sums of the day leave out. */
                foreach (var (key, rows) in found.Where(d => d.Value.Oldest < Midnight(d.Key.Item2).AddDays(-1) && Midnight(d.Key.Item2) < today).ToList())
                {
                    found.Remove(key);
                    if (ReadDay(connection, serverId, key.Item2) is { } own)
                    {
                        found[key] = own;
                    }
                }

                return found;
            });
            if (days is not null)
            {
                yield return Scanned(serverId, before, days, today);
            }
        }
    }

    /// <summary>The same scan over the archive view, for a store with no kept day rows: every server at once, in slices of collection time.</summary>
    private List<ServerScan> ScanView(ObjectUsagePassHolds holds, List<int> servers, DateTime floor, DateTime today, CancellationToken cancellationToken)
    {
        var before = servers.ToDictionary(s => s, MarkOf);
        var days = new Dictionary<(int, DateOnly), DayRows>();
        const string Sql = "SELECT server_id, CAST(" + DayKey + " AS DATE) AS day, " + ArchiveDayRows.Aggregates + @"
FROM v_query_store_stats
WHERE " + DayKey + @" >= $1
AND   " + DayKey + @" < $2
AND   collection_time >= CAST(CAST(" + DayKey + @" AS DATE) AS TIMESTAMP) - INTERVAL '1 day'
AND   collection_time >= $3";
        const string GroupBy = "\nGROUP BY 1, 2";
        var start = floor.AddDays(-1);
        for (; start.AddDays(ScanSliceDays) <= today; start = start.AddDays(ScanSliceDays))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var from = start;
            holds.Run("due scan", connection => ReadDays(connection, Sql + "\nAND   collection_time < $4" + GroupBy, days, floor, today, from, from.AddDays(ScanSliceDays)));
        }

        holds.Run("due scan", connection => ReadDays(connection, Sql + GroupBy, days, floor, today, start));
        return servers.Select(s => Scanned(s, before[s], days, today)).ToList();
    }

    private static ServerScan Scanned(int serverId, RowsMark before, Dictionary<(int ServerId, DateOnly Day), DayRows> days, DateTime today) =>
        new(serverId, before, days
            .Where(d => d.Key.ServerId == serverId && Midnight(d.Key.Day) < today)
            .ToDictionary(d => d.Key.Day, d => d.Value.Fingerprint(d.Key.Day)));

    /// <summary>
    /// Builds one day, each step under its own hold: its fingerprint, an interval on two days, the new texts, the sums, and its fingerprint
    /// again. The files get their names only when the rows did not change in between. A day that cannot be summed gets a marker.
    /// </summary>
    private DayOutcome BuildDay(ObjectUsagePassHolds holds, DueDay due)
    {
        var generation = 0L;
        var rows = holds.Run("day fingerprint", connection =>
        {
            generation = holds.RowsGeneration;
            return ReadDay(connection, due.ServerId, due.Day);
        });
        if (rows is null || rows.Fingerprint(due.Day) != due.Fingerprint)
        {
            if (!NothingMoved(due.ServerId, due.Before))
            {
                return DayOutcome.Moved;
            }

            /* The scan and this read disagree about the same rows: without a marker the day is due for ever. */
            return Mark(due);
        }

        var start = Midnight(due.Day);
        if (rows.NoStart > 0 || holds.Run("day straddle", connection => ReadInts(
                connection, ObjectUsageDayPlan.StraddleSql, due.ServerId, start, start.AddDays(1), start.AddDays(-2), start.AddDays(3)))[0] > 0)
        {
            return Mark(due);
        }

        var write = ObjectUsageDayFiles.Begin(archivePath, due.ServerId, due.Day, due.Fingerprint);
        try
        {
            holds.Run("day texts", connection =>
            {
                ObjectUsageDayFiles.CopyNewTexts(connection, DayRelation(due.ServerId, due.Day), write);
                return 0;
            });
            holds.Run("day sums", connection =>
            {
                ObjectUsageDayFiles.CopyDay(connection, DayRelation(due.ServerId, due.Day), write);
                return 0;
            });
            if (!holds.Run("day check", connection =>
                    holds.RowsGeneration == generation && ReadDay(connection, due.ServerId, due.Day)?.Fingerprint(due.Day) == due.Fingerprint))
            {
                ObjectUsageDayFiles.Discard(write, logger);
                return DayOutcome.Moved;
            }
        }
        catch
        {
            ObjectUsageDayFiles.Discard(write, logger);
            throw;
        }

        ObjectUsageDayFiles.Commit(write, logger);
        return DayOutcome.Built;
    }

    private DayOutcome Mark(DueDay due)
    {
        ObjectUsageDayFiles.WriteMarker(archivePath, due.ServerId, due.Day, due.Fingerprint);
        return DayOutcome.Marked;
    }

    /// <summary>The hot table beside the archive files that hold the day, or the archive view when the kept day rows cannot name them. The caller holds the read lock.</summary>
    private string DayRelation(int serverId, DateOnly day) => duckDb.ArchiveDayRowsNow() is { } kept
        ? DuckDbInitializer.HotWithArchiveFilesSql("query_store_stats", kept.FilesHoldingDay(serverId, day))
        : "v_query_store_stats";

    /// <summary>The aggregates of the rows the sums of the day are made of, or null when it has none. The caller holds the read lock.</summary>
    private DayRows? ReadDay(DuckDBConnection connection, int serverId, DateOnly day)
    {
        var found = new Dictionary<(int, DateOnly), DayRows>();
        var start = Midnight(day);
        ReadDays(connection, "SELECT server_id, CAST(" + DayKey + " AS DATE), " + ArchiveDayRows.Aggregates + @"
FROM " + DayRelation(serverId, day) + @" AS r
WHERE server_id = $1
AND   " + DayKey + @" >= $2
AND   " + DayKey + @" < $3
AND   collection_time >= $4
GROUP BY 1, 2", found, serverId, start, start.AddDays(1), start.AddDays(-1));
        return found.GetValueOrDefault((serverId, day));
    }

    /// <summary>Adds the groups of a query to <paramref name="days"/>: the server, the day, then the columns of <see cref="ArchiveDayRows.Aggregates"/>.</summary>
    private static int ReadDays(DuckDBConnection connection, string sql, Dictionary<(int, DateOnly), DayRows> days, params object[] parameters)
    {
        using var command = Command(connection, sql, parameters);
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            var key = (Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture), reader.GetFieldValue<DateOnly>(1));
            var rows = new DayRows(
                Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture),
                reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture),
                reader.IsDBNull(4) ? null : reader.GetFieldValue<BigInteger>(4),
                reader.GetDateTime(5),
                reader.GetDateTime(6),
                Convert.ToInt64(reader.GetValue(7), CultureInfo.InvariantCulture));
            days[key] = days.TryGetValue(key, out var other) ? other.With(rows) : rows;
        }

        return 0;
    }

    /// <summary>The servers with Query Store rows from <paramref name="from"/> on, read in slices of <see cref="ServerListSliceDays"/>, each its own
    /// hold (#14023). A row keeps its collection time when it goes to the archive, so one slice reads it whichever side holds it, and a server
    /// found twice counts once. The last slice has no upper bound.</summary>
    internal static List<int> ReadServerIds(ObjectUsagePassHolds holds, DateTime from, DateTime today)
    {
        const string Sql = "SELECT DISTINCT server_id FROM v_query_store_stats WHERE collection_time >= $1";
        var found = new SortedSet<int>();
        var start = from;
        for (var end = start.AddDays(ServerListSliceDays); end < today; end = start.AddDays(ServerListSliceDays))
        {
            var (sliceStart, sliceEnd) = (start, end);
            found.UnionWith(holds.Run("server list older", connection => ReadInts(connection, Sql + " AND collection_time < $2", sliceStart, sliceEnd)));
            start = end;
        }

        found.UnionWith(holds.Run("server list", connection => ReadInts(connection, Sql, start)));
        return [.. found];
    }

    private static List<int> ReadInts(DuckDBConnection connection, string sql, params object[] parameters)
    {
        using var command = Command(connection, sql, parameters);
        var values = new List<int>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            values.Add(Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture));
        }

        return values;
    }

    private static DuckDBCommand Command(DuckDBConnection connection, string sql, object[] parameters)
    {
        var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in parameters)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        return command;
    }

    private static DateTime Midnight(DateOnly day) => day.ToDateTime(TimeOnly.MinValue);
}

/// <summary>Runs each step of a pass under its own read-lock hold, keeps the longest hold, lets a polling writer take the lock before the next
/// hold asks for it, and calls the test seam once the hold has ended.</summary>
internal sealed class ObjectUsagePassHolds(DuckDbInitializer duckDb, ILogger? logger, Action<string>? afterStep, CancellationToken cancellationToken)
{
    /// <summary>The longest hold of a pass that goes to the log at information level.</summary>
    internal static readonly TimeSpan LongHoldLogThreshold = TimeSpan.FromSeconds(1);

    private TimeSpan _longest;
    private string _longestStep = "";

    internal T Run<T>(string step, Func<DuckDBConnection, T> body)
    {
        var result = Held(duckDb, body, out var hold);
        logger?.LogDebug("Object usage sums step {Step} held the read lock {HoldMs} ms", step, hold.TotalMilliseconds);
        if (hold > _longest)
        {
            _longest = hold;
            _longestStep = step;
        }

        duckDb.YieldToPollingWriterAsync(cancellationToken).GetAwaiter().GetResult();
        afterStep?.Invoke(step);
        return result;
    }

    /// <summary>The rows number of <c>query_store_stats</c>, which an export, an import or a hot store reset moves and a merge of its files does not (#13953). Read before the rows it tags, or inside a hold.</summary>
    internal long RowsGeneration => duckDb.ArchiveRowsGeneration("query_store_stats");

    internal void ReportLongest()
    {
        if (_longest > LongHoldLogThreshold)
        {
            logger?.LogInformation("Object usage day sums: the longest read-lock hold of the pass was {HoldMs} ms ({Step})", (long)_longest.TotalMilliseconds, _longestStep);
        }
    }

    /// <summary>Runs <paramref name="body"/> on a new connection under one read-lock hold and returns how long the hold lasted.</summary>
    private static T Held<T>(DuckDbInitializer duckDb, Func<DuckDBConnection, T> body, out TimeSpan hold)
    {
        using (duckDb.AcquireReadLock())
        {
            T result;
            var held = Stopwatch.StartNew();
            try
            {
                using var connection = duckDb.CreateConnection();
                connection.Open();
                result = body(connection);
            }
            finally
            {
                hold = held.Elapsed;
            }

            return result;
        }
    }
}
