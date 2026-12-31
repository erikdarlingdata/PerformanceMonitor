/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The slices of <c>get_object_usage</c>'s Query Store reads (#12739): each slice is read under a read-lock hold of its own, so a waiting
/// writer gets in between two of them, and the parts are merged with no lock held.
/// </summary>
public partial class LocalDataService
{
    /// <summary>Test seam: runs with no lock held before each hold of a read but its first, with the read's name and the hold's number from 0.</summary>
    internal Func<string, int, Task>? BeforeObjectUsageHoldForTests { get; set; }

    /// <summary>Test seam: runs before each statement of a read with the lock held, the caller's lock included, with the read's name and the statement's number from 0.</summary>
    internal Action<string, int>? InObjectUsageHoldForTests { get; set; }

    /// <summary>Test seam: how long a call waits for the archive's day rows, or null for the shipped limit.</summary>
    internal TimeSpan? ObjectUsageDayRowsWaitForTests { get; set; }

    /// <summary>How long a call waits for the archive's day rows before it cuts its reads at the window's midnights (#14220).</summary>
    private static readonly TimeSpan ObjectUsageDayRowsWait = TimeSpan.FromSeconds(30);

    internal const string ObjectUsageExecutionsReadName = "executions";
    internal const string ObjectUsageStatementsReadName = "statements";

    /// <summary>One read's holds and where its time went. <paramref name="open"/> is the caller's connection, which stands for every hold.
    /// <paramref name="canGoOn"/> says between two holds whether the read's answer can still be used. The longest hold goes to <paramref name="phases"/>.</summary>
    private sealed class ObjectUsageHolds(string read, LockedConnection? open, Func<bool>? canGoOn, ReadPhaseSplit? phases)
    {
        internal ReadPhaseSplit? Phases => phases;

        internal string Read => read;

        internal LockedConnection? Open => open;

        internal bool CanGoOn => canGoOn is null || canGoOn();

        internal int Count { get; set; }

        internal long ExecuteTicks { get; set; }

        internal long FetchTicks { get; set; }

        internal long WaitTicks { get; set; }
    }

    /// <summary>
    /// Waits, with no lock held, until the day rows of the Query Store archive are kept (#14220). After the limit the fill goes on and the call
    /// reads without them. The caller's cancellation ends the wait, never the fill.
    /// </summary>
    private async Task WaitForArchiveDayRowsAsync(CancellationToken token)
    {
        /* On a pool thread: DuckDB runs a statement on the thread that asks, so the limit could not end a wait for a fill started here. */
        var fill = Task.Run(
            () =>
            {
                ReadScope.Clear();
                return _duckDb.WarmArchiveDayRowsAsync(CancellationToken.None, _archiveReadLimiter);
            },
            CancellationToken.None);
        try
        {
            await fill.WaitAsync(ObjectUsageDayRowsWaitForTests ?? ObjectUsageDayRowsWait, token);
        }
        catch (TimeoutException)
        {
            AppLogger.Info("ObjectUsage", "The archive's day rows are not read yet; get_object_usage reads the archive view one day at a time");
        }
    }

    /// <summary>Runs <paramref name="work"/> in the read's next hold, after a waiting writer had its turn. False, with nothing run, when the
    /// read cannot go on.</summary>
    private async Task<bool> InNextHoldAsync(ObjectUsageHolds holds, Func<LockedConnection, Task> work)
    {
        if (holds.Open is { } open)
        {
            InObjectUsageHoldForTests?.Invoke(holds.Read, holds.Count);
            holds.Count++;
            await work(open);
            return true;
        }

        if (holds.Count > 0)
        {
            var waitStarted = Stopwatch.GetTimestamp();
            await _duckDb.YieldToPollingWriterAsync(ReadScope.Effective(CancellationToken.None));
            holds.WaitTicks += Stopwatch.GetTimestamp() - waitStarted;
            if (BeforeObjectUsageHoldForTests is { } before)
            {
                await before(holds.Read, holds.Count);
            }

            if (!holds.CanGoOn)
            {
                return false;
            }
        }

        long? opened = null;
        try
        {
            using var connection = await OpenConnectionAsync();
            opened = Stopwatch.GetTimestamp();
            InObjectUsageHoldForTests?.Invoke(holds.Read, holds.Count);
            holds.Count++;
            await work(connection);
            return true;
        }
        finally
        {
            if (opened is { } from)
            {
                holds.Phases?.NoteHold(Stopwatch.GetTimestamp() - from);
            }
        }
    }

    /// <summary>
    /// Runs <paramref name="sqlOf"/> for each slice of the window's raw rows, each in its own hold, and hands every row to <paramref name="addRow"/>.
    /// With a <paramref name="sliceDatabase"/> the days and the files are those that hold that database's rows. With no kept day rows,
    /// and on the caller's connection, the slices are the window's days up to <paramref name="throughUtc"/> or now, read over the archive view.
    /// False when the store changed between two slices.
    /// </summary>
    private async Task<bool> ReadObjectUsageSlicesAsync(
        ObjectUsageHolds holds, int serverId, string databaseName, string? sliceDatabase, DateTime start, ObjectUsageDayPlan plan, DateTime? throughUtc,
        string profileName, Func<ObjectUsageSlice, string> sqlOf, Action<DbDataReader> addRow)
    {
        List<ObjectUsageSlice> slices = [ObjectUsageSlice.Whole];
        for (var i = 0; i < slices.Count; i++)
        {
            var index = i;
            var read = await InNextHoldAsync(holds, async connection =>
            {
                /* The kept rows are taken under each hold: an archive pass between two holds can have replaced files. The cuts stay. */
                var kept = holds.Open is null ? _duckDb.ArchiveDayRowsNow() : null;
                if (index == 0 && kept is not null)
                {
                    slices = ObjectUsageSlice.Between(kept.SliceCuts(serverId, start, throughUtc, plan.SummedDays, sliceDatabase));
                }
                else if (index == 0)
                {
                    /* Never one statement over all days: with every snapshot's text it ran out of memory on a store of 31 days (#14220). */
                    slices = ObjectUsageSlice.Between(ObjectUsageSlice.CalendarCuts(start, throughUtc ?? DateTime.UtcNow, plan.SummedDays));
                }

                var sql = sqlOf(slices[index]);
                using var command = connection.CreateCommand();
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                command.Parameters.Add(new DuckDBParameter { Value = databaseName });
                command.Parameters.Add(new DuckDBParameter { Value = start });
                await ReadObjectUsageRowsAsync(
                    holds, command, OverKeptFiles(sql, kept, serverId, start, plan, throughUtc, slices[index], sliceDatabase), sql, profileName, addRow);
            });
            if (!read)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Runs one statement of a read and hands over its rows. Execute is the time to the first row (the engine has run the statement by
    /// then), fetch the rest of the loop (#11909).</summary>
    private static async Task ReadObjectUsageRowsAsync(
        ObjectUsageHolds holds, DuckDBCommand command, string? keptSql, string viewSql, string profileName, Action<DbDataReader> addRow)
    {
        var executeStarted = Stopwatch.GetTimestamp();
        using var reader = await ExecuteOverKeptFilesAsync(command, keptSql, viewSql, profileName);
        var hasRow = await reader.ReadAsync();
        var fetchStarted = Stopwatch.GetTimestamp();
        holds.ExecuteTicks += fetchStarted - executeStarted;
        while (hasRow)
        {
            addRow(reader);
            hasRow = await reader.ReadAsync();
        }

        holds.FetchTicks += Stopwatch.GetTimestamp() - fetchStarted;
    }

    /// <summary>
    /// The window's statements with their executions, merged over the slices of the raw rows and the plan's summed days, or null when the store
    /// changed between two holds. The summed days are the last part, in a hold of their own.
    /// </summary>
    private async Task<List<ObjectUsageStatement>?> ReadObjectUsageStatementTextsAsync(
        ObjectUsageHolds holds, int serverId, string databaseName, DateTime windowStartUtc, ObjectUsageDayPlan plan, DateTime? throughUtc)
    {
        const string ProfileName = "object_usage_statements";
        var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);
        var merge = new ObjectUsageStatementMerge(databaseName);
        if (!await ReadObjectUsageSlicesAsync(
                holds, serverId, databaseName, null, start, plan, throughUtc, ProfileName,
                slice => ObjectUsageRawRowsSqlFor(ObjectUsageStatementsSql, plan, throughUtc, slice), merge.Add))
        {
            return null;
        }

        if (plan.UsesSums && !await InNextHoldAsync(holds, async connection =>
            {
                using var command = connection.CreateCommand();
                command.Parameters.Add(new DuckDBParameter { Value = databaseName });
                await ReadObjectUsageRowsAsync(holds, command, null, ObjectUsageSummedStatementsSqlFor(plan), ProfileName, row =>
                {
                    if (row.GetBoolean(7))
                    {
                        throw new InvalidDataException("An object usage day file names a statement text that no text file holds.");
                    }

                    merge.Add(row);
                });
            }))
        {
            return null;
        }

        return merge.Statements();
    }

    /// <summary>The merged statements of a window read from its raw rows, for the tests that compare them with another statement's rows.</summary>
    internal async Task<List<ObjectUsageStatement>> ReadObjectUsageStatementTextsForTestsAsync(int serverId, string databaseName, DateTime windowStartUtc) =>
        (await ReadObjectUsageStatementTextsAsync(
            new ObjectUsageHolds(ObjectUsageStatementsReadName, null, null, null), serverId, databaseName, windowStartUtc, ObjectUsageDayPlan.None, null))!;
}

/// <summary>
/// A range of <c>first_execution_time</c>: from <paramref name="FromUtc"/> up to but not including <paramref name="ToUtc"/>, open where null. The
/// column is part of the dedup key, so all snapshots of an interval are in one slice. The first slice also holds the rows without one.
/// </summary>
internal sealed record ObjectUsageSlice(DateTime? FromUtc, DateTime? ToUtc)
{
    internal static readonly ObjectUsageSlice Whole = new(null, null);

    /// <summary>The slices between ascending <paramref name="cuts"/>, one more than there are cuts.</summary>
    internal static List<ObjectUsageSlice> Between(IReadOnlyList<DateTime> cuts) =>
        Enumerable.Range(0, cuts.Count + 1)
            .Select(i => new ObjectUsageSlice(i == 0 ? null : cuts[i - 1], i == cuts.Count ? null : cuts[i]))
            .ToList();

    /// <summary>The midnights that cut the days from <paramref name="start"/> to <paramref name="through"/> into slices of one day each, without the
    /// summed days (#14220).</summary>
    internal static List<DateTime> CalendarCuts(DateTime start, DateTime through, IReadOnlyCollection<DateOnly> summedDays) =>
        Enumerable.Range(0, Math.Max(0, (through.Date - start.Date).Days + 1))
            .Select(i => start.Date.AddDays(i))
            .Where(day => !summedDays.Contains(DateOnly.FromDateTime(day)))
            .Skip(1)
            .ToList();

    /// <summary>True when a row with a time from <paramref name="lowest"/> to <paramref name="highest"/>, or one of <paramref name="withoutTime"/> rows with none, can be in the slice.</summary>
    internal bool CanHold(DateTime? lowest, DateTime? highest, long withoutTime) =>
        (FromUtc is null && withoutTime > 0)
        || (lowest is not null && (ToUtc is null || lowest < ToUtc) && (FromUtc is null || highest >= FromUtc));

    /// <summary>The slice as a further condition of a WHERE clause, empty for the whole window.</summary>
    internal string Predicate => (FromUtc, ToUtc) switch
    {
        (null, null) => string.Empty,
        (null, { } to) => "\n    AND   (first_execution_time < " + Literal(to) + " OR first_execution_time IS NULL)",
        ({ } from, null) => "\n    AND   first_execution_time >= " + Literal(from),
        ({ } from, { } to) => "\n    AND   first_execution_time >= " + Literal(from) + " AND first_execution_time < " + Literal(to),
    };

    private static string Literal(DateTime at) => "TIMESTAMP '" + at.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";
}

/// <summary>One statement text of a query id, or the id's executions with no text. Executions are null when no snapshot had a count.</summary>
internal sealed record ObjectUsageStatement(string DatabaseName, long? Executions, DateTime? LastExecution, string? Text);

/// <summary>Merges the parts of the statement read by database, query id and text hash. An id has parts in several slices when it ran on several days.</summary>
internal sealed class ObjectUsageStatementMerge(string databaseName)
{
    private readonly Dictionary<string, string> _databases = new(StringComparer.Ordinal);
    private readonly Dictionary<(string Database, long? QueryId, ulong? Hash), Part> _parts = [];

    private sealed class Part
    {
        internal long? Executions { get; set; }

        internal DateTime? LastExecution { get; set; }

        internal string? Text { get; set; }

        internal bool HasText { get; set; }

        internal void Add(long? executions, DateTime? last)
        {
            Executions = executions is null ? Executions : (Executions ?? 0) + executions;
            LastExecution = LastExecution is null || last > LastExecution ? last ?? LastExecution : LastExecution;
        }
    }

    /// <summary>Adds one row of <see cref="LocalDataService.ObjectUsageStatementsSql"/> or its summed days' form.</summary>
    internal void Add(DbDataReader reader)
    {
        var database = reader.GetString(0);
        if (!_databases.TryAdd(database, database))
        {
            database = _databases[database];
        }

        long? queryId = reader.IsDBNull(1) ? null : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
        ulong? hash = reader.IsDBNull(2) ? null : Convert.ToUInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
        if (!_parts.TryGetValue((database, queryId, hash), out var part))
        {
            _parts[(database, queryId, hash)] = part = new Part();
        }

        part.Add(
            reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture),
            reader.IsDBNull(4) ? null : reader.GetDateTime(4));
        part.Text ??= reader.IsDBNull(5) ? null : reader.GetString(5);
        part.HasText |= reader.GetBoolean(6);
    }

    /// <summary>
    /// The database's own statements, and the texts of other databases that mention it. Query Store can reuse an id for another statement
    /// (#14155), so each text of an id is a statement of its own. An id with one text counts its snapshots without text for that text.
    /// </summary>
    internal List<ObjectUsageStatement> Statements()
    {
        var statements = new List<ObjectUsageStatement>();
        foreach (var id in _parts.GroupBy(p => (p.Key.Database, p.Key.QueryId), p => p.Value))
        {
            var own = string.Equals(id.Key.Database, databaseName, StringComparison.Ordinal);
            var parts = id.ToList();
            if (parts.Count(p => p.HasText) > 1)
            {
                statements.AddRange(parts
                    .Where(p => own || p.Text is not null)
                    .Select(p => new ObjectUsageStatement(id.Key.Database, p.Executions, p.LastExecution, p.Text)));
                continue;
            }

            var text = parts.Find(p => p.Text is not null)?.Text;
            if (own || text is not null)
            {
                var sum = new Part();
                parts.ForEach(p => sum.Add(p.Executions, p.LastExecution));
                statements.Add(new ObjectUsageStatement(id.Key.Database, sum.Executions, sum.LastExecution, text));
            }
        }

        return statements;
    }
}
