/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A live read of every database of an Azure SQL Database server inside one time limit (#13661). Somebody waits for the answer, so a few
/// databases are read at the same time, and the ones that failed or did not answer in time are named instead of failing the rest.
/// </summary>
public static class AzureLiveRead
{
    /// <summary>The most databases read at the same time, so a large server does not get a connection for each at once.</summary>
    public const int MaxConcurrentDatabases = 8;

    private const int NamesInNote = 3;

    /// <summary>The rows of the databases that answered, in list order, and what to say about the others (null when all answered).</summary>
    public sealed record Answer<TRow>(List<TRow> Rows, string? Note);

    /// <summary>
    /// Lists the databases and reads each. The limit covers both. When no database answered, the first one that refused by itself is thrown,
    /// or a <see cref="TimeoutException"/> when none did before time ran out. <paramref name="timeProvider"/> measures the limit, null for the system clock.
    /// </summary>
    public static async Task<Answer<TRow>> ReadAsync<TRow>(
        Func<CancellationToken, Task<List<string>>> listDatabases,
        Func<string, CancellationToken, Task<List<TRow>>> readDatabase,
        TimeSpan limit,
        TimeProvider? timeProvider,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(listDatabases);
        ArgumentNullException.ThrowIfNull(readDatabase);

        using var timer = new CancellationTokenSource(limit, timeProvider ?? TimeProvider.System);
        using var timed = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timer.Token);

        List<string> databases;
        try
        {
            databases = await WithinLimitAsync(listDatabases(timed.Token), timed.Token);
        }
        catch (Exception ex) when (timed.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("The list of databases was not read in time.", ex);
        }

        var answers = new List<TRow>?[databases.Count];
        var failures = new Exception?[databases.Count];
        var skipped = new bool[databases.Count];
        /* Not disposed: a read that ignores its cancellation still releases its place after this method returned. */
        var places = new SemaphoreSlim(MaxConcurrentDatabases);

        async Task ReadOneAsync(int index)
        {
            try
            {
                await places.WaitAsync(timed.Token);
                try
                {
                    answers[index] = await WithinLimitAsync(readDatabase(databases[index], timed.Token), timed.Token);
                }
                finally
                {
                    places.Release();
                }
            }
            catch (Exception ex) when (AzureGrantFanout.IsMastersMissingGrant(databases[index], ex))
            {
                /* As in a scheduled run (#10202): master has no user objects to hide, so this is not a database without an answer. */
                skipped[index] = true;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                /* A driver can report its cancellation as an error of its own, so whatever fails after the limit counts as out of time. */
                failures[index] = timed.IsCancellationRequested && ex is not OperationCanceledException ? new OperationCanceledException(ex.Message, ex) : ex;
            }
        }

        var reads = new Task[databases.Count];
        for (var i = 0; i < reads.Length; i++)
        {
            reads[i] = ReadOneAsync(i);
        }

        await Task.WhenAll(reads);
        cancellationToken.ThrowIfCancellationRequested();

        var rows = new List<TRow>();
        var notRead = new List<string>();
        Exception? firstFailure = null;
        var asked = 0;
        for (var i = 0; i < databases.Count; i++)
        {
            if (skipped[i])
            {
                continue;
            }

            asked++;
            if (answers[i] is { } answer)
            {
                rows.AddRange(answer);
                continue;
            }

            notRead.Add(databases[i]);
            if (failures[i] is { } failure && (firstFailure is null || firstFailure is OperationCanceledException))
            {
                firstFailure = failure;
            }
        }

        if (asked > 0 && notRead.Count == asked)
        {
            if (firstFailure is null or OperationCanceledException)
            {
                throw new TimeoutException("No database answered in time.", firstFailure);
            }

            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(firstFailure).Throw();
        }

        return new Answer<TRow>(rows, NotReadNote(notRead, asked));
    }

    /// <summary>
    /// Waits no longer than the limit, because a driver can take longer to notice its cancellation. An abandoned read's later failure
    /// is observed, so it does not reach the host's unobserved exception log.
    /// </summary>
    private static Task<T> WithinLimitAsync<T>(Task<T> read, CancellationToken limit)
    {
        _ = read.ContinueWith(
            static failed => _ = failed.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return read.WaitAsync(limit);
    }

    /// <summary>
    /// Drops the plans past <paramref name="maxChars"/>, counted over the rows of all databases in the order given. The row that crosses
    /// the limit keeps its plan, as in a scheduled pass.
    /// </summary>
    public static void LimitPlans<TRow>(IEnumerable<TRow> rows, Func<TRow, long> planChars, Action<TRow> dropPlan, long maxChars)
    {
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(planChars);
        ArgumentNullException.ThrowIfNull(dropPlan);
        long held = 0;
        foreach (var row in rows)
        {
            if (held > maxChars)
            {
                dropPlan(row);
            }
            else
            {
                held += planChars(row);
            }
        }
    }

    /// <summary>Names the databases a live read has no rows of. Null when there is none.</summary>
    public static string? NotReadNote(IReadOnlyList<string> notRead, int total)
    {
        ArgumentNullException.ThrowIfNull(notRead);
        if (notRead.Count == 0)
        {
            return null;
        }

        var named = new List<string>();
        for (var i = 0; i < notRead.Count && i < NamesInNote; i++)
        {
            named.Add(notRead[i]);
        }

        var more = notRead.Count > NamesInNote
            ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" and {notRead.Count - NamesInNote:N0} more")
            : "";
        return string.Create(
            System.Globalization.CultureInfo.InvariantCulture,
            $"{notRead.Count:N0} of {CountText.Plural(total, "database")} could not be read in time or refused the read: {string.Join(", ", named)}{more}.");
    }
}
