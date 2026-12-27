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
    /// Lists the databases and reads each. The limit covers both. When no database answered, the first failure is thrown, or a
    /// <see cref="TimeoutException"/> when time ran out first.
    /// </summary>
    public static async Task<Answer<TRow>> ReadAsync<TRow>(
        Func<CancellationToken, Task<List<string>>> listDatabases,
        Func<string, CancellationToken, Task<List<TRow>>> readDatabase,
        TimeSpan limit,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(listDatabases);
        ArgumentNullException.ThrowIfNull(readDatabase);

        using var timed = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timed.CancelAfter(limit);

        List<string> databases;
        try
        {
            databases = await listDatabases(timed.Token).WaitAsync(timed.Token);
        }
        catch (Exception ex) when (timed.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("The list of databases was not read in time.", ex);
        }

        var answers = new List<TRow>?[databases.Count];
        var failures = new Exception?[databases.Count];
        /* Not disposed: a read that ignores its cancellation still releases its place after this method returned. */
        var places = new SemaphoreSlim(MaxConcurrentDatabases);

        async Task ReadOneAsync(int index)
        {
            try
            {
                await places.WaitAsync(timed.Token);
                try
                {
                    /* WaitAsync, because a driver can take longer than the limit to notice its cancellation. */
                    answers[index] = await readDatabase(databases[index], timed.Token).WaitAsync(timed.Token);
                }
                finally
                {
                    places.Release();
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                failures[index] = ex;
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
        for (var i = 0; i < databases.Count; i++)
        {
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

        if (databases.Count > 0 && notRead.Count == databases.Count)
        {
            if (firstFailure is null or OperationCanceledException || timed.IsCancellationRequested)
            {
                throw new TimeoutException("No database answered in time.", firstFailure);
            }

            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(firstFailure).Throw();
        }

        return new Answer<TRow>(rows, NotReadNote(notRead, databases.Count));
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
