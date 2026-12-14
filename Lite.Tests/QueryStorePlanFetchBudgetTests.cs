/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10842: the per-database loop of the live Query Store plan fetch behind get_query_store_regressions. The deadline the tool owns cancels
/// the token, and SqlClient often reports that as an OperationCanceledException. The loop keeps the plans of the databases it already read
/// and names the database it was in and every one it had not reached as reached by the budget. No SQL Server is reached: the test gives the
/// per-database read through its seam.
/// </summary>
public sealed class QueryStorePlanFetchBudgetTests
{
    /// <summary>
    /// #11245: the databases a page's rows span were read one after another, so the fetch took the sum of their round trips. With a width, that many
    /// databases are in flight at once, never more, and the answer is the sequential one. Each read waits until the width's worth of reads has arrived,
    /// so a loop that reads one database at a time never gets there.
    /// </summary>
    [Fact]
    public async Task WithAWidth_ThatManyDatabasesAreReadAtOnce_AndTheAnswerIsTheSequentialOne()
    {
        var planIdsByDatabase = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal);
        for (var d = 1; d <= 7; d++)
            planIdsByDatabase["Db" + d] = new long[] { d * 10, d * 10 + 1 };
        const int width = 3;
        var inFlight = 0;
        var most = 0;
        var arrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<IReadOnlyDictionary<long, string>?> Read(string database, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken token)
        {
            var now = Interlocked.Increment(ref inFlight);
            lock (arrived)
                most = Math.Max(most, now);
            if (now == width)
                arrived.TrySetResult();
            await Task.WhenAny(arrived.Task, Task.Delay(TimeSpan.FromSeconds(10), token));
            await Task.Yield();
            Interlocked.Decrement(ref inFlight);
            if (database == "Db4")
                return null;
            return planIds.ToDictionary(id => id, id => "<plan " + database + " " + id + "/>");
        }

        var concurrent = await LocalDataService.ReadQueryStorePlansAsync(planIdsByDatabase, TimeSpan.FromMinutes(1), Read, CancellationToken.None, width);
        Assert.Equal(width, most);

        var sequential = await LocalDataService.ReadQueryStorePlansAsync(planIdsByDatabase, TimeSpan.FromMinutes(1), Read, CancellationToken.None);
        Assert.Equal(sequential.Plans.OrderBy(p => p.Key).ToList(), concurrent.Plans.OrderBy(p => p.Key).ToList());
        Assert.Equal(sequential.Problems.OrderBy(p => p.Key).ToList(), concurrent.Problems.OrderBy(p => p.Key).ToList());
        Assert.Equal(12, concurrent.Plans.Count);
        Assert.Equal("<plan Db6 61/>", concurrent.Plans[("Db6", 61)]);
        Assert.Contains("not found", concurrent.Problems["Db4"], StringComparison.Ordinal);
    }

    /// <summary>
    /// #11245: when the deadline runs out while two databases are in flight, the plans one of them already returned are kept, the one the
    /// deadline cut and every database not taken yet are named as reached by the budget.
    /// </summary>
    [Fact]
    public async Task WithAWidth_ADeadlineThatRunsOut_KeepsWhatWasRead_AndNamesTheRestAsReachedByTheBudget()
    {
        var planIdsByDatabase = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal)
        {
            ["Db1"] = new long[] { 1 },
            ["Db2"] = new long[] { 2 },
            ["Db3"] = new long[] { 3 },
            ["Db4"] = new long[] { 4 },
        };
        using var deadline = new CancellationTokenSource();
        var both = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cut = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = 0;
        var reads = new List<string>();

        async Task<IReadOnlyDictionary<long, string>?> Read(string database, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken token)
        {
            lock (reads)
                reads.Add(database);
            if (Interlocked.Increment(ref started) == 2)
                both.TrySetResult();
            await both.Task;
            if (database == "Db1")
            {
                /* This one finishes after the deadline has been spent: its plans were read. */
                await cut.Task;
                return new Dictionary<long, string> { [1] = "<plan1/>" };
            }

            deadline.Cancel();
            cut.TrySetResult();
            throw new OperationCanceledException(token);
        }

        var result = await LocalDataService.ReadQueryStorePlansAsync(planIdsByDatabase, TimeSpan.FromMinutes(1), Read, deadline.Token, 2);

        Assert.Equal(new[] { "Db1", "Db2" }, reads.OrderBy(r => r).ToList());
        Assert.Equal("<plan1/>", Assert.Single(result.Plans).Value);
        Assert.False(result.Problems.ContainsKey("Db1"));
        Assert.Contains("while this database was being read", result.Problems["Db2"], StringComparison.Ordinal);
        Assert.Contains("before this database was read", result.Problems["Db3"], StringComparison.Ordinal);
        Assert.Contains("before this database was read", result.Problems["Db4"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACancelledRead_KeepsThePlansAlreadyRead_AndNamesTheDatabaseInFlightAndTheRestAsReachedByTheBudget()
    {
        var planIdsByDatabase = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal)
        {
            ["FirstDb"] = new long[] { 1, 2 },
            ["SecondDb"] = new long[] { 3 },
            ["ThirdDb"] = new long[] { 4 },
        };
        using var deadline = new CancellationTokenSource();
        var reads = new List<string>();

        Task<IReadOnlyDictionary<long, string>?> Read(string database, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken token)
        {
            reads.Add(database);
            if (database == "FirstDb")
                return Task.FromResult<IReadOnlyDictionary<long, string>?>(new Dictionary<long, string> { [1] = "<plan1/>", [2] = "<plan2/>" });

            /* The tool's deadline runs out while the second database is being read. */
            deadline.Cancel();
            throw new OperationCanceledException(token);
        }

        var result = await LocalDataService.ReadQueryStorePlansAsync(planIdsByDatabase, TimeSpan.FromMinutes(1), Read, deadline.Token);

        Assert.Equal(new[] { "FirstDb", "SecondDb" }, reads);
        Assert.Equal(2, result.Plans.Count);
        Assert.Equal("<plan1/>", result.Plans[("FirstDb", 1)]);
        Assert.Equal("<plan2/>", result.Plans[("FirstDb", 2)]);
        Assert.False(result.Problems.ContainsKey("FirstDb"));
        Assert.Contains("budget", result.Problems["SecondDb"], StringComparison.Ordinal);
        Assert.Contains("budget", result.Problems["ThirdDb"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task ASqlExceptionRaisedWhileTheDeadlineIsSpent_IsTheBudget_NotAReadFailure()
    {
        var planIdsByDatabase = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal)
        {
            ["FirstDb"] = new long[] { 1 },
            ["SecondDb"] = new long[] { 2 },
        };
        using var deadline = new CancellationTokenSource();

        Task<IReadOnlyDictionary<long, string>?> Read(string database, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken token)
        {
            if (database == "FirstDb")
            {
                /* SqlClient reports the cancelled command as a timeout SqlException. */
                deadline.Cancel();
                throw SqlExceptionWith("Execution Timeout Expired.");
            }

            throw new InvalidOperationException("not reached");
        }

        var result = await LocalDataService.ReadQueryStorePlansAsync(planIdsByDatabase, TimeSpan.FromMinutes(1), Read, deadline.Token);

        Assert.Empty(result.Plans);
        foreach (var database in new[] { "FirstDb", "SecondDb" })
        {
            Assert.Contains("budget", result.Problems[database], StringComparison.Ordinal);
            Assert.DoesNotContain("could not be read", result.Problems[database], StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task ASqlExceptionWhileTheDeadlineIsLive_NamesTheDatabase_WithTheMessageCutShort_AndTheNextDatabaseIsStillRead()
    {
        var planIdsByDatabase = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal)
        {
            ["FirstDb"] = new long[] { 1 },
            ["SecondDb"] = new long[] { 2 },
        };
        var longMessage = "Login failed for user 'secret_login'." + new string('x', 400) + "TAIL";

        Task<IReadOnlyDictionary<long, string>?> Read(string database, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken token) =>
            database == "FirstDb"
                ? throw SqlExceptionWith(longMessage)
                : Task.FromResult<IReadOnlyDictionary<long, string>?>(new Dictionary<long, string> { [2] = "<plan2/>" });

        var result = await LocalDataService.ReadQueryStorePlansAsync(planIdsByDatabase, TimeSpan.FromMinutes(1), Read, CancellationToken.None);

        Assert.Equal("<plan2/>", result.Plans[("SecondDb", 2)]);
        var problem = result.Problems["FirstDb"];
        Assert.Contains("could not be read", problem, StringComparison.Ordinal);
        Assert.DoesNotContain("TAIL", problem, StringComparison.Ordinal);
        Assert.False(result.Problems.ContainsKey("SecondDb"));
    }

    /// <summary>
    /// #11245: an extra connection's open is slow. The first connection is open already, so its worker reads every database and the fetch
    /// answers while the extra open is still pending. The open here never completes on its own: only the end of the fetch cancels it, as a
    /// real open is cancelled. A fetch that waited for the extra opens before it read would never get to the first read.
    /// </summary>
    [Fact]
    public async Task AnExtraConnectionThatIsStillOpening_DoesNotDelayTheReadsOnTheFirstConnection()
    {
        var planIdsByDatabase = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal)
        {
            ["Db1"] = new long[] { 1 },
            ["Db2"] = new long[] { 2 },
            ["Db3"] = new long[] { 3 },
        };
        var extraOpens = 0;

        Task<IReadOnlyDictionary<long, string>?> Read(string database, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken token) =>
            Task.FromResult<IReadOnlyDictionary<long, string>?>(planIds.ToDictionary(id => id, id => "<plan " + id + "/>"));

        async Task<LocalDataService.QueryStoreDatabasePlanRead> Start(int worker, CancellationToken token)
        {
            if (worker == 0)
                return Read;
            Interlocked.Increment(ref extraOpens);
            await Task.Delay(Timeout.Infinite, token);
            return Read;
        }

        var result = await LocalDataService.ReadQueryStorePlansAsync(planIdsByDatabase, TimeSpan.FromMinutes(1), Start, CancellationToken.None, 3)
            .WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(2, extraOpens);
        Assert.Equal(3, result.Plans.Count);
        Assert.Equal("<plan 2/>", result.Plans[("Db2", 2)]);
        Assert.Empty(result.Problems);
    }

    /// <summary>
    /// #11245: an extra connection whose open is cancelled, or fails for any reason, ends that worker only. The fetch is not faulted, and no
    /// database is named as out of budget, because the budget did not run out.
    /// </summary>
    [Fact]
    public async Task AnExtraConnectionWhoseOpenFails_EndsThatWorkerOnly_AndNoDatabaseIsOutOfBudget()
    {
        var planIdsByDatabase = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal)
        {
            ["Db1"] = new long[] { 1 },
            ["Db2"] = new long[] { 2 },
            ["Db3"] = new long[] { 3 },
            ["Db4"] = new long[] { 4 },
        };

        Task<IReadOnlyDictionary<long, string>?> Read(string database, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken token) =>
            Task.FromResult<IReadOnlyDictionary<long, string>?>(planIds.ToDictionary(id => id, id => "<plan " + id + "/>"));

        Task<LocalDataService.QueryStoreDatabasePlanRead> Start(int worker, CancellationToken token) =>
            worker switch
            {
                0 => Task.FromResult<LocalDataService.QueryStoreDatabasePlanRead>(Read),
                1 => Task.FromException<LocalDataService.QueryStoreDatabasePlanRead>(new OperationCanceledException()),
                2 => Task.FromException<LocalDataService.QueryStoreDatabasePlanRead>(SqlExceptionWith("Login timeout expired.")),
                _ => Task.FromException<LocalDataService.QueryStoreDatabasePlanRead>(new InvalidOperationException("the pool is exhausted")),
            };

        var result = await LocalDataService.ReadQueryStorePlansAsync(planIdsByDatabase, TimeSpan.FromMinutes(1), Start, CancellationToken.None, 4);

        Assert.Equal(4, result.Plans.Count);
        Assert.Empty(result.Problems);
    }

    /// <summary>SqlException has no public constructor: an instance without one, carrying the message a server would send.</summary>
    private static SqlException SqlExceptionWith(string message)
    {
        var ex = (SqlException)RuntimeHelpers.GetUninitializedObject(typeof(SqlException));
        typeof(Exception).GetField("_message", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(ex, message);
        return ex;
    }
}
