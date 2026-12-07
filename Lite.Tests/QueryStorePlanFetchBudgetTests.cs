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
}
