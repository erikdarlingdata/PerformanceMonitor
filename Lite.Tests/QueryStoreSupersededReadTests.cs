/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #11757: the Query Store by Duration grid read of a pass a newer request superseded stops. A token that fired before the read
/// starts throws <see cref="OperationCanceledException"/> and the read issues no statement.
/// </summary>
public sealed class QueryStoreSupersededReadTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public QueryStoreSupersededReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    [Fact]
    public async Task TheTopRead_WithATokenAlreadyFired_ThrowsBeforeItIssuesAStatement_AndALiveTokenReads()
    {
        var statements = 0;
        var service = new LocalDataService(_duckDb) { CommandCreated = () => Interlocked.Increment(ref statements) };

        using var fired = new CancellationTokenSource();
        await fired.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => service.GetQueryStoreTopQueriesAsync(11757, hoursBack: 1, ct: fired.Token));
        Assert.Equal(0, Volatile.Read(ref statements));

        /* The same read with a live token runs its statements, so the zero above is the token's doing and not a read that never reaches the store. */
        var rows = await service.GetQueryStoreTopQueriesAsync(11757, hoursBack: 1, ct: TestContext.Current.CancellationToken);
        Assert.Empty(rows);
        Assert.True(Volatile.Read(ref statements) > 0);

        service.CommandCreated = null;
    }
}
