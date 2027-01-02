/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The rows the database statistics collector returns (#14673), from a throwaway database.</summary>
[Collection("live-postgres")]
public sealed class PgDatabaseStatsCollectorRowsLiveTests
{
    [Fact]
    public async Task StatsReset_IsUtc_InASessionWithAnotherTimeZone()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, "SET TimeZone = 'Asia/Tokyo'", ct);
        await ExecuteAsync(connection, "SELECT pg_stat_reset()", ct);
        var reset = await UtcInstantAsync(connection, "SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()", ct);

        var rows = await CollectAsync(PgDatabaseStatsCollector.Instance, connection, connection.PostgreSqlVersion.Major, ct);

        AssertNaiveUtc(reset, rows.Single(r => r.DatabaseName == connection.Database).StatsReset);
    }
}
