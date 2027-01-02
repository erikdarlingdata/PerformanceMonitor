/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The rows the replication stats collector returns (#14673), from a stand-in replication view.</summary>
/* #1776 own-store: the test makes its own database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class PgReplicationStatsCollectorRowsLiveTests
{
    [Fact]
    public async Task BackendStart_IsUtc_InASessionWithAnotherTimeZone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, """
            SET TimeZone = 'Asia/Tokyo';
            CREATE SCHEMA stand_in;
            CREATE TABLE stand_in.pg_stat_replication (LIKE pg_catalog.pg_stat_replication);
            INSERT INTO stand_in.pg_stat_replication (application_name, backend_start) VALUES ('standby', clock_timestamp());
            """, ct);
        var started = await UtcInstantAsync(connection, "SELECT backend_start FROM stand_in.pg_stat_replication", ct);

        var sql = PgReplicationStatsCollector.BuildQueryText(isAurora: false)
            .Replace("pg_catalog.pg_stat_replication ", "stand_in.pg_stat_replication ", StringComparison.Ordinal);
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var row = Assert.Single(await PgReplicationStatsCollector.Instance.ReadAsync(reader, null!, ct));

        AssertNaiveUtc(started, row.BackendStart);
    }
}
