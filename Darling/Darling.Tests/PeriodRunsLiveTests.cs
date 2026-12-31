/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#14229: the ranges of <see cref="PeriodRuns"/> keep exactly the periods they stand for.</summary>
[Collection("live-postgres")]
public sealed class PeriodRunsLiveTests
{
    private static readonly DateTime First = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    [Theory]
    [InlineData(1, new int[0])]
    [InlineData(1, new[] { 5 })]
    [InlineData(1, new[] { 3, 4, 5, 6 })]
    [InlineData(1, new[] { 0, 1, 2, 4, 5, 9 })]
    [InlineData(1, new[] { 9, 2, 1, 2, 10 })]
    [InlineData(1, new[] { 0, 2, 4, 6, 8, 10, 12, 14 })]
    [InlineData(1, new[] { 0, 2, 4, 6, 8, 10, 12, 14, 16 })]
    [InlineData(24, new[] { 0, 1, 3 })]
    public async Task TheRead_KeepsThePeriodsAskedFor_AndNoOther(int hours, int[] periods)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the period predicate.");
        var ct = TestContext.Current.CancellationToken;
        var length = TimeSpan.FromHours(hours);
        var asked = periods.Select(i => First + (i * length)).ToArray();

        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            $"SELECT coalesce(array_agg(p ORDER BY p), '{{}}') FROM generate_series($1, $1 + 20 * $2, $2) AS p WHERE {PeriodRuns.Predicate("p", 3, asked, length)}", connection);
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = First });
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { TypedValue = length });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = PeriodRuns.Values(asked, length) });

        Assert.Equal(asked.Distinct().Order(), (DateTime[])(await command.ExecuteScalarAsync(ct))!);
    }
}
