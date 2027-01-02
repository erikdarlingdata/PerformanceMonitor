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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The rows the plan capture collector returns (#14673), from the real log of a target that writes stderr log files.</summary>
[Collection("pg-log-rotation")]
public sealed class PgPlanCaptureCollectorRowsLiveTests
{
    /// <summary>The first read of a log file larger than the 4 MB window takes the end of the file, and nothing before the window.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheFirstReadOfALargeLog_TakesItsLastPart_AndNothingBefore(bool binary)
    {
        var target = Environment.GetEnvironmentVariable("DARLING_TEST_PG_LOGROTATE");
        Assert.SkipWhen(string.IsNullOrEmpty(target), "Set DARLING_TEST_PG_LOGROTATE to a target started with logging_collector = on.");
        var ct = TestContext.Current.CancellationToken;
        await using var reading = new NpgsqlConnection(target);
        await reading.OpenAsync(ct);
        await using var workload = new NpgsqlConnection(target);
        await workload.OpenAsync(ct);
        var early = "early_" + Guid.NewGuid().ToString("N")[..10];
        var late = "late_" + Guid.NewGuid().ToString("N")[..10];

        /* A fresh file: the server starts a new one at log_rotation_size, 10 MB by default, and the filler must stay in one. */
        await ExecuteAsync(workload, "SELECT pg_catalog.pg_rotate_logfile(); SELECT pg_catalog.pg_sleep(1.2)", ct);
        await ExecuteAsync(workload, "LOAD 'auto_explain'; SET auto_explain.log_format = 'json'; SET compute_query_id = on", ct);
        await LogPlanAsync(workload, early, ct);
        await ReadUntilAsync(reading, early, binary, ct);
        await ExecuteAsync(workload, "DO $$ BEGIN FOR i IN 1..5000 LOOP RAISE LOG '%', repeat('x', 1000); END LOOP; END $$", ct);
        await LogPlanAsync(workload, late, ct);

        var plans = await ReadUntilAsync(reading, late, binary, ct);

        Assert.DoesNotContain(plans, p => p.Contains(early, StringComparison.Ordinal));
    }

    private static async Task LogPlanAsync(NpgsqlConnection connection, string alias, CancellationToken ct)
    {
        await ExecuteAsync(connection, "SET auto_explain.log_min_duration = 0", ct);
        await ExecuteAsync(connection, $"SELECT relname FROM pg_catalog.pg_class AS {alias} LIMIT 1", ct);
        await ExecuteAsync(connection, "SET auto_explain.log_min_duration = -1", ct);
    }

    /// <summary>First reads, each without a resume marker, until one returns the plan that names <paramref name="alias"/>: the server writes its log asynchronously.</summary>
    private static async Task<List<string>> ReadUntilAsync(NpgsqlConnection connection, string alias, bool binary, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            var context = new CollectorContext
            {
                ServerId = 1,
                ServerName = "live-target",
                CollectionTime = DateTime.UtcNow,
                Deltas = new CollectorDeltaCalculator(),
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = connection.PostgreSqlVersion.Major },
                PgReadBinaryFileGranted = binary,
            };
            await using var command = LiveTailQuery.Command(PgPlanCaptureCollector.Instance.BuildQuery(context), connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var plans = (await PgPlanCaptureCollector.Instance.ReadAsync(reader, context, ct)).Select(r => r.PlanJson).ToList();
            if (plans.Exists(p => p.Contains(alias, StringComparison.Ordinal)))
            {
                return plans;
            }

            Assert.True(DateTime.UtcNow < deadline, "no read returned the plan that names " + alias);
            await Task.Delay(200, ct);
        }
    }
}
