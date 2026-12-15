/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed partial class DarlingSpeedBudgetStateTests
{
    /// <summary>
    /// #11715: a settled store's Query Store reads answer from the interval table, because the service's own fill (<c>QueryStoreIntervalWide</c>, one apply per
    /// collected batch) wrote its coverage ledger. The seed wrote the table directly and left <c>query_store_interval_wide_coverage</c> empty, so
    /// <c>ResolveReadAsync</c> answered the raw tier for every read the harness times. After the seed's steps the busy server has a coverage row that starts at
    /// the window's first hour, and the gate answers the table tier for the 24 hour window.
    /// </summary>
    [Fact]
    public async Task TheSeed_FillsTheQueryStoreWideTableThroughTheService_SoTheGateAnswersTheTableTier_For24Hours()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrWhiteSpace(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string with TimescaleDB.");

        var priorLogging = await PriorLoggingAsync(BaseConnectionString!, ct);
        DarlingSeeded? seeded = null;
        try
        {
            var end = DateTime.UtcNow;
            seeded = await DarlingSpeedBudgetStore.SeedAsync(BaseConnectionString!, end, 0.01, new DarlingSpeedBudgetState(), ct);

            var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);
            await using var connection = new NpgsqlConnection(seeded.ConnectionString);
            await connection.OpenAsync(ct);

            await using var coverage = new NpgsqlCommand(
                "SELECT count(*), min(filled_since), max(applied_through) FROM collect.query_store_interval_wide_coverage WHERE server_id = $1", connection);
            coverage.Parameters.AddWithValue(busy.ServerId);
            await using var reader = await coverage.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            var rows = reader.GetInt64(0);
            var filledSince = reader.IsDBNull(1) ? (DateTime?)null : reader.GetDateTime(1);
            await reader.CloseAsync();

            var report = $"coverage rows {rows}, filled_since {filledSince:o}, seed {seeded.StartUtc:o} to {seeded.EndUtc:o}";
            Assert.True(rows == 1, report);
            Assert.True(filledSince <= seeded.StartUtc.AddHours(1), report);

            /* The 7 day window stays on the raw tier by clause 3 of the gate and is not asserted: the seed holds seven days of the table, so its floor sits inside the
               window and neither raw's floor nor the window's start less the purge edge margin clears it. A settled store keeps the table 10 days. See the PR. */
            var windowEnd = seeded.EndUtc;
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, busy.ServerId, windowEnd - TimeSpan.FromHours(24), windowEnd, null, QueryStoreIntervalWide.TopMinWindow,
                120, NullLogger.Instance, QueryStoreIntervalWide.LegacyRows.Allow, ct);
            Assert.True(plan.UseTable, $"the 24 h window answers raw (decision failed {plan.DecisionFailed} {plan.DecisionFault}): {report}");
        }
        finally
        {
            if (seeded is not null)
            {
                await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
            }

            await RestoreLoggingAsync(BaseConnectionString!, priorLogging);
        }
    }
}
