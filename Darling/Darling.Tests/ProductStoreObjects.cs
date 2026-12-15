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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The product's own store objects, shared by the tests that need a store as the service builds it (#3908, #11715):
/// <see cref="DarlingStoreUpgradeTests"/> builds its pre-upgrade fixture with it and <see cref="DarlingSpeedBudgetStore"/> builds
/// the speed-budget store with it.
/// </summary>
internal static class ProductStoreObjects
{
    /// <summary>
    /// The product's own store objects, built the way the worker's start path builds them (#3908): the migrations,
    /// TimescaleDB enabled where the product enables it, then <see cref="DarlingWorker.StoreObjectConvergence"/>
    /// in its order. Every step has to succeed: a fixture missing a policy would let an upgrade that breaks it
    /// pass. The walk ends on the outcome the list exists for, <see cref="AssertEveryDeclaredAggregateExistsAsync"/>,
    /// because the aggregate step isolates its failures per aggregate (a warning, never a throw) and the loop
    /// would otherwise carry on to a store that looks healthy minus one rollup. <paramref name="leaveOutStep"/>
    /// names one step of the list to skip, so a test can show that assertion failing on a list that is short of it.
    /// </summary>
    internal static async Task BuildAsync(
        string ownerConnectionString, CancellationToken cancellationToken, string? leaveOutStep = null)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(ownerConnectionString)
        {
            SearchPath = PgSchemaGenerator.SearchPath,
            Pooling = false,
            CommandTimeout = 600,
        }.ConnectionString;

        await using (var migrations = new NpgsqlConnection(connectionString))
        {
            await migrations.OpenAsync(cancellationToken);
            await PgMigrations.MigrateAsync(migrations, NullLogger.Instance, cancellationToken);
        }

        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, NullLogger.Instance, cancellationToken),
            "TimescaleDB could not be enabled on the fixture store.");

        /* Found by name, so a renamed step fails here with the reason instead of being quietly left in. */
        var steps = DarlingWorker.StoreObjectConvergence.Where(step => step.Name != leaveOutStep).ToList();
        Assert.True(
            DarlingWorker.StoreObjectConvergence.Count - steps.Count == (leaveOutStep is null ? 0 : 1),
            $"The convergence list has no one step named '{leaveOutStep}'.");

        var aggregatesReady = -1;
        foreach (var step in steps)
        {
            var count = await step.EnsureAsync(connection, NullLogger.Instance, cancellationToken);
            if (step.Name == AggregateStepName)
            {
                aggregatesReady = count;
            }
        }

        await AssertEveryDeclaredAggregateExistsAsync(connection, aggregatesReady, cancellationToken);
    }

    /// <summary>The convergence step that returns how many continuous aggregates it built.</summary>
    private const string AggregateStepName = "continuous aggregates";

    /// <summary>
    /// Every continuous aggregate the product declares is in <c>timescaledb_information.continuous_aggregates</c>,
    /// and the aggregate step's own count says it built all of them. The expected set is the lists
    /// <see cref="TimescaleSupport.EnsureContinuousAggregatesAsync"/> concatenates, never a number written here,
    /// so an aggregate is covered the day it is declared; a sixth list added to that sweep and not here moves its
    /// count off this one and fails the second check. The names come first, because "collection_health_hourly is
    /// missing" is the failure a reader can act on.
    /// </summary>
    private static async Task AssertEveryDeclaredAggregateExistsAsync(
        NpgsqlConnection connection, int aggregatesReady, CancellationToken cancellationToken)
    {
        var declared = TimescaleSupport.HourlyAggregates.Select(a => a.View)
            .Concat(TimescaleSupport.DailyAggregates.Select(a => a.View))
            .Concat(TimescaleSupport.BaselineAggregates.Select(a => a.View))
            .Concat(TimescaleSupport.OffGridAggregates.Select(a => a.View))
            .Concat(TimescaleSupport.FrozenRollupAggregates.Select(a => a.View))
            .ToList();

        var listed = await ScalarStringAsync(
            connection,
            "SELECT COALESCE(string_agg(view_name, ',' ORDER BY view_name), '') FROM timescaledb_information.continuous_aggregates " +
            $"WHERE view_schema = '{PgSchemaGenerator.CollectSchema}'",
            cancellationToken);
        var present = (listed ?? string.Empty).Split(',', StringSplitOptions.RemoveEmptyEntries).ToHashSet(StringComparer.Ordinal);

        var missing = declared.Where(view => !present.Contains(view)).ToList();
        Assert.True(
            missing.Count == 0,
            $"{missing.Count} of the {declared.Count} declared continuous aggregates are missing after the store-object walk: {string.Join(", ", missing)}.");
        Assert.True(
            aggregatesReady == declared.Count,
            $"The '{AggregateStepName}' step reported {aggregatesReady} ready (-1 means the list has no such step); the declared lists hold {declared.Count}.");
    }

    private static async Task<string?> ScalarStringAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }
}
