/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the
   shared one. */

public sealed class DarlingDeltaSeedEveryFamilyTests
{
    /// <summary>
    /// Every delta family is read back after a restart (#3540): a family that is not seeded takes the first-sighting
    /// path and stores one interval of quiet per restart. One row per family, each under its own server, so a baseline
    /// under a server can only have come from that family's table.
    /// </summary>
    [Fact]
    public async Task Seed_EveryDeltaFamily_HasABaselineAfterARestart()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(connectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        var searchPath = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString;
        var families = CollectorDeltaCalculator.DeltaFamilyCollectors.Select(f => CollectorCatalog.Find(f)!).ToArray();
        await using var store = new NpgsqlConnection(searchPath);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);

        for (var i = 0; i < families.Length; i++)
        {
            var columns = new List<(string Name, string Type)>();
            await using (var read = new NpgsqlCommand(
                "SELECT column_name::text, data_type::text FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = $1 ORDER BY ordinal_position", store))
            {
                read.Parameters.AddWithValue(families[i].TargetTable);
                await using var reader = await read.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    columns.Add((reader.GetString(0), reader.GetString(1)));
                }
            }

            var values = columns.Select(c =>
                c.Name == "server_id" ? (-700000 - i).ToString(System.Globalization.CultureInfo.InvariantCulture)
                : c.Type.StartsWith("timestamp", StringComparison.Ordinal) ? "(now() AT TIME ZONE 'UTC') - INTERVAL '1 minute'"
                : c.Type is "text" or "character varying" ? "'x'"
                : c.Type == "bytea" ? "decode('01', 'hex')"
                : c.Type == "boolean" ? "false"
                : "1");
            await using var insert = new NpgsqlCommand(
                $"INSERT INTO {families[i].TargetTable} ({string.Join(", ", columns.Select(c => c.Name))}) VALUES ({string.Join(", ", values)})", store);
            await insert.ExecuteNonQueryAsync(ct);
        }

        var deltas = new DarlingDeltaCalculator();
        await using (var postgres = NpgsqlDataSource.Create(searchPath))
        {
            await deltas.SeedFromStoreAsync(postgres, null, ct);
        }

        var cache = (IDictionary)typeof(CollectorDeltaCalculator).GetField("_cache", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(deltas)!;
        var unseeded = families.Where((_, i) => cache[-700000 - i] is not ICollection { Count: > 0 }).Select(d => d.Name).ToArray();
        Assert.True(unseeded.Length == 0, "No baseline was seeded for: " + string.Join(", ", unseeded));
    }
}
