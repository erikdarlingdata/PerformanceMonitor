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
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class seeds its own database on the DARLING_TEST_PG cluster (DarlingSpeedBudgetStore.SeedAsync) and drops it
   through LiveStoreCleanup.RunOwnedAsync. #11715 phase 2. */

/// <summary>
/// The first-call pass keeps the seeded store current (<see cref="DarlingSpeedBudgetTopUp"/>) against a store seeded to end 90 minutes before now,
/// the gap the pass finds at scale 1.0 between the seed's end and the clock.
/// </summary>
public sealed class DarlingSpeedBudgetTopUpTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<List<object?[]>> QueryAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await using var reader = await command.ExecuteReaderAsync();
        var result = new List<object?[]>();
        while (await reader.ReadAsync())
        {
            var row = new object[reader.FieldCount];
            reader.GetValues(row);
            result.Add(row.Select(v => v is DBNull ? null : v).ToArray());
        }

        return result;
    }

    [Fact]
    public async Task ATopUp_CopiesTheNewestCollectionOfEachServerToNow_WithTheCountersUnchanged_AndOnlyWhenMoreThanFiveMinutesPassed()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string with TimescaleDB.");
        var ct = TestContext.Current.CancellationToken;
        var seedEnd = DateTime.UtcNow.AddMinutes(-90);
        /* The top-up looks for each table's newest collection in the seed's last two days. The tag and schema version step fills no table that only it fills and the top-up copies. */
        var subset = new DarlingSeedSubset { Days = 2, TagsAndSchemaVersions = false };
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(BaseConnectionString!, seedEnd, 0.01, phases: null, ct, subset);
        var bodySucceeded = false;
        try
        {
            var cs = seeded.ConnectionString;
            var clock = DateTime.UtcNow;
            clock = new DateTime(clock.Ticks - clock.Ticks % 10, DateTimeKind.Utc);
            var topUp = new DarlingSpeedBudgetTopUp(() => clock);

            /* The gap: nothing in the store is newer than the seed's end. */
            var staleSince = seedEnd.AddMinutes(1);
            Assert.Equal(0L, Convert.ToInt64((await QueryAsync(cs, $"SELECT count(*) FROM collect.wait_stats WHERE collection_time > '{staleSince:yyyy-MM-dd HH:mm:ss}'"))[0][0]));

            /* No table the top-up copies holds a collection after the seed's end, or the top-up would copy that one and not the newest real one. The minute covers the last attention run, stored two seconds after the end. */
            var timed = await QueryAsync(cs,
                @"SELECT DISTINCT ON (c.table_name) c.table_name, c.column_name
                  FROM information_schema.columns c
                  JOIN timescaledb_information.hypertables h ON h.hypertable_schema = c.table_schema AND h.hypertable_name = c.table_name
                  WHERE c.table_schema = 'collect' AND c.column_name IN ('collection_time', 'capture_time')
                  ORDER BY c.table_name, c.column_name DESC");
            Assert.NotEmpty(timed);
            var late = await QueryAsync(cs, string.Join(" UNION ALL ", timed.Select(t =>
                $"SELECT '{t[0]}' WHERE EXISTS (SELECT 1 FROM collect.\"{t[0]}\" WHERE \"{t[1]}\" > TIMESTAMP '{staleSince:yyyy-MM-dd HH:mm:ss}')")));
            Assert.Empty(late.Select(r => r[0]));

            /* A wait_stats collection before the top-up: the cumulative counters of the newest one, per server. */
            var before = await QueryAsync(cs,
                @"SELECT server_id, count(*), sum(waiting_tasks_count), sum(wait_time_ms)
                  FROM collect.wait_stats w
                  WHERE collection_time = (SELECT max(collection_time) FROM collect.wait_stats x WHERE x.server_id = w.server_id)
                  GROUP BY server_id ORDER BY server_id");
            Assert.NotEmpty(before);

            /* The seed writes sweep runs of its own (a week of them), so the top-up's are counted against what the store held before it. */
            var sweepsBefore = Convert.ToInt64((await QueryAsync(cs, "SELECT count(*) FROM collect.fleet_sweep_runs"))[0][0]);

            Assert.True(await topUp.TopUpIfDueAsync(cs, seeded.EndUtc, ct));
            Assert.Equal(1, topUp.Runs);

            /* The newest collection of each server is at now, with the same rows and the same counters: no jump. */
            var nowText = clock.ToString("yyyy-MM-dd HH:mm:ss.ffffff", System.Globalization.CultureInfo.InvariantCulture);
            var after = await QueryAsync(cs,
                $@"SELECT server_id, count(*), sum(waiting_tasks_count), sum(wait_time_ms)
                   FROM collect.wait_stats WHERE collection_time = TIMESTAMP '{nowText}'
                   GROUP BY server_id ORDER BY server_id");
            Assert.Equal(before.Select(Join).ToArray(), after.Select(Join).ToArray());

            /* A SUCCESS collection_log row at now for each collector and server the seed logged. */
            var logged = await QueryAsync(cs,
                $@"SELECT (SELECT count(*) FROM (SELECT DISTINCT server_id, collector_name FROM collect.collection_log WHERE collection_time < TIMESTAMP '{nowText}') d),
                          (SELECT count(*) FROM collect.collection_log WHERE collection_time = TIMESTAMP '{nowText}' AND status = 'SUCCESS')");
            Assert.True(Convert.ToInt64(logged[0][0]) > 0);
            Assert.Equal(logged[0][0], logged[0][1]);

            /* The reads whose rows no per-server table holds (#11715): two attention runs a minute apart (get_client_timeouts answers from two runs), a store
               connection sample (get_store_connections reads the last hour) and a sweep with a verdict for each server (get_sweep_reports reads the sweep runs). */
            var attentionRuns = await QueryAsync(cs,
                $"SELECT count(DISTINCT collection_time) FROM collect.collection_log WHERE collector_name = 'attention' AND collection_time >= TIMESTAMP '{nowText}' - INTERVAL '1 minute'");
            Assert.True(Convert.ToInt64(attentionRuns[0][0]) >= 2, "The top-up left fewer than two attention runs in the last minute.");
            var connections = await QueryAsync(cs, $"SELECT count(*) FROM collect.store_connection_slots WHERE sample_time = TIMESTAMP '{nowText}'");
            Assert.Equal(1L, Convert.ToInt64(connections[0][0]));
            var sweep = await QueryAsync(cs,
                $@"SELECT (SELECT count(*) FROM collect.fleet_sweep_runs WHERE swept_at = TIMESTAMP '{nowText}'),
                          (SELECT count(*) FROM collect.fleet_sweep_server_verdicts v JOIN collect.fleet_sweep_runs r ON r.sweep_id = v.sweep_id WHERE r.swept_at = TIMESTAMP '{nowText}')");
            Assert.Equal(1L, Convert.ToInt64(sweep[0][0]));
            Assert.True(Convert.ToInt64(sweep[0][1]) > 0, "The sweep has no server verdict.");

            /* #11775: the collector writes the summary rows beside each raw batch and the duration trends read them in place of the raw rows, so a collection copied to
               now carries its row, or the trends would fall back to the raw rows for the whole window. */
            foreach (var (raw, summary) in new[] { ("collect.query_stats", "collect.query_stats_collection"), ("collect.procedure_stats", "collect.procedure_stats_totals") })
            {
                var rawRows = Convert.ToInt64((await QueryAsync(cs, $"SELECT count(*) FROM {raw} WHERE collection_time = TIMESTAMP '{nowText}'"))[0][0]);
                var summaryRows = Convert.ToInt64((await QueryAsync(cs, $"SELECT COALESCE(sum({(raw.EndsWith("query_stats", StringComparison.Ordinal) ? "n" : "row_count")}), 0) FROM {summary} WHERE collection_time = TIMESTAMP '{nowText}'"))[0][0]);
                Assert.True(rawRows > 0, $"The top-up wrote no {raw} rows at now.");
                Assert.Equal(rawRows, summaryRows);
            }

            /* Within five minutes there is no second top-up, and past five minutes there is. */
            clock = clock.AddMinutes(4);
            Assert.False(await topUp.TopUpIfDueAsync(cs, seeded.EndUtc, ct));
            clock = clock.AddMinutes(2);
            Assert.True(await topUp.TopUpIfDueAsync(cs, seeded.EndUtc, ct));
            Assert.Equal(2, topUp.Runs);
            Assert.Equal(sweepsBefore + 2, Convert.ToInt64((await QueryAsync(cs, "SELECT count(*) FROM collect.fleet_sweep_runs"))[0][0]));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () => DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None));
        }
    }

    private static string Join(object?[] row) => string.Join("|", row.Select(v => Convert.ToString(v, System.Globalization.CultureInfo.InvariantCulture)));
}
