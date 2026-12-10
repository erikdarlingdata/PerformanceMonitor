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
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10216: the hourly collection log rollup recomputes the last two closed hours of every (server, collector) pair on every pass, and writes
/// only the recomputed rows that are new or whose values differ from the stored row. These run the real statement against a live store:
/// a pass over unchanged rows writes none and every stored row keeps its xmin, a late raw row rewrites only its own pair's row with the values
/// a full recompute gives, a difference in any one value column is seen, a newly closed hour is inserted, catch-up hours still fill, and after
/// the same passes the table equals the one an upsert of every recomputed row leaves, row for row. The pass reports the rows it recomputed and
/// the rows it wrote apart.
/// </summary>
/* #1776 own-store: each live test mints its own scratch databases, so no other class's rows shape what the pass rolls up. */
[Collection("live-postgres")]
public sealed class CollectionLogHourlySkipUnchangedLiveTests
{
    private const int ServerId = -10216101;
    private const string ServerName = "collection-log-hourly-skip";

    /// <summary>The pass's clock in every test: half past noon, so 12:00 is the open hour, 11:00 and 10:00 are the two recomputed hours.</summary>
    private static readonly DateTime Now = new(2026, 10, 1, 12, 30, 0, DateTimeKind.Utc);

    private static readonly DateTime CurrentHour = new(2026, 10, 1, 12, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Run(string Collector, DateTime Time, string Status, int? DurationMs, int? Rows = null, string? Error = null);

    /// <summary>
    /// The upsert of every recomputed row: the pass's own recompute (<see cref="CollectionLogHourly.RecomputeCtesSql"/>) with each recomputed row
    /// written. It is the reference the skipping pass is compared with, and the control that shows the xmin check sees a rewrite.
    /// </summary>
    private static readonly string EveryRowUpsertSql = $@"
WITH {CollectionLogHourly.RecomputeCtesSql}
INSERT INTO collect.collection_log_hourly (server_id, collector_name, hour_start, {CollectionLogHourly.ValueColumns})
SELECT r.*
FROM rolled AS r
ON CONFLICT (server_id, collector_name, hour_start) DO UPDATE
SET {string.Join(", ", CollectionLogHourly.ValueColumns.Split(',').Select(c => c.Trim()).Select(c => $"{c} = EXCLUDED.{c}"))};";

    /// <summary>Two runs of each of three collectors in each of the three hours 09:00, 10:00 and 11:00: nine pairs, six of them in the recomputed hours.
    /// Beta has an error and a note, gamma has no durations, so nullable columns hold NULL in some rows and a value in others.</summary>
    private static List<Run> BaseRuns()
    {
        var runs = new List<Run>();
        foreach (var back in new[] { 3, 2, 1 })
        {
            var hour = CurrentHour.AddHours(-back);
            runs.Add(new Run("alpha", hour.AddMinutes(5), "SUCCESS", 100, 3));
            runs.Add(new Run("alpha", hour.AddMinutes(25), "SUCCESS", 2_000, 0));
            runs.Add(new Run("beta", hour.AddMinutes(7), "SUCCESS", 50, 1));
            runs.Add(new Run("beta", hour.AddMinutes(37), "ERROR", 700, null, "boom"));
            runs.Add(new Run("gamma", hour.AddMinutes(9), "SUCCESS", null, 0));
            runs.Add(new Run("gamma", hour.AddMinutes(39), "SKIPPED", null));
        }

        return runs;
    }

    [Fact]
    public Task ASecondPassWithNoNewRawRows_WritesNoRow_AndEveryStoredRowKeepsItsXmin_AgainstDevPostgres() =>
        RunAsync(async (connection, ct) =>
        {
            await PlantAsync(connection, BaseRuns(), ct);

            /* Nine pairs are new: the six of the two recomputed hours, and the three of the older hour the catch-up fills. */
            var first = await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 9, Written: 9), first);
            var xmins = await XminsAsync(connection, ct);
            var rows = await DumpAsync(connection, ct);
            Assert.Equal(9, xmins.Count);

            /* Nothing landed since: each pass recomputes the six pairs of the two recomputed hours and writes none of them. */
            for (var pass = 0; pass < 2; pass++)
            {
                var quiet = await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);
                Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 6, Written: 0), quiet);
                Assert.Equal(xmins, await XminsAsync(connection, ct));
                Assert.Equal(rows, await DumpAsync(connection, ct));
            }
        });

    [Fact]
    public Task ALateRawRow_RewritesOnlyItsPairsRow_WithTheValuesAFullRecomputeGives_AgainstDevPostgres() =>
        RunAsync(async (connection, ct) =>
        {
            await PlantAsync(connection, BaseRuns(), ct);
            await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);
            var before = await XminsAsync(connection, ct);

            /* An error run lands in alpha's 11:00 hour after that hour was rolled. It moves the counts, the sums, the maxima, the error
               instants (NULL until now) and the histogram of that one row. */
            var h11 = CurrentHour.AddHours(-1);
            await PlantAsync(connection, [new Run("alpha", h11.AddMinutes(50), "ERROR", 6_000, null, "late")], ct);

            var pass = await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 6, Written: 1), pass);

            var after = await XminsAsync(connection, ct);
            Assert.Equal(before.Keys.OrderBy(k => k), after.Keys.OrderBy(k => k));
            foreach (var (key, xmin) in before)
            {
                if (key == ("alpha", h11))
                {
                    Assert.NotEqual(xmin, after[key]);
                }
                else
                {
                    Assert.Equal(xmin, after[key]);
                }
            }

            /* The table is what a full recompute gives: with the table emptied, one pass rolls every hour again from the raw log. */
            var incremental = await DumpAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collection_log_hourly WHERE server_id = $1", ServerId);
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 9, Written: 9), await CollectionLogHourly.RollUpAsync(connection, Now, null, ct));
            Assert.Equal(await DumpAsync(connection, ct), incremental);
        });

    [Fact]
    public Task ANewlyClosedHour_IsInserted_WhileTheRowsAlreadyStoredAreLeftAlone_AgainstDevPostgres() =>
        RunAsync(async (connection, ct) =>
        {
            await PlantAsync(connection, BaseRuns(), ct);
            await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);
            var before = await XminsAsync(connection, ct);

            /* The 12:00 hour closes with runs of alpha and beta in it. */
            await PlantAsync(connection, [new Run("alpha", CurrentHour.AddMinutes(3), "SUCCESS", 10, 1), new Run("beta", CurrentHour.AddMinutes(4), "SUCCESS", 20, 1)], ct);
            var pass = await CollectionLogHourly.RollUpAsync(connection, Now.AddHours(1), null, ct);

            /* 11:00 (three pairs) and 12:00 (two pairs) are recomputed. Only the two pairs of 12:00 are new. */
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 5, Written: 2), pass);
            var after = await XminsAsync(connection, ct);
            Assert.Equal(11, after.Count);
            foreach (var (key, xmin) in before)
            {
                Assert.Equal(xmin, after[key]);
            }

            Assert.Equal(new[] { "alpha", "beta" }, after.Keys.Where(k => k.Hour == CurrentHour).Select(k => k.Collector).OrderBy(c => c, StringComparer.Ordinal));
        });

    [Fact]
    public Task CatchUpHours_StillFill_AndOnlyTheirRowsAreWritten_AgainstDevPostgres() =>
        RunAsync(async (connection, ct) =>
        {
            await PlantAsync(connection, BaseRuns(), ct);
            await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);
            var before = await XminsAsync(connection, ct);

            /* Three older closed hours hold raw rows (two collectors each) and no rolled row. The hours between them hold no raw row. */
            var older = new[] { 10, 8, 5 }.Select(back => CurrentHour.AddHours(-back)).ToArray();
            var runs = older.SelectMany(h => new[] { new Run("alpha", h.AddMinutes(11), "SUCCESS", 30, 1), new Run("beta", h.AddMinutes(12), "SUCCESS", 40, 2) }).ToList();
            await PlantAsync(connection, runs, ct);

            var pass = await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);

            /* The six pairs of the two recomputed hours are recomputed beside the six catch-up pairs, and only those are written. */
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 12, Written: 6), pass);
            var after = await XminsAsync(connection, ct);
            Assert.Equal(15, after.Count);
            foreach (var (key, xmin) in before)
            {
                Assert.Equal(xmin, after[key]);
            }

            Assert.Equal(older.OrderBy(h => h), after.Keys.Select(k => k.Hour).Distinct().Where(h => h < CurrentHour.AddHours(-3)).OrderBy(h => h));
        });

    /// <summary>
    /// Each value column is compared: a stored row altered in one column is rewritten to the recomputed value, alone among the rows, and the
    /// table is back to what it was. The columns are the table's own non-key columns, so a column added to the table and left out of the
    /// compared list fails here.
    /// </summary>
    [Fact]
    public Task ADifferenceInAnyValueColumn_RewritesThatRowAndOnlyThatRow_AgainstDevPostgres() =>
        RunAsync(async (connection, ct) =>
        {
            await PlantAsync(connection, BaseRuns(), ct);
            await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);
            var truth = await DumpAsync(connection, ct);

            var columns = CollectionLogHourly.ValueColumns.Split(',').Select(c => c.Trim()).ToArray();
            var types = await ColumnTypesAsync(connection, ct);
            Assert.Equal(types.Keys.OrderBy(c => c, StringComparer.Ordinal), columns.OrderBy(c => c, StringComparer.Ordinal));

            var targetKey = ("beta", CurrentHour.AddHours(-1));
            foreach (var column in columns)
            {
                var before = await XminsAsync(connection, ct);
                await using (var tamper = new NpgsqlCommand(
                    $"UPDATE collect.collection_log_hourly SET {column} = {TamperedValue(column, types[column])} "
                    + "WHERE server_id = $1 AND collector_name = $2 AND hour_start = $3", connection))
                {
                    tamper.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
                    tamper.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = targetKey.Item1 });
                    tamper.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = targetKey.Item2 });
                    Assert.Equal(1, await tamper.ExecuteNonQueryAsync(ct));
                }

                var tampered = await XminsAsync(connection, ct);
                Assert.NotEqual(truth, await DumpAsync(connection, ct));

                var pass = await CollectionLogHourly.RollUpAsync(connection, Now, null, ct);
                Assert.True(pass.Written == 1, $"a difference in {column} should rewrite one row, the pass wrote {pass.Written}");

                var after = await XminsAsync(connection, ct);
                Assert.NotEqual(tampered[targetKey], after[targetKey]);
                foreach (var (key, xmin) in before.Where(kv => kv.Key != targetKey))
                {
                    Assert.Equal(xmin, after[key]);
                }

                Assert.Equal(truth, await DumpAsync(connection, ct));
            }
        });

    /// <summary>
    /// Passes over a store holding several collectors, a pair that first appears late, a closing hour and older hours to catch up, run on two
    /// stores with the same raw rows: one takes the pass, the other the upsert of every recomputed row. After each pass the two tables are equal
    /// row for row, and the counts say what each wrote.
    /// </summary>
    [Fact]
    public async Task AfterTheSamePasses_TheTableEqualsTheOneAnUpsertOfEveryRecomputedRowLeaves_RowForRow_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the hourly rollup skip test.");

        var ct = TestContext.Current.CancellationToken;
        await using var skipping = await Store.CreateAsync(ConnectionString!, ct);
        await using var everyRow = await Store.CreateAsync(ConnectionString!, ct);

        var bodySucceeded = false;
        try
        {
            async Task PlantBothAsync(IReadOnlyList<Run> runs)
            {
                await PlantAsync(skipping.Connection, runs, ct);
                await PlantAsync(everyRow.Connection, runs, ct);
            }

            async Task<(CollectionLogHourly.RollUpResult Skipping, int EveryRow)> PassAsync(DateTime now)
            {
                var skippingPass = await CollectionLogHourly.RollUpAsync(skipping.Connection, now, null, ct);
                var everyRowPass = await EveryRowPassAsync(everyRow.Connection, now, ct);
                Assert.Equal(await DumpAsync(everyRow.Connection, ct), await DumpAsync(skipping.Connection, ct));
                return (skippingPass, everyRowPass);
            }

            var h10 = CurrentHour.AddHours(-2);
            var h11 = CurrentHour.AddHours(-1);

            await PlantBothAsync(BaseRuns());
            var first = await PassAsync(Now);
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 9, Written: 9), first.Skipping);
            Assert.Equal(9, first.EveryRow);

            /* A quiet pass: the pass writes nothing. The upsert of every row rewrites the six recomputed rows, which the xmin check sees. */
            var skippingXmins = await XminsAsync(skipping.Connection, ct);
            var everyRowXmins = await XminsAsync(everyRow.Connection, ct);
            var quiet = await PassAsync(Now);
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 6, Written: 0), quiet.Skipping);
            Assert.Equal(6, quiet.EveryRow);
            Assert.Equal(skippingXmins, await XminsAsync(skipping.Connection, ct));
            var everyRowAfter = await XminsAsync(everyRow.Connection, ct);
            Assert.Equal(6, everyRowAfter.Count(kv => kv.Value != everyRowXmins[kv.Key]));

            /* A late error run in a rolled hour, and a pair (delta) that first appears late in the other recomputed hour. */
            await PlantBothAsync([new Run("alpha", h11.AddMinutes(50), "ERROR", 6_000, null, "late"), new Run("delta", h10.AddMinutes(15), "SUCCESS", 5, 1)]);
            var late = await PassAsync(Now);
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 7, Written: 2), late.Skipping);
            Assert.Equal(7, late.EveryRow);

            /* The 12:00 hour closes (alpha and delta ran in it): 11:00 has three pairs and 12:00 two, and only the two new ones are written. */
            await PlantBothAsync([new Run("alpha", CurrentHour.AddMinutes(3), "SUCCESS", 10, 1), new Run("delta", CurrentHour.AddMinutes(4), "SUCCESS", 20, 1)]);
            var closed = await PassAsync(Now.AddHours(1));
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 5, Written: 2), closed.Skipping);
            Assert.Equal(5, closed.EveryRow);

            /* Three older hours hold raw rows the table lacks. */
            await PlantBothAsync(new[] { 10, 8, 5 }.SelectMany(back => new[]
            {
                new Run("alpha", CurrentHour.AddHours(-back).AddMinutes(11), "SUCCESS", 30, 1),
                new Run("beta", CurrentHour.AddHours(-back).AddMinutes(12), "SUCCESS", 40, 2),
            }).ToList());
            var catchUp = await PassAsync(Now.AddHours(1));
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 11, Written: 6), catchUp.Skipping);
            Assert.Equal(11, catchUp.EveryRow);

            /* Hours later with no run in the recomputed hours: both recompute nothing, and the tables stay equal. */
            var idle = await PassAsync(Now.AddHours(4));
            Assert.Equal(new CollectionLogHourly.RollUpResult(Recomputed: 0, Written: 0), idle.Skipping);
            Assert.Equal(0, idle.EveryRow);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(skipping.Scratch.ConnectionString, bodySucceeded, DeleteRowsAsync);
            await LiveStoreCleanup.RunAsync(everyRow.Scratch.ConnectionString, bodySucceeded, DeleteRowsAsync);
        }
    }

    /// <summary>The step row built is the rows the pass wrote, and its detail names the rows it recomputed beside them, so a quiet pass reads as one.</summary>
    [Fact]
    public void ThePassStep_BuiltsTheRowsWritten_AndNamesTheRowsRecomputedBesideThem()
    {
        var quiet = DarlingWorker.CollectionLogHourlyStepCounts(new CollectionLogHourly.RollUpResult(Recomputed: 40, Written: 0));
        Assert.Equal(0L, quiet.Built);
        Assert.Equal("recomputed 40 hour rows, wrote 0", quiet.Detail);
        Assert.Equal(0, quiet.Failed);
        Assert.False(quiet.Skipped);

        var busy = DarlingWorker.CollectionLogHourlyStepCounts(new CollectionLogHourly.RollUpResult(Recomputed: 40, Written: 3));
        Assert.Equal(3L, busy.Built);
        Assert.Equal("recomputed 40 hour rows, wrote 3", busy.Detail);
    }

    private static string TamperedValue(string column, string dataType) => dataType switch
    {
        "integer" or "bigint" => $"COALESCE({column}, 0) + 1",
        "timestamp without time zone" => $"COALESCE({column}, TIMESTAMP '2000-01-01') + INTERVAL '1 minute'",
        "ARRAY" => $"{column} || ARRAY[1]::integer[]",
        _ => throw new InvalidOperationException($"no tampered value for {column} of type {dataType}"),
    };

    private sealed class Store : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }

        public required NpgsqlConnection Connection { get; init; }

        public static async Task<Store> CreateAsync(string connectionString, CancellationToken ct)
        {
            var scratch = await ScratchPostgres.CreateAsync(connectionString, ct, emptyStore: true);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            return new Store { Scratch = scratch, Connection = connection };
        }

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    private static async Task RunAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the hourly rollup skip test.");

        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await body(store.Connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(store.Scratch.ConnectionString, bodySucceeded, DeleteRowsAsync);
        }
    }

    /// <summary>One pass of the every-row upsert, then the retention DELETE: the pass's own parameters. Returns the rows it wrote.</summary>
    private static async Task<int> EveryRowPassAsync(NpgsqlConnection connection, DateTime nowUtc, CancellationToken ct)
    {
        var currentHour = new DateTime(nowUtc.Year, nowUtc.Month, nowUtc.Day, nowUtc.Hour, 0, 0, DateTimeKind.Unspecified);
        var oldestKept = currentHour.AddHours(-CollectionLogHourly.RetentionHours);

        await using var upsert = new NpgsqlCommand(EveryRowUpsertSql, connection) { CommandTimeout = CollectionLogHourly.PassTimeoutSeconds };
        upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = currentHour });
        upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = oldestKept });
        upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = currentHour.AddHours(-CollectionLogHourly.RecomputeHours) });
        upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = CollectionLogHourly.DurationBucketBounds });
        var written = await upsert.ExecuteNonQueryAsync(ct);

        await using var retention = new NpgsqlCommand(CollectionLogHourly.RetentionDeleteSql, connection) { CommandTimeout = CollectionLogHourly.PassTimeoutSeconds };
        retention.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = oldestKept });
        await retention.ExecuteNonQueryAsync(ct);
        return written;
    }

    /// <summary>The xmin (the transaction that wrote the row version) of every stored row of the test server, by collector and hour.</summary>
    private static async Task<Dictionary<(string Collector, DateTime Hour), string>> XminsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT collector_name, hour_start, xmin::text FROM collect.collection_log_hourly WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(ServerId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var result = new Dictionary<(string Collector, DateTime Hour), string>();
        while (await reader.ReadAsync(ct))
        {
            result[(reader.GetString(0), reader.GetDateTime(1))] = reader.GetString(2);
        }

        return result;
    }

    /// <summary>Every stored row of the test server as the text of its record (all columns, the histogram included), ordered by key.</summary>
    private static async Task<List<string>> DumpAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT t::text FROM collect.collection_log_hourly AS t WHERE t.server_id = $1 ORDER BY t.collector_name, t.hour_start", connection);
        command.Parameters.AddWithValue(ServerId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    /// <summary>The table's non-key columns and their catalog types.</summary>
    private static async Task<Dictionary<string, string>> ColumnTypesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT column_name::text, data_type::text
FROM information_schema.columns
WHERE table_schema = 'collect'
AND   table_name = 'collection_log_hourly'
AND   column_name NOT IN ('server_id', 'collector_name', 'hour_start')", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var types = new Dictionary<string, string>(StringComparer.Ordinal);
        while (await reader.ReadAsync(ct))
        {
            types[reader.GetString(0)] = reader.GetString(1);
        }

        return types;
    }

    private static async Task PlantAsync(NpgsqlConnection connection, IReadOnlyList<Run> runs, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.collection_log
    (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, slowest_item_ms)
SELECT $1 + u.ord, $2, $3, u.collector_name, u.collection_time, u.duration_ms, u.status, u.error_message, u.rows_collected, NULL
FROM unnest($4::text[], $5::timestamp[], $6::integer[], $7::text[], $8::text[], $9::integer[])
     WITH ORDINALITY AS u (collector_name, collection_time, duration_ms, status, error_message, rows_collected, ord)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(runs.Select(r => r.Collector).ToArray());
        command.Parameters.AddWithValue(runs.Select(r => DateTime.SpecifyKind(r.Time, DateTimeKind.Unspecified)).ToArray());
        command.Parameters.AddWithValue(runs.Select(r => r.DurationMs).ToArray());
        command.Parameters.AddWithValue(runs.Select(r => r.Status).ToArray());
        command.Parameters.AddWithValue(runs.Select(r => r.Error).ToArray());
        command.Parameters.AddWithValue(runs.Select(r => r.Rows).ToArray());
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log_hourly WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
