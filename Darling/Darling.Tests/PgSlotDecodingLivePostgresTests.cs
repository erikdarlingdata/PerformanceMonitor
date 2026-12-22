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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: both live tests mint their own scratch database through ScratchPostgres and never touch another
   test's rows. The spill test drops the slots it creates. */

/// <summary>#12755: decoding cost per logical replication slot, from the collector's query to the finding.</summary>
public sealed class PgSlotDecodingLivePostgresTests
{
    private const long Mb = 1024L * 1024;

    [Theory]
    [InlineData(1024, 0.25, true)]
    [InlineData(1023, 0.9, false)]
    [InlineData(4096, 0.24, false)]
    public void TheSpillGradesOnlyPastBothFloors(long spilledMb, double share, bool graded) =>
        Assert.Equal(graded, PgTargetScorer.IsSlotSpill(spilledMb * Mb, share));

    [Fact]
    public async Task TheReadDifferencesAResetAndOldRows_AndTheFindingNamesTheSlot()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live slot decoding test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string name = "pg-slot-decoding-e2e";
            var serverId = ServerIdHelper.GetDeterministicHashCode(name);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, name, MonitoredEngineKind.Postgres, 17, ct);

            var end = DateTime.UtcNow.AddMinutes(-1);
            end = new DateTime(end.Year, end.Month, end.Day, end.Hour, end.Minute, 0, DateTimeKind.Unspecified);
            var reset0 = end.AddDays(-2);
            var reset1 = end.AddMinutes(-7);

            async Task Plant(int minutesBack, string slot, string type, long? spillMb, long? totalMb, DateTime? statsReset) =>
                await ExecAsync(connection, ct,
                    "INSERT INTO collect.pg_replication_slot_stats (collection_id, collection_time, server_id, server_name, slot_name, slot_type, plugin, database_name, is_active, wal_status, retained_wal_bytes, conflicting, "
                    + "spill_txns, spill_count, spill_bytes, stream_txns, stream_count, stream_bytes, total_txns, total_bytes, stats_reset) "
                    + "VALUES ($1, $2, $3, $4, $5, $6, 'pgoutput', 'appdb', true, 'reserved', 1000, false, $7, $7, $8, $9, $9, $9, $7, $10, $11)",
                    CollectionIdGenerator.Next(), end.AddMinutes(-minutesBack), serverId, name, slot, type,
                    spillMb is null ? DBNull.Value : (object)(spillMb.Value / 100), spillMb is null ? DBNull.Value : (object)(spillMb.Value * Mb),
                    spillMb is null ? DBNull.Value : (object)0L, totalMb is null ? DBNull.Value : (object)(totalMb.Value * Mb),
                    statsReset is null ? DBNull.Value : (object)statsReset.Value);

            /* cdc: a row from before the columns, two ordinary intervals, a reset between them, then one more. */
            await Plant(20, "cdc", "logical", null, null, null);
            await Plant(15, "cdc", "logical", 1000, 10000, reset0);
            await Plant(10, "cdc", "logical", 3000, 12000, reset0);
            await Plant(5, "cdc", "logical", 500, 1000, reset1);
            await Plant(0, "cdc", "logical", 750, 1500, reset1);
            await Plant(5, "standby", "physical", null, null, null);
            await Plant(0, "standby", "physical", null, null, null);
            await Plant(0, "fresh", "logical", 9000, 9000, reset0);

            await ExecAsync(connection, ct,
                "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, source, pending_restart) "
                + "VALUES ($1, $2, $3, $4, 'logical_decoding_work_mem', '65536', 'kB', 'configuration file', false)",
                CollectionIdGenerator.Next(), end.AddMinutes(-30), serverId, name);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            var payload = JsonDocument.Parse(await DarlingMcpPgSlotTools.GetPgReplicationSlots(postgres, name, 4)).RootElement;
            var slots = payload.GetProperty("slots").EnumerateArray().ToDictionary(s => s.GetProperty("slot_name").GetString()!);

            /* 2000 + 500 (the reset interval, taken whole) + 250 spilled of 2000 + 1000 + 500 decoded; the first counter row adds nothing. */
            var cdc = slots["cdc"].GetProperty("decoding");
            Assert.Equal(2750 * Mb, cdc.GetProperty("spilled_bytes").GetInt64());
            Assert.Equal(3500 * Mb, cdc.GetProperty("decoded_bytes").GetInt64());
            Assert.Equal(78.6, cdc.GetProperty("spilled_share_pct").GetDouble(), 1);
            Assert.Equal(1, cdc.GetProperty("counter_resets").GetInt64());

            Assert.Equal(JsonValueKind.Null, slots["standby"].GetProperty("decoding").ValueKind);
            Assert.Equal(JsonValueKind.Null, slots["standby"].GetProperty("decoding_note").ValueKind);
            Assert.Equal(JsonValueKind.Null, slots["fresh"].GetProperty("decoding").ValueKind);
            Assert.Contains("Only one sample", slots["fresh"].GetProperty("decoding_note").GetString(), StringComparison.Ordinal);

            var context = new AnalysisContext
            {
                ServerId = serverId, ServerName = name, ServerUtcOffset = TimeSpan.Zero,
                TimeRangeStart = DateTime.SpecifyKind(end.AddHours(-4), DateTimeKind.Utc), TimeRangeEnd = DateTime.SpecifyKind(end, DateTimeKind.Utc),
            };
            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            var spill = Assert.Single(facts, f => f.Key == PgTargetFactKeys.SlotDecodingSpill);
            Assert.Equal("cdc", spill.ObjectName);
            Assert.Equal(2750 * Mb, spill.Value);
            Assert.Equal(65536, spill.Metadata[PgTargetScorer.SlotDecodingWorkMemKbKey]);

            new FactScorer().ScoreAll(facts);
            Assert.True(spill.Severity > 0);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task ASlotRecreatedUnderItsOldName_IsTakenWholeForEveryCounter()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live slot decoding test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var end = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Unspecified);
        async Task Plant(int minutesBack, long spill, long total) =>
            await ExecAsync(connection, ct,
                "INSERT INTO collect.pg_replication_slot_stats (collection_id, collection_time, server_id, server_name, slot_name, slot_type, is_active, retained_wal_bytes, conflicting, "
                + "spill_txns, spill_count, spill_bytes, stream_txns, stream_count, stream_bytes, total_txns, total_bytes) "
                + "VALUES ($1, $2, 1, 'pg', 'cdc', 'logical', true, 1000, false, 0, 0, $3, 0, 0, 0, 0, $4)",
                CollectionIdGenerator.Next(), end.AddMinutes(-minutesBack), spill, total);

        /* The new slot's total has passed the old one's, so only its spill reads as fallen. */
        await Plant(5, 3000, 5000);
        await Plant(0, 2000, 10000);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var decoding = Assert.Single(await DarlingPgSlotReader.GetPgSlotsAsync(postgres, 1, end.AddHours(-1), end, cancellationToken: ct)).Decoding!;
        Assert.Equal(2000, decoding.SpillBytes);
        Assert.Equal(10000, decoding.TotalBytes);
        Assert.Equal(1, decoding.CounterResets);
    }

    [Fact]
    public async Task ARealSpillIsCollected_AndAPhysicalSlotReadsNull()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the live slot spill test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var disposeScratch = scratch;
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using (var level = new NpgsqlCommand("SELECT current_setting('wal_level')", connection))
        {
            Assert.SkipWhen((string)(await level.ExecuteScalarAsync(ct))! != "logical", "The spill test needs wal_level=logical.");
        }

        const string logical = "darling_test_spill";
        const string physical = "darling_test_physical";
        var bodySucceeded = false;
        try
        {
            await ExecAsync(connection, ct, "CREATE TABLE public.darling_spill_test (id integer, filler text)");
            await ExecAsync(connection, ct, $"SELECT pg_create_logical_replication_slot('{logical}', 'test_decoding')");
            await ExecAsync(connection, ct, $"SELECT pg_create_physical_replication_slot('{physical}')");
            await ExecAsync(connection, ct, "SET logical_decoding_work_mem = '64kB'");
            await ExecAsync(connection, ct, "INSERT INTO public.darling_spill_test SELECT g, repeat('x', 200) FROM generate_series(1, 20000) AS g");
            await ExecAsync(connection, ct, $"SELECT count(*) FROM pg_logical_slot_get_changes('{logical}', NULL, NULL)");

            var major = connection.PostgreSqlVersion.Major;
            await using var command = new NpgsqlCommand(PgReplicationSlotsCollector.BuildQueryText(major), connection);
            List<PgReplicationSlotsCollector.Row> rows;
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                rows = await PgReplicationSlotsCollector.Instance.ReadAsync(reader, null!, ct);
            }

            var spilled = rows.Single(r => r.SlotName == logical);
            Assert.True(spilled.SpillBytes > 0, "the transaction did not spill");
            Assert.True(spilled.SpillCount > 0);
            Assert.True(spilled.TotalBytes > 0);
            Assert.Null(rows.Single(r => r.SlotName == physical).SpillBytes);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
                await ExecAsync(cleanup, cleanupCt, $"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name IN ('{logical}', '{physical}')"));
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var arg in args) command.Parameters.AddWithValue(arg);
        await command.ExecuteNonQueryAsync(ct);
    }
}
