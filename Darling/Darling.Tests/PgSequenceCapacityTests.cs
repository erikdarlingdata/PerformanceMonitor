/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12052: the headroom of a sequence and of the key column it feeds, without a store.</summary>
public sealed class PgSequenceHeadroomTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void AnInt4KeyOnABigintSequence_EndsAtTheColumnsLimit_NotTheSequences()
    {
        var result = PgSequenceHeadroom.Evaluate(
            lastValue: 2_000_000_000, minValue: 1, maxValue: long.MaxValue, incrementBy: 1, cycle: false, readable: true,
            columnType: "integer", firstValue: null, firstAt: null, capturedAt: s_now);

        Assert.Equal("ok", result.Status);
        Assert.Equal("column", result.LimitedBy);
        Assert.InRange(result.PercentUsed!.Value, 93.1, 93.2);
        Assert.Equal(147_483_647m, result.ValuesRemaining);
        Assert.Equal(PgSequenceHeadroom.BandWarning, result.Band);
        Assert.Equal("percent", result.BandReason);
    }

    [Fact]
    public void ACyclingSequenceIsNotGraded_AndAnUnreadableOneIsNeverHealthy()
    {
        var cycling = PgSequenceHeadroom.Evaluate(
            2_147_483_000, 1, int.MaxValue, 1, cycle: true, readable: true, "integer", null, null, s_now);
        Assert.Equal("cycling", cycling.Status);
        Assert.Null(cycling.PercentUsed);
        Assert.Null(cycling.Band);

        var unreadable = PgSequenceHeadroom.Evaluate(
            null, 1, int.MaxValue, 1, cycle: false, readable: false, "integer", null, null, s_now);
        Assert.Equal("not_readable", unreadable.Status);
        Assert.Null(unreadable.PercentUsed);
        Assert.NotEqual(PgSequenceHeadroom.BandOk, unreadable.Band);
    }

    [Fact]
    public void ASequenceNobodyHasUsed_ReadsZeroPercent_NotUnknown()
    {
        var result = PgSequenceHeadroom.Evaluate(
            null, 1, int.MaxValue, 1, cycle: false, readable: true, "integer", null, null, s_now);

        Assert.Equal("ok", result.Status);
        Assert.Equal(0d, result.PercentUsed);
        Assert.Equal(PgSequenceHeadroom.BandOk, result.Band);
    }

    [Fact]
    public void TwoSamples_GiveARateAndDaysLeft_AndTheDaysGradeCanOutrankThePercent()
    {
        /* 47 percent used and 50 million values a day with 1.1 billion left: 23 days, so the days grade is a warning where percent alone is ok. */
        var result = PgSequenceHeadroom.Evaluate(
            lastValue: 1_000_000_000, minValue: 1, maxValue: long.MaxValue, incrementBy: 1, cycle: false, readable: true,
            columnType: "integer", firstValue: 500_000_000, firstAt: s_now.AddDays(-10), capturedAt: s_now);

        Assert.Equal(50_000_000d, result.RatePerDay!.Value, 1);
        Assert.InRange(result.DaysToExhaustion!.Value, 22.9, 23.0);
        Assert.Equal(PgSequenceHeadroom.BandWarning, result.Band);
        Assert.Equal("days", result.BandReason);

        var tooClose = PgSequenceHeadroom.Evaluate(
            1_000_000_000, 1, long.MaxValue, 1, false, true, "integer", 999_999_000, s_now.AddHours(-1), s_now);
        Assert.Null(tooClose.DaysToExhaustion);
        Assert.Null(tooClose.RatePerDay);
    }

    [Fact]
    public void ADescendingSequence_IsJudgedTowardItsMinimum()
    {
        var result = PgSequenceHeadroom.Evaluate(
            lastValue: -90, minValue: -100, maxValue: -1, incrementBy: -1, cycle: false, readable: true,
            columnType: "bigint", firstValue: null, firstAt: null, capturedAt: s_now);

        Assert.InRange(result.PercentUsed!.Value, 89.8, 90.2);
        Assert.Equal(10m, result.ValuesRemaining);
    }

    [Fact]
    public void AKeyPastItsEnd_HasNoHeadroom_AscendingAndDescending()
    {
        /* #12052: a bigint sequence owned by an int column keeps drawing while the inserts fail. The overshoot is not headroom. */
        var ascending = PgSequenceHeadroom.Evaluate(
            lastValue: 2_200_000_000, minValue: 1, maxValue: long.MaxValue, incrementBy: 1, cycle: false, readable: true,
            columnType: "integer", firstValue: 2_100_000_000, firstAt: s_now.AddDays(-10), capturedAt: s_now);
        Assert.Equal(0m, ascending.ValuesRemaining);
        Assert.Equal(0d, ascending.DaysToExhaustion);
        Assert.Equal(100d, ascending.PercentUsed);
        Assert.Equal(PgSequenceHeadroom.BandCritical, ascending.Band);

        var descending = PgSequenceHeadroom.Evaluate(
            lastValue: -2_200_000_000, minValue: long.MinValue, maxValue: -1, incrementBy: -1, cycle: false, readable: true,
            columnType: "integer", firstValue: null, firstAt: null, capturedAt: s_now);
        Assert.Equal(0m, descending.ValuesRemaining);
        Assert.Equal(0d, descending.DaysToExhaustion);
        Assert.Equal(PgSequenceHeadroom.BandCritical, descending.Band);
    }

    [Fact]
    public void AnIntSerialOnAnIntSequence_IsLimitedByBoth_AndABigintOnABigintIsTheSequences()
    {
        var tie = PgSequenceHeadroom.Evaluate(
            2_000_000_000, 1, int.MaxValue, 1, cycle: false, readable: true, "integer", null, null, s_now);
        Assert.Equal("both", tie.LimitedBy);
        Assert.Equal(147_483_647m, tie.ValuesRemaining);

        var bigint = PgSequenceHeadroom.Evaluate(
            1_000, 1, long.MaxValue, 1, cycle: false, readable: true, "bigint", null, null, s_now);
        Assert.Equal("sequence", bigint.LimitedBy);
    }
}

/// <summary>#12052 on a live PostgreSQL: what the collector's own query reads from the catalogs, and what the read answers from stored rows.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgSequenceCapacityLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the sequence capacity live tests.");
        return connectionString!;
    }

    [Fact]
    public async Task TheCollectorQuery_FindsSerialAndIdentityOwners_AndReportsAnUngrantedSequenceAsNotReadable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        var role = "seqcap_" + Guid.NewGuid().ToString("N")[..12];
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        try
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.orders (id serial PRIMARY KEY, big_id bigserial, ident integer GENERATED ALWAYS AS IDENTITY);
CREATE SEQUENCE public.loose_seq AS bigint;
CREATE SEQUENCE public.wrapping_seq CYCLE;
SELECT nextval('public.orders_id_seq'), nextval('public.loose_seq');");
            await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE ROLE {role} NOLOGIN");
            await DarlingMcpTestData.ExecAsync(connection, ct, $"GRANT USAGE ON SCHEMA public TO {role}");

            var owner = await ReadAsync(connection, ct);
            var serial = owner.Single(r => r.SequenceName == "orders_id_seq");
            Assert.Equal(("orders", "id", "serial", "integer", "integer"), (serial.OwnerTable, serial.OwnerColumn, serial.OwnerKind, serial.ColumnType, serial.DataType));
            Assert.Equal(1L, serial.LastValue);
            Assert.True(serial.Readable);

            var big = owner.Single(r => r.SequenceName == "orders_big_id_seq");
            Assert.Equal(("bigint", "bigint"), (big.ColumnType, big.DataType));
            Assert.Null(big.LastValue);

            var identity = owner.Single(r => r.OwnerColumn == "ident");
            Assert.Equal("identity", identity.OwnerKind);

            var loose = owner.Single(r => r.SequenceName == "loose_seq");
            Assert.Null(loose.OwnerColumn);
            Assert.Equal("bigint", loose.DataType);
            Assert.True(owner.Single(r => r.SequenceName == "wrapping_seq").Cycle);

            /* The same query as a role with no grant: the last value is withheld and readable says why, so the read reports it and does not call it healthy. */
            await DarlingMcpTestData.ExecAsync(connection, ct, $"SET ROLE {role}");
            var restricted = await ReadAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "RESET ROLE");
            var denied = restricted.Single(r => r.SequenceName == "orders_id_seq");
            Assert.False(denied.Readable);
            Assert.Null(denied.LastValue);
        }
        finally
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "RESET ROLE");
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DROP OWNED BY {role}");
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DROP ROLE IF EXISTS {role}");
        }
    }

    [Fact]
    public async Task TheCollectorQuery_FindsAnIntColumnThatDrawsFromTheSequenceByDefaultAlone_AndTheNarrowestOfSeveral()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* #12052: no OWNED BY, only DEFAULT nextval. The int column ends at 2,147,483,647 whatever the bigint sequence allows. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE SEQUENCE public.shared_seq AS bigint;
CREATE TABLE public.legacy_orders (id integer NOT NULL DEFAULT nextval('public.shared_seq'), note text);
CREATE TABLE public.legacy_wide (id bigint NOT NULL DEFAULT nextval('public.shared_seq'));
CREATE SEQUENCE public.wide_only_seq AS bigint;
CREATE TABLE public.wide_only (id bigint NOT NULL DEFAULT nextval('public.wide_only_seq'));");

        var rows = await ReadAsync(connection, ct);
        var shared = rows.Single(r => r.SequenceName == "shared_seq");
        Assert.Equal(("legacy_orders", "id", "default", "integer", "bigint"), (shared.OwnerTable, shared.OwnerColumn, shared.OwnerKind, shared.ColumnType, shared.DataType));
        Assert.Equal("bigint", rows.Single(r => r.SequenceName == "wide_only_seq").ColumnType);

        var graded = PgSequenceHeadroom.Evaluate(
            2_000_000_000, shared.MinValue, shared.MaxValue, shared.IncrementBy, false, true, shared.ColumnType, null, null, DateTime.UtcNow);
        Assert.Equal("column", graded.LimitedBy);
    }

    [Fact]
    public async Task TheCollectorQuery_ReadsAColumnsDomainAsItsBaseType()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE DOMAIN public.key_value AS integer;
CREATE DOMAIN public.order_key AS public.key_value;
CREATE SEQUENCE public.domain_seq AS bigint;
CREATE TABLE public.a_wide (id bigint NOT NULL DEFAULT nextval('public.domain_seq'));
CREATE TABLE public.domain_orders (id public.order_key NOT NULL DEFAULT nextval('public.domain_seq'));");

        var row = (await ReadAsync(connection, ct)).Single(r => r.SequenceName == "domain_seq");
        Assert.Equal(("domain_orders", "integer"), (row.OwnerTable, row.ColumnType));
    }

    [Fact]
    public async Task TheCollectorQuery_OnAStandby_LeavesOutAnUnloggedSequence_AndKeepsTheOthers()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 15, "Unlogged sequences exist from PostgreSQL 15.");

        /* The stand-in raises what a standby raises for an unlogged sequence. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE SEQUENCE public.logged_seq;
CREATE UNLOGGED SEQUENCE public.unlogged_seq;
SELECT nextval('public.logged_seq'), nextval('public.unlogged_seq');
CREATE FUNCTION pg_temp.standby_last_value(seq oid) RETURNS bigint LANGUAGE plpgsql VOLATILE AS $f$
BEGIN
    IF (SELECT relpersistence FROM pg_catalog.pg_class WHERE oid = seq) = 'u' THEN
        RAISE EXCEPTION 'cannot access temporary or unlogged relations during recovery';
    END IF;
    RETURN pg_catalog.pg_sequence_last_value(seq);
END $f$;");

        Assert.Equal(2, (await ReadAsync(connection, ct)).Count(r => r.LastValue == 1));

        var standby = PgSequenceCapacityCollector.QueryText
            .Replace("pg_catalog.pg_is_in_recovery()", "true", StringComparison.Ordinal)
            .Replace("pg_catalog.pg_sequence_last_value(", "pg_temp.standby_last_value(", StringComparison.Ordinal);
        var row = Assert.Single(await ReadAsync(connection, ct, standby));
        Assert.Equal(("logged_seq", 1L), (row.SequenceName, row.LastValue));
    }

    private static async Task<List<PgSequenceCapacityCollector.Row>> ReadAsync(NpgsqlConnection connection, CancellationToken ct, string? sql = null)
    {
        await using var command = new NpgsqlCommand(sql ?? PgSequenceCapacityCollector.QueryText, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgSequenceCapacityCollector.Instance.ReadAsync(reader, null!, ct);
    }

    [Fact]
    public async Task TheRead_GradesTheNewestRow_ProjectsFromTheOldest_AndListsUnreadableAndCyclingApart()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912052, "seqcap-srv", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task InsertAsync(string sequence, string? columnType, long? last, long max, bool cycle, bool readable, DateTime at) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_sequence_capacity
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, sequence_name, owner_schema, owner_table, owner_column,
     owner_kind, column_type, data_type, last_value, min_value, max_value, increment_by, cycle, readable)
VALUES ($1, $2, 912052, 'seqcap-srv', 'appdb', 'public', $3, 'public', 't', 'id', 'serial', $4, 'bigint', $5, 1, $6, 1, $7, $8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), sequence, columnType, last, max, cycle, readable);

        await InsertAsync("hot_seq", "integer", 1_990_000_000, long.MaxValue, false, true, now.AddDays(-4).AddMinutes(-5));
        await InsertAsync("hot_seq", "integer", 2_000_000_000, long.MaxValue, false, true, now.AddMinutes(-5));
        await InsertAsync("cold_seq", "bigint", 5, long.MaxValue, false, true, now.AddMinutes(-5));
        await InsertAsync("locked_seq", "integer", null, long.MaxValue, false, false, now.AddMinutes(-5));
        await InsertAsync("wrap_seq", "integer", 2_147_483_000, int.MaxValue, true, true, now.AddMinutes(-5));

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgSequenceCapacityTools.GetPgSequenceCapacity(dataSource, "seqcap-srv", cancellationToken: ct));
        var root = doc.RootElement;

        var listed = root.GetProperty("sequences").EnumerateArray().ToList();
        var hot = Assert.Single(listed);
        Assert.Equal("hot_seq", hot.GetProperty("sequence").GetString());
        Assert.Equal("column", hot.GetProperty("limited_by").GetString());
        Assert.Equal("warning", hot.GetProperty("band").GetString());
        Assert.Equal("147483647", hot.GetProperty("values_remaining").GetString());
        Assert.Equal(JsonValueKind.Number, hot.GetProperty("days_to_exhaustion").ValueKind);

        var unreadable = Assert.Single(root.GetProperty("not_readable").EnumerateArray());
        Assert.Equal("locked_seq", unreadable.GetProperty("sequence").GetString());
        Assert.Contains("GRANT SELECT ON SEQUENCE public.locked_seq", unreadable.GetProperty("fix").GetString(), StringComparison.Ordinal);

        var summary = root.GetProperty("summary");
        Assert.Equal(1, summary.GetProperty("cycling").GetInt32());
        Assert.Equal(1, summary.GetProperty("not_readable").GetInt32());
        Assert.Equal(1, summary.GetProperty("hidden_below_min_percent_used").GetInt32());

        /* The threshold filter: at 0 the cold sequence is listed too. */
        using var all = JsonDocument.Parse(await DarlingMcpPgSequenceCapacityTools.GetPgSequenceCapacity(dataSource, "seqcap-srv", min_percent_used: 0, cancellationToken: ct));
        Assert.Equal(2, all.RootElement.GetProperty("sequences").GetArrayLength());
    }

    private static async Task InsertCaptureAsync(
        NpgsqlConnection connection, CancellationToken ct, string database, string sequence, string? columnType, long? last, long max,
        long increment, DateTime at, long min = 1) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_sequence_capacity
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, sequence_name, owner_schema, owner_table, owner_column,
     owner_kind, column_type, data_type, last_value, min_value, max_value, increment_by, cycle, readable)
VALUES ($1, $2, 912053, 'seqcap-srv2', $3, 'public', $4, 'public', 't', 'id', 'serial', $5, 'bigint', $6, $9, $7, $8, false, true)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), database, sequence, columnType, last, max, increment, min);

    [Fact]
    public async Task TheRead_GradesOnlyEachDatabasesNewestCapture_AndKeepsTheWeekForTheRate()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912053, "seqcap-srv2", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* The old capture lists a sequence the newest one no longer has (dropped or replaced), and carries the first sample of the one that stays. */
        await InsertCaptureAsync(connection, ct, "appdb", "dropped_seq", "integer", 2_140_000_000, long.MaxValue, 1, now.AddDays(-3));
        await InsertCaptureAsync(connection, ct, "appdb", "kept_seq", "integer", 1_900_000_000, long.MaxValue, 1, now.AddDays(-3));
        await InsertCaptureAsync(connection, ct, "appdb", "kept_seq", "integer", 2_000_000_000, long.MaxValue, 1, now.AddMinutes(-5));

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingPgSequenceCapacityReader.ReadAsync(dataSource, 912053, now.AddHours(-168), now, null, ct);

        var kept = Assert.Single(rows);
        Assert.Equal("kept_seq", kept.SequenceName);
        Assert.Equal(1_900_000_000L, kept.FirstValue);

        using var doc = JsonDocument.Parse(await DarlingMcpPgSequenceCapacityTools.GetPgSequenceCapacity(
            dataSource, "seqcap-srv2", min_percent_used: 0, cancellationToken: ct));
        var listed = Assert.Single(doc.RootElement.GetProperty("sequences").EnumerateArray());
        Assert.Equal("kept_seq", listed.GetProperty("sequence").GetString());
    }

    [Fact]
    public async Task TheRead_DoesNotGradeADatabaseTheServersNewestCaptureNoLongerHas()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912053, "seqcap-srv2", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* A database dropped (or taken out of collection) after the older run: the older run listed both databases, the newest run only appdb (#12118).
           Its stale row is near the end of its type, so it would grade as a warning for the rest of the week if the read kept it. */
        await InsertCaptureAsync(connection, ct, "gonedb", "gone_seq", "integer", 2_140_000_000, long.MaxValue, 1, now.AddDays(-3));
        await InsertCaptureAsync(connection, ct, "appdb", "kept_seq", "integer", 1_900_000_000, long.MaxValue, 1, now.AddDays(-3));
        await InsertCaptureAsync(connection, ct, "appdb", "kept_seq", "integer", 2_000_000_000, long.MaxValue, 1, now.AddMinutes(-5));

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingPgSequenceCapacityReader.ReadAsync(dataSource, 912053, now.AddHours(-168), now, null, ct);
        var kept = Assert.Single(rows);
        Assert.Equal("appdb", kept.DatabaseName);
        Assert.Equal(1_900_000_000L, kept.FirstValue);

        /* Asking for the dropped database by name finds nothing: the filter narrows the rows, never the newest run they are judged against. */
        Assert.Empty(await DarlingPgSequenceCapacityReader.ReadAsync(dataSource, 912053, now.AddHours(-168), now, "gonedb", ct));

        /* The tool, the alert sweep and the analysis fact all grade what this read returns, so the tool shows the dropped database's sequence as gone too. */
        using var doc = JsonDocument.Parse(await DarlingMcpPgSequenceCapacityTools.GetPgSequenceCapacity(
            dataSource, "seqcap-srv2", min_percent_used: 0, cancellationToken: ct));
        var listed = Assert.Single(doc.RootElement.GetProperty("sequences").EnumerateArray());
        Assert.Equal("kept_seq", listed.GetProperty("sequence").GetString());
    }

    [Fact]
    public async Task TheRead_ListsASequenceInTheCriticalBand_WhateverMinPercentUsedSays()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912053, "seqcap-srv2", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* A young smallint sequence: 30 percent of 32,767 used, but 8,000 values drawn in a day leaves under 3 days, which is critical by days. */
        await InsertCaptureAsync(connection, ct, "appdb", "young_seq", "smallint", 2_000, short.MaxValue, 1, now.AddDays(-1).AddMinutes(-5));
        await InsertCaptureAsync(connection, ct, "appdb", "young_seq", "smallint", 10_000, short.MaxValue, 1, now.AddMinutes(-5));
        await InsertCaptureAsync(connection, ct, "appdb", "quiet_seq", "bigint", 5, long.MaxValue, 1, now.AddMinutes(-5));

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgSequenceCapacityTools.GetPgSequenceCapacity(
            dataSource, "seqcap-srv2", min_percent_used: 50, cancellationToken: ct));
        var root = doc.RootElement;

        Assert.Equal(1, root.GetProperty("summary").GetProperty("critical").GetInt32());
        Assert.NotEqual("empty", root.TryGetProperty("status", out var status) ? status.GetString() : null);
        var listed = Assert.Single(root.GetProperty("sequences").EnumerateArray());
        Assert.Equal("young_seq", listed.GetProperty("sequence").GetString());
        Assert.Equal("critical", listed.GetProperty("band").GetString());
    }
}
