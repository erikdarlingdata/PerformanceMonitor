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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11516 part 4: the plan dimension's writers (the two-step insert, the touch), both stamp GCs and the stamp-only existence probe, on a
/// store at V362. Every statement runs against the store's own tables, with the collection timestamp passed in, so no test reads a clock.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanContentWriterLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.";

    private static readonly DateTime T = new(2026, 5, 4, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateOnly TDay = new(2026, 5, 4);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static byte[] Dg(int n) => Convert.FromHexString(n.ToString("x64", CultureInfo.InvariantCulture));

    private static NpgsqlParameter Bytea(byte[] value) => new() { NpgsqlDbType = NpgsqlDbType.Bytea, Value = value };

    private static NpgsqlParameter Ts(DateTime value) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = value };

    private static NpgsqlParameter Day(DateOnly value) => new() { NpgsqlDbType = NpgsqlDbType.Date, Value = value };

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters) =>
        Convert.ToInt64(await ScalarAsync(connection, sql, ct, parameters), CultureInfo.InvariantCulture);

    private static async Task FlushAsync(NpgsqlConnection connection, DateTime collectionTime, IEnumerable<(byte[] Digest, string Payload)> plans, bool compress, CancellationToken ct)
    {
        var batch = new PayloadDimensionBatch();
        foreach (var (digest, payload) in plans)
        {
            batch.Add(PayloadDimensions.QueryPlanDimTable, digest, payload);
        }

        await using var transaction = await connection.BeginTransactionAsync(ct);
        await PayloadDimensionWriter.FlushAsync(connection, transaction, batch, collectionTime, ct, compress);
        await transaction.CommitAsync(ct);
    }

    private static async Task SeedLegacyAsync(NpgsqlConnection connection, byte[] digest, string xml, DateTime lastSeen, CancellationToken ct)
    {
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3)",
            ct, Bytea(digest), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = xml }, Ts(lastSeen));
    }

    private static async Task SeedRoutedStampAsync(NpgsqlConnection connection, byte[] digest, DateTime lastSeen, DateOnly day, CancellationToken ct)
    {
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES ($1, $2, $3)",
            ct, Bytea(digest), Ts(lastSeen), Day(day));
    }

    private static async Task SeedNullStampAsync(NpgsqlConnection connection, byte[] digest, DateTime lastSeen, CancellationToken ct)
    {
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim_seen (digest, last_seen) VALUES ($1, $2)",
            ct, Bytea(digest), Ts(lastSeen));
    }

    private static async Task<DateTime> StampLastSeenAsync(NpgsqlConnection connection, byte[] digest, CancellationToken ct) =>
        (DateTime)(await ScalarAsync(connection, "SELECT last_seen FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(digest)))!;

    private static async Task<DateOnly?> DayAsync(NpgsqlConnection connection, string sql, byte[] digest, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(Bytea(digest));
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return reader.IsDBNull(0) ? null : reader.GetFieldValue<DateOnly>(0);
    }

    private static Task<DateOnly?> StampDayAsync(NpgsqlConnection connection, byte[] digest, CancellationToken ct) =>
        DayAsync(connection, "SELECT content_day FROM collect.query_plan_dim_seen WHERE digest = $1", digest, ct);

    private static Task<long> StampCountAsync(NpgsqlConnection connection, byte[] digest, CancellationToken ct) =>
        CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(digest));

    private static Task<long> ContentCountAsync(NpgsqlConnection connection, byte[] digest, CancellationToken ct) =>
        CountAsync(connection, "SELECT count(*) FROM collect.plan_content WHERE digest = $1", ct, Bytea(digest));

    /// <summary>The routed read of <paramref name="digests"/>: the text of each digest's content (the gzip column resolved), or null.</summary>
    private static async Task<Dictionary<string, string?>> RoutedReadAsync(NpgsqlConnection connection, byte[][] digests, CancellationToken ct)
    {
        var sql =
            "SELECT u.digest, c.query_plan_xml, c.query_plan_gz FROM unnest($1::bytea[]) AS u(digest)"
            + PayloadDimensions.RoutedPlanContentLateral("s", "u.digest");
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = digests });
        var found = new Dictionary<string, string?>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            found[Convert.ToHexString(reader.GetFieldValue<byte[]>(0))] = PayloadDimensions.ResolveContent(
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetFieldValue<byte[]>(2));
        }

        return found;
    }

    /// <summary>The existence probe of <paramref name="digests"/>: the digests whose content reads as present.</summary>
    private static async Task<HashSet<string>> PresentAsync(NpgsqlConnection connection, byte[][] digests, CancellationToken ct)
    {
        var sql =
            "SELECT u.digest FROM unnest($1::bytea[]) AS u(digest)"
            + PayloadDimensions.RoutedPlanContentExists("s", "u.digest")
            + "\nWHERE c.present IS NOT NULL";
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = digests });
        var present = new HashSet<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            present.Add(Convert.ToHexString(reader.GetFieldValue<byte[]>(0)));
        }

        return present;
    }

    private static async Task<List<string>> TouchAsync(NpgsqlConnection connection, byte[][] digests, DateTime at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PayloadDimensions.TouchSql(PayloadDimensions.QueryPlanDimTable), connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = digests });
        command.Parameters.Add(Ts(at));
        var absent = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            absent.Add(Convert.ToHexString(reader.GetFieldValue<byte[]>(0)));
        }

        return absent;
    }

    private static async Task<int> LegacyGcAsync(NpgsqlConnection connection, DateTime cutoff, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PayloadDimensions.CursoredDeleteSql(PayloadDimensions.QueryPlanDimTable, 1000, hasCursor: false), connection);
        command.Parameters.Add(Ts(cutoff));
        var rows = 0;
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows++;
        }

        return rows;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ANewPlan_WritesOneStampWithTodaysContentDay_AndOneContentRow(bool compress)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(TDay), ct);

        var xml = "<ShowPlanXML a=\"new\"/>";
        var digest = PayloadDimensions.Digest(xml);
        await FlushAsync(connection, T, [(digest, xml)], compress, ct);

        Assert.Equal(1L, await StampCountAsync(connection, digest, ct));
        Assert.Equal(TDay, await StampDayAsync(connection, digest, ct));
        Assert.Equal(T, await StampLastSeenAsync(connection, digest, ct));
        Assert.Equal(1L, await ContentCountAsync(connection, digest, ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
        Assert.Equal(
            PlanContentPartitions.PartitionName(TDay),
            (string)(await ScalarAsync(connection, "SELECT c.relname::text FROM collect.plan_content p JOIN pg_class c ON c.oid = p.tableoid WHERE p.digest = $1", ct, Bytea(digest)))!);
        Assert.Equal(TDay, await DayAsync(connection, "SELECT day FROM collect.plan_content WHERE digest = $1", digest, ct));

        await using var read = new NpgsqlCommand("SELECT query_plan_xml, query_plan_gz FROM collect.plan_content WHERE digest = $1", connection);
        read.Parameters.Add(Bytea(digest));
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal(compress, reader.IsDBNull(0));
        Assert.Equal(!compress, reader.IsDBNull(1));
        Assert.Equal(xml, PayloadDimensions.ResolveContent(reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1)));
    }

    [Fact]
    public async Task AReSighting_OfARoutedDigest_WritesNoContent_AndKeepsItsContentDay()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);

        var xml = "<ShowPlanXML a=\"routed\"/>";
        var digest = PayloadDimensions.Digest(xml);
        await FlushAsync(connection, T, [(digest, xml)], compress: true, ct);

        /* Inside the guard, past it, and two days later: no second content row, the day stays, the stamp's last_seen follows the sighting. */
        await FlushAsync(connection, T.AddHours(2), [(digest, xml)], compress: true, ct);
        Assert.Equal(T, await StampLastSeenAsync(connection, digest, ct));
        await FlushAsync(connection, T.AddHours(7), [(digest, xml)], compress: true, ct);
        Assert.Equal(T.AddHours(7), await StampLastSeenAsync(connection, digest, ct));
        await FlushAsync(connection, T.AddDays(2), [(digest, xml)], compress: true, ct);

        Assert.Equal(1L, await ContentCountAsync(connection, digest, ct));
        Assert.Equal(TDay, await StampDayAsync(connection, digest, ct));
        Assert.Equal(T.AddDays(2), await StampLastSeenAsync(connection, digest, ct));
    }

    /// <summary>
    /// The routed GC deletes a stamp and leaves its content row, which stays until its day's partition expires. The digest arrives again on that
    /// day: the new stamp names the day, and plan_content, which holds one row per (digest, day), keeps the row that is there.
    /// </summary>
    [Fact]
    public async Task AReSighting_AfterTheStampWasDeleted_OnTheDayItsContentRowIsOn_WritesTheStamp_AndNoSecondContentRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(TDay), ct);

        var xml = "<ShowPlanXML a=\"again\"/>";
        var digest = PayloadDimensions.Digest(xml);
        await FlushAsync(connection, T, [(digest, xml)], compress: true, ct);
        await ExecAsync(connection, "DELETE FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(digest));
        Assert.Equal(0L, await StampCountAsync(connection, digest, ct));

        await FlushAsync(connection, T.AddHours(1), [(digest, xml)], compress: true, ct);

        Assert.Equal(1L, await StampCountAsync(connection, digest, ct));
        Assert.Equal(TDay, await StampDayAsync(connection, digest, ct));
        Assert.Equal(T.AddHours(1), await StampLastSeenAsync(connection, digest, ct));
        Assert.Equal(1L, await ContentCountAsync(connection, digest, ct));
        Assert.Equal(xml, (await RoutedReadAsync(connection, [digest], ct))[Convert.ToHexString(digest)]);
    }

    [Fact]
    public async Task AReSighting_OfANullRoutedDigestWithALegacyRow_WritesNothing_AndKeepsReadingTheLegacyRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);

        var xml = "<ShowPlanXML a=\"legacy\"/>";
        var digest = PayloadDimensions.Digest(xml);
        await SeedLegacyAsync(connection, digest, "legacy-content", T.AddDays(-10), ct);
        Assert.Null(await StampDayAsync(connection, digest, ct));

        await FlushAsync(connection, T, [(digest, xml)], compress: true, ct);

        Assert.Equal(0L, await ContentCountAsync(connection, digest, ct));
        Assert.Null(await StampDayAsync(connection, digest, ct));
        Assert.Equal(T, await StampLastSeenAsync(connection, digest, ct));
        Assert.Equal("legacy-content", (await RoutedReadAsync(connection, [digest], ct))[Convert.ToHexString(digest)]);
    }

    [Fact]
    public async Task Touch_RefreshesBothKinds_NeverChangesContentDay_AndReportsAbsentDigests()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);

        var old = T.AddDays(-3);
        var routed = Dg(1);
        var legacy = Dg(2);
        var nullNoRow = Dg(3);
        var noStamp = Dg(4);
        var unstampedLegacy = Dg(5);
        await SeedRoutedStampAsync(connection, routed, old, new DateOnly(2026, 5, 1), ct);
        await SeedLegacyAsync(connection, legacy, "legacy", old, ct);
        await SeedNullStampAsync(connection, nullNoRow, old, ct);
        await SeedLegacyAsync(connection, unstampedLegacy, "legacy-no-stamp", old, ct);
        await ExecAsync(connection, "DELETE FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(unstampedLegacy));

        var absent = await TouchAsync(connection, [routed, legacy, nullNoRow, noStamp, unstampedLegacy], T, ct);

        /* A stamp with a day reads present with no content row behind it; a legacy row with no stamp is present and gets a NULL-routed stamp. */
        Assert.Equal(new[] { Convert.ToHexString(nullNoRow), Convert.ToHexString(noStamp) }.Order(StringComparer.Ordinal), absent);
        Assert.Equal(T, await StampLastSeenAsync(connection, routed, ct));
        Assert.Equal(new DateOnly(2026, 5, 1), await StampDayAsync(connection, routed, ct));
        Assert.Equal(T, await StampLastSeenAsync(connection, legacy, ct));
        Assert.Null(await StampDayAsync(connection, legacy, ct));
        Assert.Equal(T, await StampLastSeenAsync(connection, nullNoRow, ct));
        Assert.Equal(T, await StampLastSeenAsync(connection, unstampedLegacy, ct));
        Assert.Null(await StampDayAsync(connection, unstampedLegacy, ct));
        Assert.Equal(0L, await StampCountAsync(connection, noStamp, ct));

        /* The legacy row's own last_seen is not refreshed: liveness lives on the stamp. */
        Assert.Equal(old, (DateTime)(await ScalarAsync(connection, "SELECT last_seen FROM collect.query_plan_dim WHERE digest = $1", ct, Bytea(legacy)))!);
    }

    [Fact]
    public async Task TheLegacyGc_NeverDeletesARoutedStamp_AndTheRoutedGc_NeverDeletesANullRoutedStampOrAContentRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var old = T.AddDays(-30);
        var cutoff = T.AddDays(-10);
        var routed = Dg(1);
        var legacy = Dg(2);
        var orphan = Dg(3);
        var fresh = Dg(4);
        await SeedRoutedStampAsync(connection, routed, old, new DateOnly(2026, 4, 4), ct);
        await ExecAsync(
            connection,
            "INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES ($1, $2, $3)",
            ct, Bytea(routed), Bytea(PayloadDimensions.CompressContent("routed-content")), Day(new DateOnly(2026, 4, 4)));
        await SeedRoutedStampAsync(connection, fresh, T, TDay, ct);
        await SeedLegacyAsync(connection, legacy, "legacy-content", old, ct);
        await SeedNullStampAsync(connection, orphan, old, ct);

        /* The legacy GC retires the NULL-routed stamps (and the legacy row) and leaves both routed stamps. */
        Assert.Equal(2, await LegacyGcAsync(connection, cutoff, ct));
        Assert.Equal(1L, await StampCountAsync(connection, routed, ct));
        Assert.Equal(1L, await StampCountAsync(connection, fresh, ct));
        Assert.Equal(0L, await StampCountAsync(connection, legacy, ct));
        Assert.Equal(0L, await StampCountAsync(connection, orphan, ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));

        /* Two NULL-routed stamps, one with a legacy row, behind the cutoff again: the routed GC takes only the routed stamp. */
        await SeedLegacyAsync(connection, legacy, "legacy-content", old, ct);
        await SeedNullStampAsync(connection, orphan, old, ct);
        var result = await DarlingRetention.RunRoutedStampGcAsync(source, cutoff, logger: null, ct);

        Assert.False(result.Failed);
        Assert.True(result.Finished);
        Assert.Equal(1, result.Deleted);
        Assert.Equal(0L, await StampCountAsync(connection, routed, ct));
        Assert.Equal(1L, await StampCountAsync(connection, fresh, ct));
        Assert.Equal(1L, await StampCountAsync(connection, legacy, ct));
        Assert.Equal(1L, await StampCountAsync(connection, orphan, ct));
        Assert.Equal(1L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));

        /* Content is not the GC's: the row of the deleted stamp leaves with its partition. */
        Assert.Equal(1L, await ContentCountAsync(connection, routed, ct));
    }

    [Fact]
    public async Task TheRoutedGc_ReportsFinished_OnlyOnThePassThatEmptiesWhatIsDue()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var cutoff = T.AddDays(-10);
        for (var i = 1; i <= 5; i++)
        {
            await SeedRoutedStampAsync(connection, Dg(i), T.AddDays(-30).AddMinutes(i), new DateOnly(2026, 4, 4), ct);
        }

        /* One batch of two stops on a full batch: not finished, and the cursor-less rest is still there. */
        var first = await DarlingRetention.RunRoutedStampGcAsync(source, cutoff, logger: null, ct, pacer: null, cap: 2, maxBatches: 1);
        Assert.Equal(2, first.Deleted);
        Assert.False(first.Finished);
        Assert.Equal(3L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen", ct));

        /* The pass that drains the rest ends on a short batch. */
        var second = await DarlingRetention.RunRoutedStampGcAsync(source, cutoff, logger: null, ct, pacer: null, cap: 2);
        Assert.Equal(3, second.Deleted);
        Assert.True(second.Finished);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen", ct));

        /* A pass over nothing is finished. */
        var third = await DarlingRetention.RunRoutedStampGcAsync(source, cutoff, logger: null, ct, pacer: null, cap: 2);
        Assert.Equal(0, third.Deleted);
        Assert.True(third.Finished);
    }

    [Fact]
    public async Task TheExistenceProbe_ReadsARoutedStampPresentWithoutItsContent_AndProbesTheLegacyTableForTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);

        var routedNoContent = Dg(1);
        var nullNoLegacy = Dg(2);
        var legacyNoStamp = Dg(3);
        var legacyWithStamp = Dg(4);
        var nothing = Dg(5);
        await SeedRoutedStampAsync(connection, routedNoContent, T, TDay, ct);
        await SeedNullStampAsync(connection, nullNoLegacy, T, ct);
        await SeedLegacyAsync(connection, legacyNoStamp, "legacy", T, ct);
        await ExecAsync(connection, "DELETE FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(legacyNoStamp));
        await SeedLegacyAsync(connection, legacyWithStamp, "legacy", T, ct);

        var present = await PresentAsync(connection, [routedNoContent, nullNoLegacy, legacyNoStamp, legacyWithStamp, nothing], ct);

        Assert.Equal(
            new[] { Convert.ToHexString(routedNoContent), Convert.ToHexString(legacyNoStamp), Convert.ToHexString(legacyWithStamp) }.Order(StringComparer.Ordinal),
            present.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task AnInsert_ForADayWithNoPartition_LandsInDefault_NamesThatDayOnItsStamp_AndReadsBack()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);

        var farDay = new DateOnly(2031, 6, 1);
        var xml = "<ShowPlanXML a=\"far\"/>";
        var digest = PayloadDimensions.Digest(xml);
        await FlushAsync(connection, farDay.ToDateTime(new TimeOnly(9, 0)), [(digest, xml)], compress: true, ct);

        Assert.Equal(farDay, await StampDayAsync(connection, digest, ct));
        Assert.Equal(
            PlanContentPartitions.DefaultPartitionName,
            (string)(await ScalarAsync(connection, "SELECT c.relname::text FROM collect.plan_content p JOIN pg_class c ON c.oid = p.tableoid WHERE p.digest = $1", ct, Bytea(digest)))!);
        Assert.Equal(xml, (await RoutedReadAsync(connection, [digest], ct))[Convert.ToHexString(digest)]);
    }

    [Fact]
    public async Task AReSighting_WhileTheGcIsDeletingItsStamp_WaitsForTheDelete_ThenWritesTheStampAndTheContent()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var gc = await OpenAsync(scratch, ct);
        await using var writer = await OpenAsync(scratch, ct);
        await using var observer = await OpenAsync(scratch, ct);

        var xml = "<ShowPlanXML a=\"resighted\"/>";
        var digest = PayloadDimensions.Digest(xml);
        await SeedRoutedStampAsync(gc, digest, T.AddDays(-30), new DateOnly(2026, 4, 4), ct);
        await ExecAsync(gc, PlanContentPartitions.CreateDaySql(TDay), ct);

        /* The held hook: the GC's session has deleted the stale stamp and has not committed. */
        await using var gcTransaction = await gc.BeginTransactionAsync(ct);
        await ExecAsync(gc, "DELETE FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(digest));

        var pid = Convert.ToInt32(await ScalarAsync(writer, "SELECT pg_backend_pid()", ct), CultureInfo.InvariantCulture);
        var write = FlushAsync(writer, T, [(digest, xml)], compress: true, ct);

        /* The writer's stamp insert waits on the deleter. Released only once the lock wait is observed, so the order is the one under test. */
        using var give = CancellationTokenSource.CreateLinkedTokenSource(ct);
        give.CancelAfter(TimeSpan.FromSeconds(60));
        while (Convert.ToInt64(await ScalarAsync(observer, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock'", give.Token, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = pid }), CultureInfo.InvariantCulture) == 0)
        {
            Assert.False(write.IsCompleted, "the re-sighting must wait for the stamp's deleter");
            await Task.Delay(25, give.Token);
        }

        await gcTransaction.CommitAsync(ct);
        await write;

        Assert.Equal(1L, await StampCountAsync(observer, digest, ct));
        Assert.Equal(TDay, await StampDayAsync(observer, digest, ct));
        Assert.Equal(1L, await ContentCountAsync(observer, digest, ct));
        Assert.Equal(xml, (await RoutedReadAsync(observer, [digest], ct))[Convert.ToHexString(digest)]);
    }

    /// <summary>
    /// A legacy plan's stamp is refreshed by a touch that has not committed when the legacy GC's batch runs. The touch leaves the legacy
    /// row's own last_seen alone, so only the stamp tells the batch that the plan was seen again. The batch skips the stamp the open touch
    /// holds, so once the touch commits the stamp keeps its fresh last_seen and the plan keeps its legacy row, while a stale plan nothing
    /// touched is still retired in the same batch. The batch either finishes or waits on the stamp's lock, and the touch commits only after
    /// one of the two is seen.
    /// </summary>
    [Fact]
    public async Task TheLegacyGc_SkipsAStampAnOpenTouchHolds_AndKeepsItsStampAndItsLegacyRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var gc = await OpenAsync(scratch, ct);
        await using var toucher = await OpenAsync(scratch, ct);
        await using var observer = await OpenAsync(scratch, ct);

        var old = T.AddDays(-30);
        var cutoff = T.AddDays(-10);
        var touched = Dg(1);
        var untouched = Dg(2);
        await SeedLegacyAsync(observer, touched, "touched-content", old, ct);
        await SeedLegacyAsync(observer, untouched, "untouched-content", old, ct);

        /* The held hook: the touch's session has refreshed the stamp and has not committed. */
        await using var touchTransaction = await toucher.BeginTransactionAsync(ct);
        await using (var touch = new NpgsqlCommand(PayloadDimensions.TouchSql(PayloadDimensions.QueryPlanDimTable), toucher, touchTransaction))
        {
            touch.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = new[] { touched } });
            touch.Parameters.Add(Ts(T));
            await using var absent = await touch.ExecuteReaderAsync(ct);
            Assert.False(await absent.ReadAsync(ct));
        }

        var pid = Convert.ToInt32(await ScalarAsync(gc, "SELECT pg_backend_pid()", ct), CultureInfo.InvariantCulture);
        var gcRun = LegacyGcAsync(gc, cutoff, ct);

        /* Released only once the batch has finished or is waiting on a lock, so the commit comes after the batch has judged the stamp. */
        using var give = CancellationTokenSource.CreateLinkedTokenSource(ct);
        give.CancelAfter(TimeSpan.FromSeconds(60));
        while (!gcRun.IsCompleted
            && Convert.ToInt64(await ScalarAsync(observer, "SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock'", give.Token, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = pid }), CultureInfo.InvariantCulture) == 0)
        {
            await Task.Delay(25, give.Token);
        }

        await touchTransaction.CommitAsync(ct);
        Assert.Equal(1, await gcRun);

        Assert.Equal(1L, await StampCountAsync(observer, touched, ct));
        Assert.Equal(T, await StampLastSeenAsync(observer, touched, ct));
        Assert.Null(await StampDayAsync(observer, touched, ct));
        Assert.Equal(1L, await CountAsync(observer, "SELECT count(*) FROM collect.query_plan_dim WHERE digest = $1", ct, Bytea(touched)));
        Assert.Equal("touched-content", (await RoutedReadAsync(observer, [touched], ct))[Convert.ToHexString(touched)]);
        Assert.Equal(0L, await StampCountAsync(observer, untouched, ct));
        Assert.Equal(0L, await CountAsync(observer, "SELECT count(*) FROM collect.query_plan_dim WHERE digest = $1", ct, Bytea(untouched)));
    }

    /// <summary>
    /// The legacy GC's batch has locked a stale legacy stamp and not committed (#11570). A touch of the same digest skips the locked stamp,
    /// and the legacy row is still visible to its snapshot, so the plan would read as present while the GC went on to delete it. The test
    /// asserts the touch reports the digest absent, so the collector fetches the plan again. When the batch rolls back instead (the stamp was only
    /// locked, not deleted), the next touch refreshes the stamp and reports nothing absent: the skipped stamp costs one extra fetch.
    /// </summary>
    [Fact]
    public async Task ATouch_OfALegacyStampTheGcHasLocked_ReportsTheDigestAbsent_UntilTheBatchLetsGo()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var gc = await OpenAsync(scratch, ct);
        await using var toucher = await OpenAsync(scratch, ct);

        var old = T.AddDays(-30);
        var locked = Dg(1);
        await SeedLegacyAsync(toucher, locked, "locked-content", old, ct);

        await using (var gcTransaction = await gc.BeginTransactionAsync(ct))
        {
            await using (var batch = new NpgsqlCommand(PayloadDimensions.CursoredDeleteSql(PayloadDimensions.QueryPlanDimTable, 1000, hasCursor: false), gc, gcTransaction))
            {
                batch.Parameters.Add(Ts(T.AddDays(-10)));
                var deleted = 0;
                await using var reader = await batch.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    deleted++;
                }

                Assert.Equal(1, deleted);
            }

            Assert.Equal([Convert.ToHexString(locked)], await TouchAsync(toucher, [locked], T, ct));
            await gcTransaction.RollbackAsync(ct);
        }

        Assert.Empty(await TouchAsync(toucher, [locked], T, ct));
        Assert.Equal(T, await StampLastSeenAsync(toucher, locked, ct));
        Assert.Equal("locked-content", (await RoutedReadAsync(toucher, [locked], ct))[Convert.ToHexString(locked)]);
    }

    /// <summary>
    /// The routed stamp GC's batch has locked a stale routed stamp and not committed (#11570). A touch of the same digest skips the locked
    /// stamp, and a stamp that names a day would read as present while the GC went on to delete it. The test asserts the touch reports the
    /// digest absent. When the batch rolls back instead, the next touch refreshes the stamp and reports nothing absent.
    /// </summary>
    [Fact]
    public async Task ATouch_OfARoutedStampTheGcHasLocked_ReportsTheDigestAbsent_UntilTheBatchLetsGo()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var gc = await OpenAsync(scratch, ct);
        await using var toucher = await OpenAsync(scratch, ct);

        var old = T.AddDays(-30);
        var locked = Dg(1);
        await SeedRoutedStampAsync(toucher, locked, old, DateOnly.FromDateTime(old), ct);

        await using (var gcTransaction = await gc.BeginTransactionAsync(ct))
        {
            await using (var batch = new NpgsqlCommand(PayloadDimensions.RoutedStampDeleteSql(1000, hasCursor: false), gc, gcTransaction))
            {
                batch.Parameters.Add(Ts(T.AddDays(-10)));
                var deleted = 0;
                await using var reader = await batch.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    deleted++;
                }

                Assert.Equal(1, deleted);
            }

            Assert.Equal([Convert.ToHexString(locked)], await TouchAsync(toucher, [locked], T, ct));
            await gcTransaction.RollbackAsync(ct);
        }

        Assert.Empty(await TouchAsync(toucher, [locked], T, ct));
        Assert.Equal(T, await StampLastSeenAsync(toucher, locked, ct));
    }

    /// <summary>
    /// A fresh stamp is inside the refresh guard, so the touch leaves it alone and reports nothing absent (#11570). The skipped-stale-stamp
    /// arm of the touch applies only to a stamp older than the guard: without that condition every fresh stamp, a legacy NULL-routed
    /// one with its legacy row and a routed one, would read absent on every touch and send the collector to fetch its plan again each cycle.
    /// No lock is held, and the stamps keep the <c>last_seen</c> they were seeded with.
    /// </summary>
    [Fact]
    public async Task ATouch_OfAFreshStamp_ReportsNothingAbsent_AndLeavesItsLastSeenAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);

        var fresh = T.AddHours(-1);
        var legacy = Dg(1);
        var routed = Dg(2);
        await SeedLegacyAsync(connection, legacy, "legacy-content", fresh, ct);
        await SeedNullStampAsync(connection, legacy, fresh, ct);
        await SeedRoutedStampAsync(connection, routed, fresh, DateOnly.FromDateTime(fresh), ct);

        Assert.Empty(await TouchAsync(connection, [legacy, routed], T, ct));
        Assert.Equal(fresh, await StampLastSeenAsync(connection, legacy, ct));
        Assert.Equal(fresh, await StampLastSeenAsync(connection, routed, ct));
    }

    [Fact]
    public async Task TheInsert_IsAtomic_AFailureInTheContentInsertLeavesNoStamp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);

        /* A trigger on this scratch store's content table refuses every row, the held failure inside the content insert. */
        await ExecAsync(
            connection,
            @"CREATE FUNCTION collect.refuse_plan_content() RETURNS trigger LANGUAGE plpgsql AS $f$
              BEGIN RAISE EXCEPTION 'content insert refused' USING ERRCODE = 'P0001'; END $f$;
              CREATE TRIGGER refuse_plan_content BEFORE INSERT ON collect.plan_content
                  FOR EACH ROW EXECUTE FUNCTION collect.refuse_plan_content();",
            ct);

        var xml = "<ShowPlanXML a=\"atomic\"/>";
        var digest = PayloadDimensions.Digest(xml);
        /* The statement runs on its own in autocommit, so only the statement's own atomicity can undo the stamp. */
        var failure = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(
            connection,
            PayloadDimensions.UpsertSql(PayloadDimensions.QueryPlanDimTable, compressContent: false),
            ct,
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = new[] { digest } },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = new[] { xml } },
            Ts(T)));
        Assert.Equal("P0001", failure.SqlState);

        Assert.Equal(0L, await StampCountAsync(connection, digest, ct));
        Assert.Equal(0L, await ContentCountAsync(connection, digest, ct));

        /* With the trigger gone the same sighting writes both. */
        await ExecAsync(connection, "DROP TRIGGER refuse_plan_content ON collect.plan_content", ct);
        await FlushAsync(connection, T, [(digest, xml)], compress: true, ct);
        Assert.Equal(1L, await StampCountAsync(connection, digest, ct));
        Assert.Equal(1L, await ContentCountAsync(connection, digest, ct));
    }
}
