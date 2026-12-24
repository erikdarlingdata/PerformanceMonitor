/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11516: the build before V362 rolled back onto a converted store. Every plan dimension statement it runs
/// (<see cref="OlderBuildPlanDimStatements"/>) executes against a store holding routed stamps and content in a day partition. None may fail,
/// none may delete a fresh routed stamp or change a routed stamp's <c>content_day</c>, and a stamp its trigger writes lands with a NULL
/// <c>content_day</c>, which the current build reads as legacy-routed.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanContentOlderBuildWritesLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.";

    private static readonly DateTime T = new(2026, 5, 4, 10, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateOnly Today = new(2026, 5, 4);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static byte[] Dg(int n) => Convert.FromHexString(n.ToString("x64", CultureInfo.InvariantCulture));

    private static NpgsqlParameter Bytea(byte[] value) => new() { NpgsqlDbType = NpgsqlDbType.Bytea, Value = value };

    private static NpgsqlParameter ByteaArray(params byte[][] values) => new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = values };

    private static NpgsqlParameter Ts(DateTime value) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = value };

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<int> DrainRowsAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        var rows = 0;
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows++;
        }

        return rows;
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>The stamp's route: the day, or null for NULL. Fails when the stamp is gone.</summary>
    private static async Task<DateOnly?> StampDayAsync(NpgsqlConnection connection, int n, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT content_day FROM collect.query_plan_dim_seen WHERE digest = $1", connection);
        command.Parameters.Add(Bytea(Dg(n)));
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"the stamp of digest {n} is gone");
        return reader.IsDBNull(0) ? null : reader.GetFieldValue<DateOnly>(0);
    }

    private static Task<long> StampCountAsync(NpgsqlConnection connection, int n, CancellationToken ct) =>
        CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE digest = $1", ct, Bytea(Dg(n)));

    [Fact]
    public async Task EveryStatementOfTheOlderBuild_RunsAgainstAConvertedStore_WithoutDamagingARoutedStamp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Today), ct);

        const int fresh = 1, stale = 2, legacy = 3, newGz = 4, newText = 5, idle = 6;
        var day = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today };

        /* Two routed stamps with content in today's partition: one fresh, one behind every cutoff the statements below use. */
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES ($1, $2, $4), ($3, $5, $4)",
            ct, Bytea(Dg(fresh)), Ts(T), Bytea(Dg(stale)), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today }, Ts(T.AddDays(-10)));
        await ExecAsync(
            connection,
            "INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES ($1, '\\x1f8b'::bytea, $3), ($2, '\\x1f8b'::bytea, $3)",
            ct, Bytea(Dg(fresh)), Bytea(Dg(stale)), day);

        /* A third routed stamp with content that no older-build statement refreshes. */
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES ($1, $2, $3)",
            ct, Bytea(Dg(idle)), Ts(T.AddDays(-10)), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today });
        await ExecAsync(
            connection,
            "INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES ($1, '\\x1f8b'::bytea, $2)",
            ct, Bytea(Dg(idle)), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Today });

        /* A legacy row with its NULL-routed stamp (the trigger writes it). */
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_plan_dim (digest, query_plan_gz, last_seen) VALUES ($1, '\\x1f8b'::bytea, $2)",
            ct, Bytea(Dg(legacy)), Ts(T.AddHours(-1)));
        Assert.Null(await StampDayAsync(connection, legacy, ct));

        var u = T.AddHours(8);
        var gz = new byte[] { 0x1f, 0x8b };

        /* UpsertSql, compressed branch: a new plan, and the routed digest the older build reports absent and stores again. */
        await ExecAsync(
            connection, OlderBuildPlanDimStatements.UpsertCompressed(), ct,
            ByteaArray(Dg(newGz), Dg(fresh)), ByteaArray(gz, gz), Ts(u));
        Assert.Null(await StampDayAsync(connection, newGz, ct));
        Assert.Equal(Today, await StampDayAsync(connection, fresh, ct));

        /* UpsertSql, text branch. */
        await ExecAsync(
            connection, OlderBuildPlanDimStatements.UpsertText(), ct,
            ByteaArray(Dg(newText)),
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = new[] { "<ShowPlanXML/>" } },
            Ts(u));
        Assert.Null(await StampDayAsync(connection, newText, ct));

        /* TouchSql. */
        await DrainRowsAsync(
            connection, OlderBuildPlanDimStatements.Touch(), ct,
            ByteaArray(Dg(fresh), Dg(stale), Dg(legacy), Dg(newGz)), Ts(u.AddHours(1)));
        Assert.Equal(Today, await StampDayAsync(connection, fresh, ct));
        Assert.Equal(Today, await StampDayAsync(connection, stale, ct));

        /* The plan map's touch arms. */
        await DrainRowsAsync(
            connection, OlderBuildPlanDimStatements.PlanMapTouchArms(), ct,
            ByteaArray(Dg(fresh), Dg(stale), Dg(legacy)),
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 },
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 },
            Ts(u.AddHours(2)));
        Assert.Equal(Today, await StampDayAsync(connection, fresh, ct));
        Assert.Equal(Today, await StampDayAsync(connection, stale, ct));

        /* The dimension GC: the idle routed stamp has no legacy row and is behind the cutoff, so it is retired as an orphan. Every stamp
           the touches above refreshed is ahead of it and stays. */
        await DrainRowsAsync(connection, OlderBuildPlanDimStatements.CursoredDelete(1000, hasCursor: false), ct, Ts(T.AddDays(-5)));
        Assert.Equal(1L, await StampCountAsync(connection, fresh, ct));
        Assert.Equal(Today, await StampDayAsync(connection, fresh, ct));
        Assert.Equal(1L, await StampCountAsync(connection, stale, ct));
        Assert.Equal(0L, await StampCountAsync(connection, idle, ct));
        Assert.Equal(1L, await StampCountAsync(connection, legacy, ct));
        Assert.Equal(1L, await StampCountAsync(connection, newGz, ct));
        Assert.Equal(1L, await StampCountAsync(connection, newText, ct));

        /* PgTableTuning's literal ALTER and, where the store has TimescaleDB, its sweep of untuned hypertables (which never lists the
           partitioned parent or a partition). */
        await ExecAsync(connection, OlderBuildPlanDimStatements.TuningAlter, ct);
        if (await CountAsync(connection, "SELECT count(*) FROM pg_class WHERE oid = to_regclass('timescaledb_information.hypertables')", ct) > 0)
        {
            await using var sweep = new NpgsqlCommand(OlderBuildPlanDimStatements.UntunedHypertablesSql, connection);
            await using var reader = await sweep.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                Assert.DoesNotContain("plan_content", reader.GetString(0), StringComparison.Ordinal);
            }
        }

        /* PlanDimRecompression's UPDATE converts the text row it finds in the legacy table. */
        await ExecAsync(connection, OlderBuildPlanDimStatements.RecompressUpdate, ct, ByteaArray(Dg(newText)), ByteaArray(gz));
        Assert.Equal(1L, await CountAsync(connection, "SELECT count(*) FROM collect.query_plan_dim WHERE digest = $1 AND query_plan_xml IS NULL AND query_plan_gz IS NOT NULL", ct, Bytea(Dg(newText))));

        /* The content of the routed digests is where it was: the older build never names plan_content. */
        Assert.Equal(3L, await CountAsync(connection, "SELECT count(*) FROM collect.plan_content", ct));
        Assert.Equal(0L, await CountAsync(
            connection,
            "SELECT count(*) FROM collect.query_plan_dim_seen WHERE content_day IS NOT NULL AND digest NOT IN ($1, $2)",
            ct, Bytea(Dg(fresh)), Bytea(Dg(stale))));
    }
}
