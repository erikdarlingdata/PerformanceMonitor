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

namespace Darling.Tests;

/// <summary>
/// The autovacuum collector's trigger points against a real PostgreSQL 18 catalog (#12636): the cap, insert vacuums
/// turned off, the unfrozen share of the insert trigger, and temporary tables. #1776 own-store: a scratch database.
/// </summary>
[Collection("live-postgres")]
public sealed class PgAutovacuumThresholdLiveTests
{
    [Fact]
    public async Task TriggerPoints_FollowTheServersOwnRules_AndTemporaryTablesAreLeftOut()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the autovacuum trigger test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 18, "The cap and relallfrozen exist from PostgreSQL 18.");

        const string off = "autovacuum_enabled = off";
        const string inserts = "autovacuum_vacuum_insert_scale_factor = 0.2, autovacuum_vacuum_insert_threshold = 500";
        const string dead = "autovacuum_vacuum_threshold = 50, autovacuum_vacuum_scale_factor = 0.2";
        await CreateAsync(connection, "av_capped", $"{off}, {dead}, autovacuum_vacuum_max_threshold = 100", ct);
        await CreateAsync(connection, "av_cap_off", $"{off}, {dead}, autovacuum_vacuum_max_threshold = -1", ct);
        await CreateAsync(connection, "av_server_cap", off, ct);
        await CreateAsync(connection, "av_insert_off", $"{off}, autovacuum_vacuum_insert_scale_factor = 0.2, autovacuum_vacuum_insert_threshold = -1", ct);
        await CreateAsync(connection, "av_frozen", $"{off}, {inserts}", ct);
        await CreateAsync(connection, "av_unfrozen", $"{off}, {inserts}", ct);
        await ExecuteAsync(connection, "VACUUM (FREEZE, ANALYZE) av_frozen", ct);
        /* A table large enough for the server's own cap, without the rows. */
        await ExecuteAsync(connection, "UPDATE pg_class SET reltuples = 2000000000 WHERE oid = 'av_server_cap'::regclass", ct);
        await ExecuteAsync(connection, $"CREATE TEMP TABLE av_temporary (id int) WITH ({off})", ct);

        await using var setting = new NpgsqlCommand("SELECT current_setting('autovacuum_vacuum_max_threshold')::bigint", connection);
        var serverCap = (long)(await setting.ExecuteScalarAsync(ct))!;

        var rows = await CollectAsync(connection, 18, ct);
        Assert.Equal(100, rows["av_capped"].VacuumThreshold);
        Assert.Equal(250, rows["av_cap_off"].VacuumThreshold);
        Assert.Equal(serverCap, rows["av_server_cap"].VacuumThreshold);
        Assert.Equal(-1, rows["av_insert_off"].InsertVacuumThreshold);
        Assert.Equal(500, rows["av_frozen"].InsertVacuumThreshold);
        Assert.Equal(700, rows["av_unfrozen"].InsertVacuumThreshold);
        Assert.DoesNotContain("av_temporary", rows.Keys);

        /* The arm below 18, run on this server: no cap and no unfrozen share, and -1 still means off. */
        var older = await CollectAsync(connection, 17, ct);
        Assert.Equal(250, older["av_capped"].VacuumThreshold);
        Assert.Equal(700, older["av_frozen"].InsertVacuumThreshold);
        Assert.Equal(-1, older["av_insert_off"].InsertVacuumThreshold);
    }

    private static async Task CreateAsync(NpgsqlConnection connection, string table, string options, CancellationToken ct)
    {
        await ExecuteAsync(connection, $"CREATE TABLE {table} (id int) WITH ({options})", ct);
        await ExecuteAsync(connection, $"INSERT INTO {table} SELECT generate_series(1, 1000)", ct);
        await ExecuteAsync(connection, $"ANALYZE {table}", ct);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<Dictionary<string, PgAutovacuumStatsCollector.Row>> CollectAsync(
        NpgsqlConnection connection, int majorVersion, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = majorVersion },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = connection.Database,
        };
        await using var command = new NpgsqlCommand(PgAutovacuumStatsCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgAutovacuumStatsCollector.Instance.ReadAsync(reader, context, ct);
        return rows.ToDictionary(r => r.TableName, StringComparer.Ordinal);
    }
}
