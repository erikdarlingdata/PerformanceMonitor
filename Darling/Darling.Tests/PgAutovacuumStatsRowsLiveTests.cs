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
/// The rows the autovacuum collector returns (#14673). A table of the same name ahead of pg_catalog on the search path
/// stands in for pg_stat_user_tables, so each counter and timestamp is exact. pg_class and the options are the server's own.
/// </summary>
[Collection("live-postgres")]
public sealed class PgAutovacuumStatsRowsLiveTests
{
    private const string StandIn = """
        CREATE SCHEMA stand_in;
        CREATE TABLE stand_in.pg_stat_user_tables AS SELECT * FROM pg_catalog.pg_stat_user_tables WHERE false;
        SET search_path = stand_in, pg_catalog;
        """;

    [Fact]
    public async Task Thresholds_AddBothTerms_PreferTheTablesOwnOptions_AndStayPositiveWithoutStatistics()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        var major = connection.PostgreSqlVersion.Major;
        Assert.SkipWhen(major < 14, "A table without statistics has reltuples -1 from PostgreSQL 14.");

        await ExecuteAsync(connection, StandIn, ct);
        await AddTableAsync(connection, "server_settings", string.Empty, 1000, ct, dead: 1);
        await AddTableAsync(connection, "own_options",
            "WITH (autovacuum_vacuum_threshold = 7, autovacuum_vacuum_scale_factor = 0.5,"
            + " autovacuum_analyze_threshold = 11, autovacuum_analyze_scale_factor = 0.25,"
            + " autovacuum_vacuum_insert_threshold = 13, autovacuum_vacuum_insert_scale_factor = 0.75)", 1000, ct, dead: 1);
        await AddTableAsync(connection, "no_statistics",
            "WITH (autovacuum_enabled = false, autovacuum_vacuum_threshold = 7, autovacuum_vacuum_scale_factor = 100,"
            + " autovacuum_analyze_threshold = 11, autovacuum_analyze_scale_factor = 100,"
            + " autovacuum_vacuum_insert_threshold = 13, autovacuum_vacuum_insert_scale_factor = 100)", null, ct, dead: 1);

        var rows = (await CollectAsync(connection, major, ct)).ToDictionary(r => r.TableName, StringComparer.Ordinal);

        var server = rows["server_settings"];
        Assert.Equal(await ServerLineAsync(connection, "autovacuum_vacuum", ct), server.VacuumThreshold);
        Assert.Equal(await ServerLineAsync(connection, "autovacuum_analyze", ct), server.AnalyzeThreshold);
        Assert.Equal(await ServerLineAsync(connection, "autovacuum_vacuum_insert", ct), server.InsertVacuumThreshold);

        var own = rows["own_options"];
        Assert.Equal((507L, 261L, 763L), (own.VacuumThreshold, own.AnalyzeThreshold, own.InsertVacuumThreshold));

        var unknown = rows["no_statistics"];
        Assert.Equal((7L, 11L, 13L), (unknown.VacuumThreshold, unknown.AnalyzeThreshold, unknown.InsertVacuumThreshold));
    }

    [Fact]
    public async Task ATableWithAnyPendingWork_IsReturned_WithItsTimesInUtc()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, StandIn, ct);
        await ExecuteAsync(connection, "SET TimeZone = 'Asia/Tokyo'", ct);

        await AddTableAsync(connection, "only_dead", string.Empty, 0, ct, dead: 1);
        await AddTableAsync(connection, "only_changed", string.Empty, 0, ct, changed: 1);
        await AddTableAsync(connection, "only_inserted", string.Empty, 0, ct, inserted: 1);
        await AddTableAsync(connection, "switched_off", "WITH (autovacuum_enabled = false)", 0, ct);
        await AddTableAsync(connection, "nothing_pending", string.Empty, 0, ct);
        await ExecuteAsync(connection, """
            UPDATE stand_in.pg_stat_user_tables
            SET last_vacuum = '2026-03-04 01:00:00+00', last_autovacuum = '2026-03-04 02:00:00+00',
                last_analyze = '2026-03-04 03:00:00+00', last_autoanalyze = '2026-03-04 04:00:00+00'
            WHERE relname = 'only_dead'
            """, ct);

        var rows = await CollectAsync(connection, connection.PostgreSqlVersion.Major, ct);
        Assert.Equal(["only_changed", "only_dead", "only_inserted", "switched_off"],
            rows.Select(r => r.TableName).Order(StringComparer.Ordinal));

        var dead = rows.Single(r => r.TableName == "only_dead");
        Assert.Equal(new DateTime(2026, 3, 4, 1, 0, 0), dead.LastVacuum);
        Assert.Equal(new DateTime(2026, 3, 4, 2, 0, 0), dead.LastAutovacuum);
        Assert.Equal(new DateTime(2026, 3, 4, 3, 0, 0), dead.LastAnalyze);
        Assert.Equal(new DateTime(2026, 3, 4, 4, 0, 0), dead.LastAutoanalyze);

        /* The store's columns take no value of kind Utc, which a time left unconverted has. */
        Assert.All([dead.LastVacuum, dead.LastAutovacuum, dead.LastAnalyze, dead.LastAutoanalyze],
            time => Assert.Equal(DateTimeKind.Unspecified, time!.Value.Kind));

        /* The statement for PostgreSQL 12, which has no insert counter, runs on this server too. */
        var older = await CollectAsync(connection, 12, ct);
        Assert.Equal(["only_changed", "only_dead", "switched_off"],
            older.Select(r => r.TableName).Order(StringComparer.Ordinal));
        Assert.All(older, r => Assert.Equal((-1L, -1L), (r.InsertsSinceVacuum, r.InsertVacuumThreshold)));
    }

    /// <summary>An empty table with the given row estimate (null leaves it without statistics) and its counters.</summary>
    private static async Task AddTableAsync(NpgsqlConnection connection, string table, string options, int? estimate,
        CancellationToken ct, long dead = 0, long changed = 0, long inserted = 0)
    {
        await ExecuteAsync(connection, $"CREATE TABLE public.{table} (id int) {options}", ct);
        if (estimate is not null)
        {
            await ExecuteAsync(connection, $"UPDATE pg_class SET reltuples = {estimate} WHERE oid = 'public.{table}'::regclass", ct);
        }

        await ExecuteAsync(connection, $"""
            INSERT INTO stand_in.pg_stat_user_tables
                (relid, schemaname, relname, n_live_tup, n_dead_tup, n_mod_since_analyze, n_ins_since_vacuum)
            VALUES ('public.{table}'::regclass, 'public', '{table}', 0, {dead}, {changed}, {inserted})
            """, ct);
    }

    /// <summary>The server's own threshold plus its scale factor for 1000 rows.</summary>
    private static async Task<long> ServerLineAsync(NpgsqlConnection connection, string prefix, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT current_setting($1 || '_threshold')::float8 + 1000 * current_setting($1 || '_scale_factor')::float8", connection);
        command.Parameters.AddWithValue(prefix);
        var line = (double)(await command.ExecuteScalarAsync(ct))!;
        Assert.True(line > 0);
        return (long)Math.Round(line);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<PgAutovacuumStatsCollector.Row>> CollectAsync(NpgsqlConnection connection, int major, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = connection.Database,
        };
        await using var command = new NpgsqlCommand(PgAutovacuumStatsCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgAutovacuumStatsCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }
}
