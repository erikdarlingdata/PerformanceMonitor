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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12361: the estimated-plan phase of <c>pg_plan_capture</c>. The test store is also the target: the statement runs in the database the stats name,
/// signed in through the same connection string the store uses.
/// </summary>
[Collection("live-postgres")]
public sealed class PgGenericPlanPhaseLiveTests
{
    private const int ServerId = 7;
    private const long Plannable = 1001;
    private const long Utility = 1002;
    private const long LongText = 1003;
    private const long AlreadyCaptured = 1004;
    private const long NoText = 1005;
    private const long UpdateText = 1006;

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the estimated plan tests.");
        return connectionString!;
    }

    private static async Task ExecAsync(NpgsqlDataSource store, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = store.CreateCommand(sql);
        foreach (var value in parameters)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedAsync(NpgsqlDataSource store, string database, DateTime now, CancellationToken ct)
    {
        var recent = DateTime.SpecifyKind(now.AddHours(-1), DateTimeKind.Unspecified);
        var statements = new (long QueryId, double TotalMs, string? Text)[]
        {
            (Plannable, 9000, "select relname from pg_catalog.pg_class where oid = $1"),
            (Utility, 8000, "VACUUM pg_catalog.pg_class"),
            /* 2,000 bytes: pg_stat_statements keeps the whole text whatever track_activity_query_size says, so a text past 1,024 is planned (#12364). */
            (LongText, 7000, "select 1 /* " + new string('x', 1980) + " */"),
            (UpdateText, 4000, "update pg_catalog.pg_class set relname = relname where oid = $1"),
            (AlreadyCaptured, 6000, "select relname from pg_catalog.pg_class where relname = $1"),
            (NoText, 5000, null),
        };

        long id = 1;
        foreach (var (queryId, totalMs, text) in statements)
        {
            await ExecAsync(store,
                "INSERT INTO collect.pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, delta_total_exec_time_ms, database_name) "
                + "VALUES ($1, $2, $3, 's', $4, $5, $6)",
                ct, id++, recent, ServerId, queryId, (long)totalMs, database);
            if (text is not null)
            {
                await ExecAsync(store,
                    "INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen) VALUES ($1, $2, $3, $4, $4)",
                    ct, ServerId, queryId, text, recent);
            }
        }

        /* A plan auto_explain captured an hour ago keeps its statement out of the pass. It names no plan_source, so it reads auto_explain. */
        await ExecAsync(store,
            "INSERT INTO collect.pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json) "
            + "VALUES (900, $1, $2, 's', $3, 'h', 12.5, 1, 'Seq Scan', '{}')",
            ct, recent, ServerId, AlreadyCaptured);
    }

    private static Task<PgGenericPlanPhase.Outcome?> RunPhaseAsync(
        NpgsqlDataSource store, string connectionString, int major, DateTime now, CancellationToken ct, bool enabled = true, bool login = true) =>
        PgGenericPlanPhase.RunAsync(
            store, ServerId, _ => Task.FromResult(enabled), login, major,
            _ => (connectionString, null),
            PgGenericPlanPhase.StoreWriter(store, null, ServerId, "s"),
            null, now, PgGenericPlanPhase.Budget, ct);

    private static async Task<List<(long QueryId, string Source, double? DurationMs, string PlanJson)>> StoredAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        var rows = new List<(long, string, double?, string)>();
        await using var command = store.CreateCommand(
            "SELECT query_id, plan_source, duration_ms, plan_json FROM collect.pg_plan_capture WHERE server_id = $1 AND plan_source = 'generic'");
        command.Parameters.AddWithValue(ServerId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetInt64(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetDouble(2), reader.GetString(3)));
        }

        return rows;
    }

    [Fact]
    public async Task OnePass_PlansTheSelectOnly_CountsTheSkips_AndASecondPassInsideAnHourPlansNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = LiveClock.NowNotAfterReal();
        await SeedAsync(store, scratch.DatabaseName, now, ct);

        var first = await RunPhaseAsync(store, scratch.ConnectionString, 17, now, ct);

        Assert.NotNull(first);
        Assert.True(first!.Value.Planned == 2, first.Value.Note());
        Assert.Equal(0, first.Value.Failed);
        Assert.Equal(2, first.Value.NotSelect);
        Assert.Equal(1, first.Value.NoText);
        Assert.Contains("2 planned", first.Value.Note(), StringComparison.Ordinal);
        Assert.Contains("2 not a SELECT", first.Value.Note(), StringComparison.Ordinal);

        var stored = await StoredAsync(store, ct);
        Assert.Equal(new[] { Plannable, LongText }, stored.Select(r => r.QueryId).OrderBy(q => q).ToArray());
        var row = stored.Single(r => r.QueryId == Plannable);
        Assert.Null(row.DurationMs);
        using (var plan = JsonDocument.Parse(row.PlanJson))
        {
            Assert.True(plan.RootElement.TryGetProperty("Plan", out var root));
            Assert.False(string.IsNullOrEmpty(root.GetProperty("Node Type").GetString()));
        }

        /* A second pass inside the hour is not due: no new row, and no note. */
        var second = await RunPhaseAsync(store, scratch.ConnectionString, 17, now.AddMinutes(30), ct);
        Assert.Null(second);
        Assert.Equal(2, (await StoredAsync(store, ct)).Count);

        /* And the auto_explain row is untouched: it still reads auto_explain with its duration. */
        await using var check = store.CreateCommand("SELECT plan_source, duration_ms FROM collect.pg_plan_capture WHERE collection_id = 900");
        await using var reader = await check.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal("auto_explain", reader.GetString(0));
        Assert.Equal(12.5, reader.GetDouble(1));
    }

    private static async Task SeedStatementAsync(NpgsqlDataSource store, string database, DateTime now, long id, long queryId, long totalMs, string text)
    {
        var recent = DateTime.SpecifyKind(now.AddHours(-1), DateTimeKind.Unspecified);
        await ExecAsync(store,
            "INSERT INTO collect.pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, delta_total_exec_time_ms, database_name) "
            + "VALUES ($1, $2, $3, 's', $4, $5, $6)",
            CancellationToken.None, id, recent, ServerId, queryId, totalMs, database);
        await ExecAsync(store,
            "INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen) VALUES ($1, $2, $3, $4, $4)",
            CancellationToken.None, ServerId, queryId, text, recent);
    }

    /// <summary>#12364: statements the phase can never plan do not hold the top slots. The ten costliest here are UPDATEs, and the pass still plans every SELECT below them.</summary>
    [Fact]
    public async Task TheTenCostliestStatementsAreUpdates_TheSelectsBelowThemArePlannedInOnePass()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        PgGenericPlanPhase.ForgetFailures(ServerId);
        var now = LiveClock.NowNotAfterReal();
        for (var i = 0; i < 10; i++)
        {
            await SeedStatementAsync(store, scratch.DatabaseName, now, 100 + i, 3000 + i, 90000 - i, "update pg_catalog.pg_class set relname = relname where oid = $1");
        }

        for (var i = 0; i < 15; i++)
        {
            await SeedStatementAsync(store, scratch.DatabaseName, now, 200 + i, 4000 + i, 50000 - i, "select relname from pg_catalog.pg_class where oid = $1");
        }

        var outcome = await RunPhaseAsync(store, scratch.ConnectionString, 17, now, ct);

        Assert.NotNull(outcome);
        Assert.True(outcome!.Value.Planned == 15, outcome.Value.Note());
        Assert.Equal(10, outcome.Value.NotSelect);
        Assert.Equal(15, (await StoredAsync(store, ct)).Count);
    }

    /// <summary>#12364: a statement whose planning failed is left alone for a day (the selection window), so it does not take a plan slot on every pass.</summary>
    [Fact]
    public async Task AStatementThatFailsPlanning_IsNotRetriedOnTheNextPass()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        PgGenericPlanPhase.ForgetFailures(ServerId);
        try
        {
            var now = LiveClock.NowNotAfterReal();
            await SeedStatementAsync(store, scratch.DatabaseName, now, 1, 5001, 9000, "select relname from pg_catalog.pg_class where oid = $1");
            await SeedStatementAsync(store, scratch.DatabaseName, now, 2, 5002, 8000, "select * from pg_catalog.no_such_table_12364");

            var first = await RunPhaseAsync(store, scratch.ConnectionString, 17, now, ct);
            Assert.NotNull(first);
            Assert.True(first!.Value.Planned == 1 && first.Value.Failed == 1, first.Value.Note());

            var second = await RunPhaseAsync(store, scratch.ConnectionString, 17, now.AddMinutes(56), ct);
            Assert.NotNull(second);
            Assert.True(second!.Value.Failed == 0 && second.Value.FailedEarlier == 1, second.Value.Note());
            Assert.Contains("1 failed earlier", second.Value.Note(), StringComparison.Ordinal);
        }
        finally
        {
            PgGenericPlanPhase.ForgetFailures(ServerId);
        }
    }

    [Fact]
    public async Task AConnectionThatBreaksWhilePlanning_RemembersOnlyTheStatementBeingPlanned()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        PgGenericPlanPhase.ForgetFailures(ServerId);
        try
        {
            /* The planner folds an IMMUTABLE call, so planning the first statement ends its own backend. */
            const string Define = "CREATE OR REPLACE FUNCTION public.pm_drop_12634() RETURNS oid LANGUAGE plpgsql IMMUTABLE AS $f$ BEGIN ";
            await ExecAsync(store, Define + "PERFORM pg_catalog.pg_terminate_backend(pg_catalog.pg_backend_pid()); PERFORM pg_catalog.pg_sleep(5); RETURN 1; END $f$", ct);

            var now = LiveClock.NowNotAfterReal();
            await SeedStatementAsync(store, scratch.DatabaseName, now, 1, 6001, 9000, "select relname from pg_catalog.pg_class where oid = public.pm_drop_12634()");
            await SeedStatementAsync(store, scratch.DatabaseName, now, 2, 6002, 8000, "select relname from pg_catalog.pg_class where oid = $1");
            await SeedStatementAsync(store, scratch.DatabaseName, now, 3, 6003, 7000, "select nspname from pg_catalog.pg_namespace where oid = $1");

            var first = await RunPhaseAsync(store, scratch.ConnectionString, 17, now, ct);
            Assert.NotNull(first);
            Assert.True(first!.Value.Planned == 0 && first.Value.Failed == 3, first.Value.Note());

            await ExecAsync(store, Define + "RETURN 1; END $f$", ct);
            var second = await RunPhaseAsync(store, scratch.ConnectionString, 17, now.AddMinutes(56), ct);
            Assert.NotNull(second);
            Assert.True(second!.Value.Planned == 2 && second.Value.FailedEarlier == 1, second.Value.Note());
        }
        finally
        {
            PgGenericPlanPhase.ForgetFailures(ServerId);
        }
    }

    /// <summary>
    /// #12378: a pass of several rounds on one database signs in once. Ten of the costliest statements fail planning, so the first round gates twenty
    /// (the ten that fail and the top ten of the fifteen good ones) and stores ten plans, and a second round gates and plans the five left. The sign-in
    /// is resolved once per connection opened, so the count of resolutions is the count of opens.
    /// </summary>
    [Fact]
    public async Task APassOfTwoRoundsOnOneDatabase_OpensOneConnection()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        PgGenericPlanPhase.ForgetFailures(ServerId);
        try
        {
            var now = LiveClock.NowNotAfterReal();
            for (var i = 0; i < 10; i++)
            {
                await SeedStatementAsync(store, scratch.DatabaseName, now, 100 + i, 6000 + i, 90000 - i, "select * from pg_catalog.no_such_table_12378");
            }

            for (var i = 0; i < 15; i++)
            {
                await SeedStatementAsync(store, scratch.DatabaseName, now, 200 + i, 7000 + i, 50000 - i, "select relname from pg_catalog.pg_class where oid = $1");
            }

            var opens = 0;
            var outcome = await PgGenericPlanPhase.RunAsync(
                store, ServerId, _ => Task.FromResult(true), true, 17,
                _ =>
                {
                    opens++;
                    return (scratch.ConnectionString, null);
                },
                PgGenericPlanPhase.StoreWriter(store, null, ServerId, "s"),
                null, now, PgGenericPlanPhase.Budget, ct);

            Assert.NotNull(outcome);
            /* Both rounds ran: round one planned ten of its twenty, round two planned the five good statements left. */
            Assert.True(outcome!.Value.Planned == 15 && outcome.Value.Failed == 10, outcome.Value.Note());
            Assert.Equal(1, opens);
        }
        finally
        {
            PgGenericPlanPhase.ForgetFailures(ServerId);
        }
    }

    /// <summary>
    /// #12378: a pass holds at most one backend at a time. The login's connections are not pooled and a login can carry a CONNECTION LIMIT, so the
    /// connection to the first database must be gone from <c>pg_stat_activity</c> before the sign-in for the second database is asked for. The pass's
    /// own application_name picks its backends out of the cluster's.
    /// </summary>
    [Fact]
    public async Task StatementsInTwoDatabases_NeverHoldTwoBackendsAtOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var other = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        PgGenericPlanPhase.ForgetFailures(ServerId);
        try
        {
            var now = LiveClock.NowNotAfterReal();
            for (var i = 0; i < 3; i++)
            {
                await SeedStatementAsync(store, scratch.DatabaseName, now, 100 + i, 8000 + i, 90000 - i, "select relname from pg_catalog.pg_class where oid = $1");
                await SeedStatementAsync(store, other.DatabaseName, now, 200 + i, 9000 + i, 50000 - i, "select relname from pg_catalog.pg_class where oid = $1");
            }

            var application = "pm12378-" + Guid.NewGuid().ToString("N");
            string Login(string baseString) => new NpgsqlConnectionStringBuilder(baseString) { ApplicationName = application, Pooling = false }.ConnectionString;
            long Backends()
            {
                using var command = store.CreateCommand("SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE application_name = $1");
                command.Parameters.AddWithValue(application);
                return (long)command.ExecuteScalar()!;
            }

            /* A closed connection leaves the list a moment after the client says goodbye, so the wait is for that. A connection the pass still holds
               never leaves, so the old pass, which kept the first database's connection until the end, fails here. */
            long BackendsOnceClosed()
            {
                TestWait.TryWaitUntil(() => Backends() == 0, TimeSpan.FromSeconds(5));
                return Backends();
            }

            var heldAtSignIn = new List<long>();
            var outcome = await PgGenericPlanPhase.RunAsync(
                store, ServerId, _ => Task.FromResult(true), true, 17,
                database =>
                {
                    heldAtSignIn.Add(BackendsOnceClosed());
                    return (Login(string.Equals(database, other.DatabaseName, StringComparison.Ordinal) ? other.ConnectionString : scratch.ConnectionString), null);
                },
                PgGenericPlanPhase.StoreWriter(store, null, ServerId, "s"),
                null, now, PgGenericPlanPhase.Budget, ct);

            Assert.NotNull(outcome);
            Assert.True(outcome!.Value.Planned == 6 && outcome.Value.Failed == 0, outcome.Value.Note());
            Assert.Equal(new long[] { 0, 0 }, heldAtSignIn);
            Assert.Equal(0, BackendsOnceClosed());
        }
        finally
        {
            PgGenericPlanPhase.ForgetFailures(ServerId);
        }
    }

    [Fact]
    public async Task AGenericRowFiftySixMinutesOld_DoesNotBlockTheNextPass()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = LiveClock.NowNotAfterReal();
        await SeedAsync(store, scratch.DatabaseName, now, ct);
        Assert.NotNull(await RunPhaseAsync(store, scratch.ConnectionString, 17, now, ct));

        /* The default schedule runs the collector every 60 minutes, a little before a whole hour after the row was stamped (#12364). */
        Assert.NotNull(await RunPhaseAsync(store, scratch.ConnectionString, 17, now.AddMinutes(56), ct));
        Assert.Null(await RunPhaseAsync(store, scratch.ConnectionString, 17, now.AddMinutes(50), ct));
    }

    [Fact]
    public async Task ASpentBudget_OpensNoConnection_AndCountsTheStatementsOutOfTime()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = LiveClock.NowNotAfterReal();
        await SeedAsync(store, scratch.DatabaseName, now, ct);

        var signIns = 0;
        var outcome = await PgGenericPlanPhase.RunAsync(
            store, ServerId, _ => Task.FromResult(true), true, 17,
            _ =>
            {
                signIns++;
                return (scratch.ConnectionString, null);
            },
            PgGenericPlanPhase.StoreWriter(store, null, ServerId, "s"),
            null, now, TimeSpan.Zero, ct);

        Assert.NotNull(outcome);
        Assert.Equal(0, signIns);
        Assert.Equal(2, outcome!.Value.OutOfBudget);
        Assert.Equal(0, outcome.Value.Planned);
        Assert.Empty(await StoredAsync(store, ct));
    }

    [Fact]
    public async Task BelowPostgreSql16_NothingIsPlanned()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = LiveClock.NowNotAfterReal();
        await SeedAsync(store, scratch.DatabaseName, now, ct);

        Assert.Null(await RunPhaseAsync(store, scratch.ConnectionString, 15, now, ct));
        Assert.Empty(await StoredAsync(store, ct));
    }

    [Fact]
    public async Task ServerWithTheLoginSetUpButTheSwitchOff_PlansNothing_AndTheSwitchOnPlans()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = LiveClock.NowNotAfterReal();
        await SeedAsync(store, scratch.DatabaseName, now, ct);

        /* The login resolves (the connection string is real), so only the switch stops the pass: it is never asked for a login. */
        var signIns = 0;
        var off = await PgGenericPlanPhase.RunAsync(
            store, ServerId, _ => Task.FromResult(false), true, 17,
            _ =>
            {
                signIns++;
                return (scratch.ConnectionString, null);
            },
            PgGenericPlanPhase.StoreWriter(store, null, ServerId, "s"),
            null, now, PgGenericPlanPhase.Budget, ct);
        Assert.Null(off);
        Assert.Equal(0, signIns);
        Assert.Empty(await StoredAsync(store, ct));

        /* No login set up: nothing runs either, and the selection is never read (a store whose statement stats table is renamed away would throw if it were). */
        await ExecAsync(store, "ALTER TABLE collect.pg_statement_stats RENAME TO pg_statement_stats_away", ct);
        Assert.Null(await RunPhaseAsync(store, scratch.ConnectionString, 17, now, ct, enabled: true, login: false));
        Assert.Null(await RunPhaseAsync(store, scratch.ConnectionString, 17, now, ct, enabled: false));
        await ExecAsync(store, "ALTER TABLE collect.pg_statement_stats_away RENAME TO pg_statement_stats", ct);

        var on = await RunPhaseAsync(store, scratch.ConnectionString, 17, now, ct);
        Assert.NotNull(on);
        Assert.True(on!.Value.Planned > 0);
        Assert.NotEmpty(await StoredAsync(store, ct));
    }

    [Fact]
    public async Task TheEstimatedPlansSwitch_IsSetAndClearedThroughTheActionRoute_ReadByThePhaseAndReadiness_AndRefusedForSqlServer()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await ExecAsync(store, "INSERT INTO config.config_monitored_servers (server_id, name, host, auth, engine) VALUES (81, 'pg-a', 'pg-a.example.test', 'integrated', 'postgres')", ct);
        await ExecAsync(store, "INSERT INTO config.config_monitored_servers (server_id, name, host, auth, engine) VALUES (82, 'sql-a', 'sql-a.example.test', 'integrated', 'sqlserver')", ct);

        Assert.False(await ServerActionSwitches.IsOnAsync(store, 81, "estimated_plans", ct));
        Assert.False(await DarlingPgPlanCaptureReadinessReader.GetEstimatedPlansEnabledAsync(store, 81, ct));

        var on = await ServerActionSwitches.SetAsync(store, 81, "estimated_plans", true, "person:test", ServerActionSurfaces.Mcp, ct);
        Assert.True(on.Succeeded);
        Assert.True(await ServerActionSwitches.IsOnAsync(store, 81, "estimated_plans", ct));
        Assert.True(await DarlingPgPlanCaptureReadinessReader.GetEstimatedPlansEnabledAsync(store, 81, ct));

        var off = await ServerActionSwitches.SetAsync(store, 81, "estimated_plans", false, "person:test", ServerActionSurfaces.Mcp, ct);
        Assert.True(off.Succeeded);
        Assert.False(await ServerActionSwitches.IsOnAsync(store, 81, "estimated_plans", ct));

        var sql = await ServerActionSwitches.SetAsync(store, 82, "estimated_plans", true, "person:test", ServerActionSurfaces.Mcp, ct);
        Assert.False(sql.Succeeded);
        Assert.Equal("not_for_engine", sql.Code);
    }

    [Fact]
    public void Readiness_OffServer_IsNotOffered_AndTheReasonNamesTheSwitch()
    {
        using var off = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPgPlanTools.EstimatedPlansStatus(17, null, false)));
        Assert.False(off.RootElement.GetProperty("offered").GetBoolean());
        Assert.Equal("off (opt-in per server: set_server_action estimated_plans)", off.RootElement.GetProperty("reason").GetString());

        using var below = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPgPlanTools.EstimatedPlansStatus(15, null, false)));
        Assert.Equal("estimated plans need PostgreSQL 16 (EXPLAIN GENERIC_PLAN)", below.RootElement.GetProperty("reason").GetString());
    }

    [Fact]
    public void Readiness_NamesTheVersionReason_BelowSixteen_AndTheLastPlannedTimeFrom16()
    {
        var below = JsonSerializer.Serialize(DarlingMcpPgPlanTools.EstimatedPlansStatus(15, null, true));
        using (var doc = JsonDocument.Parse(below))
        {
            Assert.False(doc.RootElement.GetProperty("offered").GetBoolean());
            Assert.Equal("estimated plans need PostgreSQL 16 (EXPLAIN GENERIC_PLAN)", doc.RootElement.GetProperty("reason").GetString());
            Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("last_planned_at").ValueKind);
        }

        var at = new DateTime(2026, 12, 1, 8, 30, 0, DateTimeKind.Utc);
        using var offered = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPgPlanTools.EstimatedPlansStatus(17, at, true)));
        Assert.True(offered.RootElement.GetProperty("offered").GetBoolean());
        Assert.Equal(JsonValueKind.Null, offered.RootElement.GetProperty("reason").ValueKind);
        Assert.StartsWith("2026-12-01T08:30:00", offered.RootElement.GetProperty("last_planned_at").GetString(), StringComparison.Ordinal);

        var facets = new List<DarlingPgPlanCaptureReadinessReader.PgPlanCaptureReadinessRow>
        {
            new("library_loaded", true, "auto_explain", null, at),
        };
        using var full = JsonDocument.Parse(DarlingMcpPgPlanTools.BuildReadinessJson(
            "s", 24, facets, 25, null, null, DarlingMcpPgPlanTools.EstimatedPlansStatus(15, null, true)));
        Assert.Equal("library_loaded", full.RootElement.GetProperty("facets")[0].GetProperty("facet").GetString());
        Assert.False(full.RootElement.GetProperty("estimated_plans").GetProperty("offered").GetBoolean());
    }
}
