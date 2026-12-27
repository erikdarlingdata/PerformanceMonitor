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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12809 on a live PostgreSQL: the hourly schema change pass, with one server as both the store and the monitored target.</summary>
/* #1776 own-store: each test mints its own scratch store and target databases and drops them. */
public sealed class PgSchemaCaptureLiveTests
{
    private const int ServerId = 912810;

    private sealed class Rig : IAsyncDisposable
    {
        private readonly List<string> _databases = [];
        public required string Admin;
        public required ScratchPostgres Scratch;
        public required NpgsqlDataSource Store;
        public required DarlingCollectorRunner Runner;
        public required ServerRuntime Server;
        public required CancellationToken Token;

        public string First => _databases[0];
        public string Second => _databases[1];

        public static async Task<Rig> StartAsync(CancellationToken ct)
        {
            var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(admin), "Set DARLING_TEST_PG to run the schema pass tests.");
            var target = new NpgsqlConnectionStringBuilder(admin) { Pooling = false };
            var scratch = await ScratchPostgres.CreateAsync(admin!, ct);
            await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
            {
                await migrate.OpenAsync(ct);
                await PgMigrations.MigrateAsync(migrate, ct);
            }

            var suffix = Guid.NewGuid().ToString("N")[..10];
            var databases = new[] { "schema_a_" + suffix, "schema_b_" + suffix };
            var store = NpgsqlDataSource.Create(scratch.ConnectionString);
            int major;
            await using (var connection = await PgSchemaReads.OpenAsync(target.ConnectionString, ct))
            {
                major = connection.PostgreSqlVersion.Major;
                foreach (var database in databases)
                {
                    await PgSchemaReads.ExecuteAsync(connection, "CREATE DATABASE " + database, ct);
                }
            }

            var rig = new Rig
            {
                Admin = target.ConnectionString,
                Scratch = scratch,
                Store = store,
                Token = ct,
                Runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), databaseScope: (_, _) => databases),
                Server = new ServerRuntime
                {
                    Config = new MonitoredServer { Name = "schema-pass", Host = target.Host!, Port = target.Port, Database = target.Database!, Engine = "postgres", Auth = "sql", Username = target.Username!, EncryptMode = "Optional" },
                    ConnectionString = target.ConnectionString,
                    Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major, PostgresVersionNum = major * 10000 },
                    StorageName = "schema-pass",
                    ServerId = ServerId,
                },
            };
            rig._databases.AddRange(databases);
            return rig;
        }

        public async Task TargetAsync(string database, string sql)
        {
            await using var connection = await OpenTargetAsync(database);
            await PgSchemaReads.ExecuteAsync(connection, sql, Token);
        }

        public Task<NpgsqlConnection> OpenTargetAsync(string database) =>
            PgSchemaReads.OpenAsync(new NpgsqlConnectionStringBuilder(Admin) { Database = database }.ConnectionString, Token);

        public async Task StoreAsync(string sql)
        {
            await using var command = Store.CreateCommand(sql);
            await command.ExecuteNonQueryAsync(Token);
        }

        public async Task<T> ScalarAsync<T>(string sql)
        {
            await using var command = Store.CreateCommand(sql);
            return (T)(await command.ExecuteScalarAsync(Token))!;
        }

        public Task<CollectorRunResult> PassAsync() => DarlingPgSchemaCapture.RunAsync(Runner, Server, Token);

        /* The change rows of one database, as "change_kind name detail". */
        public async Task<List<string>> ChangesAsync(string database)
        {
            await using var command = Store.CreateCommand(
                "SELECT change_kind || ' ' || object_name || ' ' || coalesce(detail, '') FROM collect.pg_schema_changes WHERE database_name = $1 ORDER BY change_kind, object_name");
            command.Parameters.AddWithValue(database);
            var rows = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(Token);
            while (await reader.ReadAsync(Token))
            {
                rows.Add(reader.GetString(0).TrimEnd());
            }

            return rows;
        }

        public Task<long> StoredAsync(string database) =>
            ScalarAsync<long>($"SELECT count(*) FROM collect.pg_schema_object_state WHERE database_name = '{database}'");

        public async ValueTask DisposeAsync()
        {
            await using (var connection = await PgSchemaReads.OpenAsync(Admin, CancellationToken.None))
            {
                foreach (var database in _databases)
                {
                    await ScratchPostgres.QuiesceTimescaleJobsAsync(Admin, database);
                    await PgSchemaReads.ExecuteAsync(connection, $"DROP DATABASE IF EXISTS {database} WITH (FORCE)", CancellationToken.None);
                }
            }

            await Store.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task ABaselineWritesNoRows_TheNextPassListsTheChanges_AndAQuietPassReadsNoDefinition()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        await rig.TargetAsync(rig.First, "CREATE TABLE public.kept (id integer); CREATE TABLE public.old_name (id integer); CREATE TABLE public.doomed (id integer); CREATE INDEX kept_ix ON public.kept (id)");

        var baseline = await rig.PassAsync();
        Assert.Null(baseline.Note);
        Assert.Empty(await rig.ChangesAsync(rig.First));
        Assert.Equal(4, await rig.StoredAsync(rig.First));

        await rig.TargetAsync(rig.First, "CREATE TABLE public.added (id integer); ALTER TABLE public.kept ADD COLUMN extra text; ALTER TABLE public.old_name RENAME TO new_name; DROP TABLE public.doomed");
        await rig.PassAsync();
        var changes = await rig.ChangesAsync(rig.First);
        Assert.Equal(
            new[] { "altered kept {\"columns_added\":[\"extra\"]}", "created added", "dropped doomed", "renamed new_name" }, changes);

        /* pg_get_indexdef waits for this lock, so a pass that succeeds under it read no definition. */
        await using var holder = await rig.OpenTargetAsync(rig.First);
        await PgSchemaReads.ExecuteAsync(holder, "BEGIN; LOCK TABLE public.kept IN ACCESS EXCLUSIVE MODE", ct);
        var quiet = await rig.PassAsync();
        Assert.Null(quiet.Note);
        Assert.Equal(changes, await rig.ChangesAsync(rig.First));
    }

    [Fact]
    public async Task APartitionMove_ASettingsValue_AndAnIndexOptionBesideARename_EachGiveARow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        await rig.TargetAsync(rig.First,
            "CREATE TABLE public.a (id integer) PARTITION BY LIST (id); CREATE TABLE public.b (id integer) PARTITION BY LIST (id); "
            + "CREATE TABLE public.p PARTITION OF public.a FOR VALUES IN (1); CREATE TABLE public.t (id integer); "
            + "CREATE INDEX t_ix ON public.t (id); CREATE INDEX t_plain ON public.t (id); "
            + "CREATE FUNCTION public.f() RETURNS integer LANGUAGE sql SET work_mem = '4097kB' SET statement_timeout = '61s' AS 'SELECT 1'");
        await rig.PassAsync();
        Assert.Empty(await rig.ChangesAsync(rig.First));

        await rig.TargetAsync(rig.First,
            "ALTER TABLE public.a DETACH PARTITION public.p; ALTER TABLE public.b ATTACH PARTITION public.p FOR VALUES IN (1); "
            + "ALTER TABLE public.t RENAME TO t2; ALTER INDEX public.t_ix SET (fillfactor = 60); ALTER FUNCTION public.f() SET work_mem = '8191kB'");
        await rig.PassAsync();
        var changes = await rig.ChangesAsync(rig.First);

        Assert.Equal(new[] { "altered f()", "altered p", "altered t_ix", "renamed t2" },
            changes.Select(c => string.Join(' ', c.Split(' ').Take(2))).Order(StringComparer.Ordinal));
        var setting = Assert.Single(changes, c => c.StartsWith("altered f()", StringComparison.Ordinal));
        Assert.Contains("work_mem (", setting, StringComparison.Ordinal);
        Assert.DoesNotContain("statement_timeout (", setting, StringComparison.Ordinal);
        Assert.DoesNotContain("kB", setting, StringComparison.Ordinal);
        Assert.Equal(0L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.pg_schema_object_state WHERE definition::text LIKE '%8191kB%'"));
        var moved = Assert.Single(changes, c => c.StartsWith("altered p ", StringComparison.Ordinal));
        Assert.Contains("public.a", moved, StringComparison.Ordinal);
        Assert.Contains("public.b", moved, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARolesSettingValue_AndAMembershipsOptions_EachGiveARow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var (setting, member, group) = ("pm13413_s_" + suffix, "pm13413_m_" + suffix, "pm13413_g_" + suffix);
        try
        {
            await rig.TargetAsync(rig.First,
                $"CREATE ROLE {group}; CREATE ROLE {setting}; CREATE ROLE {member}; GRANT {group} TO {member}; ALTER ROLE {setting} SET work_mem = '4097kB'");
            await rig.PassAsync();
            await rig.TargetAsync(rig.First, $"ALTER ROLE {setting} SET work_mem = '8191kB'; GRANT {group} TO {member} WITH ADMIN OPTION");
            await rig.PassAsync();
            var changes = (await rig.ChangesAsync("")).Where(c => c.Contains(suffix, StringComparison.Ordinal)).ToList();

            Assert.Equal(2, changes.Count);
            var value = Assert.Single(changes, c => c.StartsWith("altered " + setting, StringComparison.Ordinal));
            Assert.Contains("work_mem", value, StringComparison.Ordinal);
            Assert.DoesNotContain("kB", value, StringComparison.Ordinal);
            var options = Assert.Single(changes, c => c.StartsWith("altered " + member, StringComparison.Ordinal));
            Assert.Contains(group, options, StringComparison.Ordinal);
            Assert.Contains("admin", options, StringComparison.Ordinal);
        }
        finally
        {
            await rig.TargetAsync(rig.First, $"DROP ROLE IF EXISTS {setting}; DROP ROLE IF EXISTS {member}; DROP ROLE IF EXISTS {group}");
        }
    }

    /* The older formula wrote the same definition without these two properties, and hashed it. */
    [Fact]
    public async Task ACaptureStoredByTheOlderFormula_GivesNoRow_AndTheNextValueChangeIsSeen()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var (member, group) = ("pm13413_m_" + suffix, "pm13413_g_" + suffix);
        const string Newer = "definition::jsonb ?| ARRAY['setting_hashes', 'member_options'] AND (object_name = 'f()' OR object_name LIKE 'pm13413_m_%";
        try
        {
            await rig.TargetAsync(rig.First,
                $"CREATE ROLE {group}; CREATE ROLE {member}; GRANT {group} TO {member}; ALTER ROLE {member} SET work_mem = '4097kB'; "
                + "CREATE FUNCTION public.f() RETURNS integer LANGUAGE sql SET work_mem = '4097kB' AS 'SELECT 1'; "
                + "CREATE FUNCTION public.g() RETURNS integer LANGUAGE sql AS 'SELECT 1'");
            await rig.PassAsync();
            await rig.StoreAsync("""
                UPDATE collect.pg_schema_object_state AS s
                SET definition = o.definition, definition_hash = md5(o.definition)
                FROM (SELECT object_kind, object_oid, database_name, (definition::jsonb - 'setting_hashes' - 'member_options')::text AS definition
                      FROM collect.pg_schema_object_state WHERE object_kind IN ('function', 'role')) AS o
                WHERE s.object_kind = o.object_kind AND s.object_oid = o.object_oid AND s.database_name = o.database_name
                """);

            await rig.PassAsync();
            Assert.Empty(await rig.ChangesAsync(rig.First));
            Assert.DoesNotContain(await rig.ChangesAsync(""), c => c.Contains(suffix, StringComparison.Ordinal));
            Assert.Equal(2L, await rig.ScalarAsync<long>($"SELECT count(*) FROM collect.pg_schema_object_state WHERE {Newer}{suffix}')"));

            await rig.TargetAsync(rig.First, "ALTER FUNCTION public.f() SET work_mem = '8191kB'");
            await rig.PassAsync();
            Assert.StartsWith("altered f()", Assert.Single(await rig.ChangesAsync(rig.First)), StringComparison.Ordinal);
        }
        finally
        {
            await rig.TargetAsync(rig.First, $"DROP ROLE IF EXISTS {member}; DROP ROLE IF EXISTS {group}");
        }
    }

    [Fact]
    public async Task ALockedTableFailsOnlyItsOwnDatabase_WithNoDropAndItsStateKept()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        foreach (var database in new[] { rig.First, rig.Second })
        {
            await rig.TargetAsync(database, "CREATE TABLE public.t (id integer); CREATE TABLE public.gone (id integer)");
        }

        await rig.PassAsync();
        var readAt = $"SELECT last_complete_read_at FROM collect.pg_schema_capture_state WHERE database_name = '{rig.Second}'";
        var before = await rig.ScalarAsync<DateTime>(readAt);
        foreach (var database in new[] { rig.First, rig.Second })
        {
            await rig.TargetAsync(database, "DROP TABLE public.gone; ALTER TABLE public.t ADD COLUMN extra text; CREATE INDEX t_ix ON public.t (id)");
        }

        await using (var holder = await rig.OpenTargetAsync(rig.Second))
        {
            await PgSchemaReads.ExecuteAsync(holder, "BEGIN; LOCK TABLE public.t IN ACCESS EXCLUSIVE MODE", ct);
            var run = await rig.PassAsync();
            Assert.Contains(rig.Second, run.Note, StringComparison.Ordinal);
            Assert.DoesNotContain(rig.First, run.Note, StringComparison.Ordinal);
            Assert.Equal(3, (await rig.ChangesAsync(rig.First)).Count);
            Assert.Empty(await rig.ChangesAsync(rig.Second));
            Assert.Equal(2, await rig.StoredAsync(rig.Second));
            Assert.Equal(before, await rig.ScalarAsync<DateTime>(readAt));
        }

        Assert.Null((await rig.PassAsync()).Note);
        Assert.Equal(3, (await rig.ChangesAsync(rig.Second)).Count);
    }

    [Fact]
    public async Task ChangeRowsAndStateCommitTogether()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        await rig.PassAsync();
        await rig.TargetAsync(rig.First, "CREATE TABLE public.t (id integer)");

        await rig.StoreAsync("ALTER TABLE collect.pg_schema_changes ADD CONSTRAINT refuse_rows CHECK (false) NOT VALID");
        var refused = await rig.PassAsync();
        Assert.Contains(rig.First, refused.Note, StringComparison.Ordinal);
        Assert.Equal(0, await rig.StoredAsync(rig.First));

        await rig.StoreAsync("ALTER TABLE collect.pg_schema_changes DROP CONSTRAINT refuse_rows");
        await rig.PassAsync();
        Assert.Equal(new[] { "created t" }, await rig.ChangesAsync(rig.First));
    }

    [Fact]
    public async Task ANewMajorVersionMakesANewBaseline_AndADroppedDatabaseLosesItsState()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        await rig.TargetAsync(rig.First, "CREATE TABLE public.t (id integer)");
        await rig.TargetAsync(rig.Second, "CREATE TABLE public.u (id integer)");
        await rig.PassAsync();

        await rig.StoreAsync("UPDATE collect.pg_schema_capture_state SET server_major = server_major - 1");
        await rig.TargetAsync(rig.First, "DROP TABLE public.t");
        await rig.PassAsync();
        Assert.Empty(await rig.ChangesAsync(rig.First));
        Assert.Equal(0, await rig.StoredAsync(rig.First));

        /* A database re-created under the same name has another oid. */
        await rig.StoreAsync($"UPDATE collect.pg_schema_capture_state SET database_oid = database_oid + 1 WHERE database_name = '{rig.Second}'");
        await rig.TargetAsync(rig.Second, "DROP TABLE public.u");
        await rig.PassAsync();
        Assert.Empty(await rig.ChangesAsync(rig.Second));
        Assert.Equal(0, await rig.StoredAsync(rig.Second));
        await rig.TargetAsync(rig.Second, "CREATE TABLE public.u (id integer)");
        await rig.PassAsync();

        await ScratchPostgres.QuiesceTimescaleJobsAsync(rig.Admin, rig.Second, ct);
        await rig.TargetAsync("postgres", $"DROP DATABASE {rig.Second} WITH (FORCE)");
        await rig.PassAsync();
        Assert.Contains(
            await rig.ChangesAsync(string.Empty), c => c.StartsWith("dropped " + rig.Second, StringComparison.Ordinal));
        Assert.Equal(0, await rig.StoredAsync(rig.Second));
        Assert.Equal(0, await rig.ScalarAsync<long>($"SELECT count(*) FROM collect.pg_schema_capture_state WHERE database_name = '{rig.Second}'"));
    }

    [Fact]
    public async Task APassThatFinishesNothingFails_WithTheFirstFailuresSqlState()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        await rig.StoreAsync("ALTER TABLE collect.pg_schema_capture_state ADD CONSTRAINT refuse_state CHECK (false) NOT VALID");

        var failure = await Assert.ThrowsAsync<PostgresException>(rig.PassAsync);
        Assert.Equal(PostgresErrorCodes.CheckViolation, failure.SqlState);
    }

    [Fact]
    public async Task ALostStoreConnectionFailsTheRun_AfterAPartFinished()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        /* The roles and databases commit, then saving the first database ends the store's own session. */
        await rig.StoreAsync($"""
            CREATE FUNCTION collect.end_session() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN PERFORM pg_catalog.pg_terminate_backend(pg_catalog.pg_backend_pid()); RETURN NEW; END $$;
            CREATE TRIGGER end_session BEFORE INSERT ON collect.pg_schema_capture_state
            FOR EACH ROW WHEN (NEW.database_name = '{rig.First}') EXECUTE FUNCTION collect.end_session()
            """);

        await Assert.ThrowsAnyAsync<NpgsqlException>(rig.PassAsync);
        Assert.Equal(1L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.pg_schema_capture_state"));
    }

    [Fact]
    public async Task WithTheBudgetSpent_TheDatabaseReadLongestAgoGoesFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        rig.Runner.SchemaBudgetsForTests = (TimeSpan.FromTicks(1), TimeSpan.FromSeconds(60));
        var read = "SELECT string_agg(database_name, ',' ORDER BY database_name) FROM collect.pg_schema_capture_state WHERE database_name <> '' AND last_complete_read_at IS NOT NULL";

        await rig.PassAsync();
        Assert.Equal(rig.First, await rig.ScalarAsync<string>(read));
        /* The database that the pass did not reach is known as not read. */
        Assert.Equal(new[] { rig.Second }, (await DarlingPgSchemaChangesReader.GetCoverageAsync(rig.Store, ServerId, DateTime.UtcNow.AddHours(-1), DateTime.UtcNow, null, ct)).Unread);
        await rig.PassAsync();
        Assert.Equal(rig.First + "," + rig.Second, await rig.ScalarAsync<string>(read));
    }

    [Fact]
    public async Task ASizeJumpIsWrittenOnce_AndASmallGrowthOrAShrinkIsNot()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        const long gb = 1073741824;
        var now = DateTime.UtcNow;
        var id = 0;
        foreach (var (table, before, after) in new[] { ("grew", 2 * gb, 4 * gb), ("small_share", 10 * gb, 12 * gb), ("small_bytes", gb / 4, gb), ("shrank", 4 * gb, gb) })
        {
            foreach (var (at, bytes) in new[] { (now.AddMinutes(-65), before), (now.AddMinutes(-5), after) })
            {
                await rig.StoreAsync($"""
                    INSERT INTO collect.pg_autovacuum_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, total_bytes)
                    VALUES ({++id}, '{at:yyyy-MM-dd HH:mm:ss}', {ServerId}, 'schema-pass', 'sizes', 'public', '{table}', {bytes})
                    """);
            }
        }

        /* The base is the newest sample 50 minutes or more old: neither an older one nor a newer one. */
        foreach (var (at, bytes) in new[] { (now.AddMinutes(-125), gb), (now.AddMinutes(-35), 3 * gb) })
        {
            await rig.StoreAsync($"""
                INSERT INTO collect.pg_autovacuum_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, total_bytes)
                VALUES ({++id}, '{at:yyyy-MM-dd HH:mm:ss}', {ServerId}, 'schema-pass', 'sizes', 'public', 'grew', {bytes})
                """);
        }

        await rig.PassAsync();
        await rig.PassAsync();

        Assert.Equal(
            new[] { $"size_jump grew {{\"bytes_before\":{2 * gb},\"bytes_after\":{4 * gb}}}" }, await rig.ChangesAsync("sizes"));
    }

    [Fact]
    public async Task PruneDropsARemovedServersState_AndKeepsADisabledOnes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.StartAsync(ct);
        await using (var connection = await rig.Store.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "schema-pass", ct);
        }

        await rig.StoreAsync("UPDATE collect.servers SET is_enabled = false");
        foreach (var server in new[] { ServerId, ServerId + 1 })
        {
            await rig.StoreAsync($"INSERT INTO collect.pg_schema_capture_state (server_id, database_name) VALUES ({server}, 'd')");
            await rig.StoreAsync($"INSERT INTO collect.pg_schema_object_state (server_id, database_name, object_kind, object_oid) VALUES ({server}, 'd', 'table', 1)");
        }

        await PgSchemaStateStore.PruneAsync(rig.Store, ct);

        foreach (var table in new[] { "pg_schema_capture_state", "pg_schema_object_state" })
        {
            Assert.Equal(ServerId, await rig.ScalarAsync<int>($"SELECT min(server_id) FROM collect.{table}"));
            Assert.Equal(1L, await rig.ScalarAsync<long>($"SELECT count(*) FROM collect.{table}"));
        }
    }
}
