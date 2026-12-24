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

/// <summary>#12809: helpers for running the catalog reads of <see cref="PgSchemaCatalogSql"/> on a live PostgreSQL.</summary>
internal static class PgSchemaReads
{
    internal static readonly string[] DatabaseKinds =
        ["table", "partitioned_table", "foreign_table", "view", "materialized_view", "index", "constraint", "trigger", "function"];

    internal static async Task<List<PgSchemaObject>> ReadAsync(NpgsqlConnection connection, string sql, long[]? oids, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 10 };
        if (oids is not null)
        {
            command.Parameters.AddWithValue("oids", oids);
        }

        var rows = new List<PgSchemaObject>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new PgSchemaObject(
                reader.GetString(0), reader.GetInt64(1), reader.GetString(2), reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4), reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.GetString(6), reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return rows;
    }

    /// <summary>The definitions of every object the hashes read found, one statement per kind.</summary>
    internal static async Task<List<PgSchemaObject>> DefinitionsAsync(
        NpgsqlConnection connection, int major, IReadOnlyList<PgSchemaObject> hashes, bool server, CancellationToken ct)
    {
        var all = new List<PgSchemaObject>();
        foreach (var kind in hashes.GroupBy(h => h.Kind))
        {
            var sql = server ? PgSchemaCatalogSql.ServerDefinitions(major, kind.Key) : PgSchemaCatalogSql.DatabaseDefinitions(major, kind.Key);
            all.AddRange(await ReadAsync(connection, sql, kind.Select(h => h.Oid).ToArray(), ct));
        }

        return all;
    }

    internal static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    internal static string Hash(IReadOnlyList<PgSchemaObject> rows, string kind, string name) =>
        Assert.Single(rows, r => r.Kind == kind && r.Name == name).Hash;
}

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and changes only objects inside it. */
public sealed class PgSchemaCatalogSqlLiveTests
{
    private const string Fixture = """
        CREATE SCHEMA app;
        CREATE TYPE app.mood AS ENUM ('a', 'b');
        CREATE TABLE app.parent (id int PRIMARY KEY, code text NOT NULL);
        CREATE TABLE app.t
        (
            id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            code text COLLATE "C" DEFAULT 'x',
            amount numeric(10,2) CHECK (amount > 0),
            made timestamptz DEFAULT '2020-01-02 03:04:05+00',
            ratio float8 DEFAULT 0.1,
            price money DEFAULT 12.5::money,
            feeling app.mood DEFAULT 'a',
            total numeric GENERATED ALWAYS AS (amount * 2) STORED,
            parent_id int REFERENCES app.parent
        );
        CREATE INDEX t_code_ix ON app.t (code) WHERE made > '2020-01-01 00:00:00+00';
        CREATE FUNCTION app.trg() RETURNS trigger LANGUAGE plpgsql SET work_mem = '4MB' AS $$ BEGIN /* secretbody */ RETURN NEW; END $$;
        CREATE TRIGGER t_trg BEFORE INSERT ON app.t FOR EACH ROW EXECUTE PROCEDURE app.trg();
        CREATE FUNCTION app.m(app.mood) RETURNS app.mood LANGUAGE sql AS 'SELECT $1';
        CREATE VIEW app.v AS SELECT id, 'secretview'::text AS tag FROM app.t;
        CREATE MATERIALIZED VIEW app.mv AS SELECT id FROM app.t;
        CREATE TABLE app.ranged (k int, v int) PARTITION BY RANGE (k);
        CREATE TABLE app.ranged_1 PARTITION OF app.ranged FOR VALUES FROM (0) TO (10);
        CREATE FOREIGN DATA WRAPPER dummy_fdw;
        CREATE SERVER dummy_server FOREIGN DATA WRAPPER dummy_fdw;
        CREATE FOREIGN TABLE app.remote (a int) SERVER dummy_server;

        CREATE TABLE app.ext_t (id int PRIMARY KEY, n int CHECK (n > 0));
        CREATE INDEX ext_t_ix ON app.ext_t (n);
        CREATE TRIGGER ext_trg BEFORE INSERT ON app.ext_t FOR EACH ROW EXECUTE PROCEDURE app.trg();
        CREATE FUNCTION app.ext_f() RETURNS int LANGUAGE sql AS 'SELECT 1';
        ALTER EXTENSION plpgsql ADD TABLE app.ext_t;
        ALTER EXTENSION plpgsql ADD FUNCTION app.ext_f();
        CREATE SCHEMA _timescaledb_fake;
        CREATE TABLE _timescaledb_fake.hidden (a int);
        CREATE TEMP TABLE hidden_temp (a int);
        """;

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, int Major)> StartAsync(CancellationToken ct)
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin), "Set DARLING_TEST_PG to a Postgres connection string to run the schema catalog tests.");
        var scratch = await ScratchPostgres.CreateAsync(admin!, ct, plainPostgres: true, emptyStore: true);
        var connection = await PgSchemaReads.OpenAsync(scratch.ConnectionString, ct);
        await PgSchemaReads.ExecuteAsync(connection, Fixture, ct);
        return (scratch, connection, connection.PostgreSqlVersion.Major);
    }

    private static Task<List<PgSchemaObject>> HashesAsync(NpgsqlConnection connection, int major, CancellationToken ct) =>
        PgSchemaReads.ReadAsync(connection, PgSchemaCatalogSql.DatabaseHashes(major), null, ct);

    [Fact]
    public async Task EveryKindIsReadWithItsFields_AndTheLeftOutObjectsAreAbsent()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, major) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var hashes = await HashesAsync(connection, major, ct);
        var definitions = await PgSchemaReads.DefinitionsAsync(connection, major, hashes, server: false, ct);

        Assert.Equal(PgSchemaReads.DatabaseKinds.Order(), hashes.Select(h => h.Kind).Distinct().Order());
        Assert.All(hashes, h => Assert.Null(h.Definition));
        Assert.Equal(
            hashes.Select(h => h with { Definition = null }).OrderBy(h => h.Kind).ThenBy(h => h.Oid),
            definitions.Select(d => d with { Definition = null }).OrderBy(d => d.Kind).ThenBy(d => d.Oid));
        var byName = definitions.ToDictionary(d => (d.Kind, d.Name), d => d);
        Assert.Equal("app.t", byName[("index", "t_code_ix")].ParentName);
        Assert.Equal("app.t", byName[("trigger", "t_trg")].ParentName);
        Assert.Equal("app.t", byName[("constraint", "t_pkey")].ParentName);
        Assert.Equal("app.ranged", byName[("table", "ranged_1")].ParentName);
        Assert.DoesNotContain(hashes, h => h.Kind == "index" && h.Name == "t_pkey");
        foreach (var column in new[] { "\"identity\": \"a\"", "\"generated\": \"s\"", "\"collation\": \"pg_catalog.C\"", "app.mood", "numeric(10,2)" })
        {
            Assert.Contains(column, byName[("table", "t")].Definition);
        }

        Assert.Contains("FOR VALUES FROM (0) TO (10)", byName[("table", "ranged_1")].Definition);
        Assert.Contains("RANGE (k)", byName[("partitioned_table", "ranged")].Definition);
        Assert.Contains("\"settings\": [\"work_mem\"]", byName[("function", "trg()")].Definition);

        Assert.DoesNotContain(hashes, h => h.Name.StartsWith("ext_", StringComparison.Ordinal) || h.Name.StartsWith("hidden", StringComparison.Ordinal));
        Assert.DoesNotContain(hashes, h => h.Schema is "pg_catalog" or "information_schema" || h.Schema.StartsWith("pg_", StringComparison.Ordinal));
        Assert.DoesNotContain(definitions, d => d.Definition!.Contains("secretbody", StringComparison.Ordinal) || d.Definition.Contains("secretview", StringComparison.Ordinal));
    }

    [Fact]
    public async Task EachChangeChangesThatObjectsHash_AndOnlyItsOwn()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, major) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var changes = new (string Sql, string Kind, string Name)[]
        {
            ("ALTER TABLE app.t ALTER COLUMN ratio TYPE numeric", "table", "t"),
            ("ALTER TABLE app.t ALTER COLUMN code SET DEFAULT 'y'", "table", "t"),
            ("ALTER TABLE app.t SET (fillfactor = 70)", "table", "t"),
            ("ALTER TABLE app.t RENAME COLUMN feeling TO mood_now", "table", "t"),
            ("ALTER TABLE app.t ALTER COLUMN code SET NOT NULL", "table", "t"),
            ("ALTER TABLE app.t ENABLE ROW LEVEL SECURITY", "table", "t"),
            ("DROP INDEX app.t_code_ix; CREATE INDEX t_code_ix ON app.t (code, id)", "index", "t_code_ix"),
            ("ALTER TABLE app.t DROP CONSTRAINT t_amount_check, ADD CONSTRAINT t_amount_check CHECK (amount > 1)", "constraint", "t_amount_check"),
            ("ALTER INDEX app.t_code_ix SET (fillfactor = 60)", "index", "t_code_ix"),
            ("ALTER TABLE app.t DISABLE TRIGGER t_trg", "trigger", "t_trg"),
            ("CREATE OR REPLACE FUNCTION app.trg() RETURNS trigger LANGUAGE plpgsql SET work_mem = '4MB' AS $$ BEGIN RETURN NEW; END $$", "function", "trg()"),
            ("CREATE OR REPLACE VIEW app.v AS SELECT id, 'other'::text AS tag FROM app.t", "view", "v"),
        };

        foreach (var (sql, kind, name) in changes)
        {
            var before = await HashesAsync(connection, major, ct);
            await PgSchemaReads.ExecuteAsync(connection, sql, ct);
            var after = await HashesAsync(connection, major, ct);

            Assert.True(PgSchemaReads.Hash(before, kind, name) != PgSchemaReads.Hash(after, kind, name), sql);
            var unrelated = before.Where(b => b.Kind == "table" && b.Name == "parent").Select(b => b.Hash);
            Assert.Equal(unrelated, after.Where(a => a.Kind == "table" && a.Name == "parent").Select(a => a.Hash));
        }
    }

    [Fact]
    public async Task AViewAndASqlBodyFunctionSentAgainBehindAnotherStatement_KeepTheirHashAndDefinition()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, major) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        const string view = "CREATE OR REPLACE VIEW public.pos_view AS SELECT 1 AS n WHERE 2 > 1";
        const string function = "CREATE OR REPLACE FUNCTION public.pos_fn() RETURNS integer LANGUAGE sql RETURN (SELECT 1 WHERE 2 > 1)";
        var hasSqlBody = major >= 14;
        await PgSchemaReads.ExecuteAsync(connection, view, ct);
        if (hasSqlBody)
            await PgSchemaReads.ExecuteAsync(connection, function, ct);

        async Task<List<(string Hash, string? Definition)>> ReadAsync()
        {
            var rows = await HashesAsync(connection, major, ct);
            var found = new List<(string, string?)>();
            foreach (var row in rows.Where(r => r.Name is "pos_view" or "pos_fn()").OrderBy(r => r.Name, StringComparer.Ordinal))
            {
                var definitions = await PgSchemaReads.DefinitionsAsync(connection, major, [row], false, ct);
                found.Add((row.Hash, definitions.Single().Definition));
            }

            return found;
        }

        var before = await ReadAsync();
        Assert.Equal(hasSqlBody ? 2 : 1, before.Count);
        await PgSchemaReads.ExecuteAsync(connection, "SELECT 'a longer statement ahead of it';\n" + view, ct);
        if (hasSqlBody)
            await PgSchemaReads.ExecuteAsync(connection, "SELECT 'a longer statement ahead of it';\n" + function, ct);

        Assert.Equal(before, await ReadAsync());
    }

    [Fact]
    public async Task TheSessionsSettingsChangeNoHash()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, major) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        await PgSchemaReads.ExecuteAsync(connection, "SET search_path TO app, public; SET TimeZone TO 'Asia/Kolkata'; SET DateStyle TO 'German'", ct);
        var first = await HashesAsync(connection, major, ct);
        var firstText = await PgSchemaReads.DefinitionsAsync(connection, major, first, server: false, ct);
        await PgSchemaReads.ExecuteAsync(connection,
            "SET search_path TO public; SET TimeZone TO 'America/Lima'; SET DateStyle TO 'SQL, DMY'; SET IntervalStyle TO 'iso_8601'; "
            + "SET extra_float_digits TO -3; SET quote_all_identifiers TO on; SET bytea_output TO 'escape'", ct);
        var second = await HashesAsync(connection, major, ct);

        var secondText = await PgSchemaReads.DefinitionsAsync(connection, major, second, server: false, ct);

        Assert.Equal(first.OrderBy(f => f.Kind).ThenBy(f => f.Oid), second.OrderBy(s => s.Kind).ThenBy(s => s.Oid));
        Assert.Equal(firstText.OrderBy(f => f.Kind).ThenBy(f => f.Oid), secondText.OrderBy(s => s.Kind).ThenBy(s => s.Oid));

        await using var path = new NpgsqlCommand("SHOW search_path", connection);
        Assert.Equal("public", await path.ExecuteScalarAsync(ct));
    }

    [Fact]
    public async Task TheHashesReadReturnsUnderAccessExclusiveLocks_AndTheDefinitionsReadNeverHangs()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, major) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var unlocked = await HashesAsync(connection, major, ct);
        await using var holder = await PgSchemaReads.OpenAsync(scratch.ConnectionString, ct);
        await PgSchemaReads.ExecuteAsync(holder, "BEGIN; LOCK TABLE app.t, app.v, app.ranged IN ACCESS EXCLUSIVE MODE", ct);
        await PgSchemaReads.ExecuteAsync(connection, "SET statement_timeout TO '5s'", ct);

        var locked = await HashesAsync(connection, major, ct);

        Assert.Equal(unlocked.OrderBy(u => u.Kind).ThenBy(u => u.Oid), locked.OrderBy(l => l.Kind).ThenBy(l => l.Oid));
        /* pg_get_indexdef and its siblings lock the table on some releases. There the read fails in seconds, elsewhere it returns. */
        try
        {
            Assert.NotEmpty(await PgSchemaReads.DefinitionsAsync(connection, major, locked, server: false, ct));
        }
        catch (PostgresException ex)
        {
            Assert.Equal(PostgresErrorCodes.LockNotAvailable, ex.SqlState);
        }
    }
}

/// <summary>#12809: the role and database reads. Roles are cluster-wide.</summary>
[Collection("pg-cluster-roles")]
public sealed class PgSchemaCatalogSqlRoleLiveTests
{
    [Fact]
    public async Task RolesAndDatabasesAreReadByAPlainLogin_WithNoPasswordHash_AndAFlagChangesTheHash()
    {
        var ct = TestContext.Current.CancellationToken;
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin), "Set DARLING_TEST_PG to a Postgres connection string to run the schema catalog tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(admin!, ct, plainPostgres: true, emptyStore: true);
        await using var connection = await PgSchemaReads.OpenAsync(scratch.ConnectionString, ct);
        var major = connection.PostgreSqlVersion.Major;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var role = "pm12809_r_" + suffix;
        var group = "pm12809_g_" + suffix;
        var plain = "pm12809_p_" + suffix;
        try
        {
            await PgSchemaReads.ExecuteAsync(connection,
                $"CREATE ROLE {group}; CREATE ROLE {role} LOGIN PASSWORD 'sekret12809' VALID UNTIL '2030-01-02 03:04:05+00'; "
                + $"GRANT {group} TO {role}; ALTER ROLE {role} SET work_mem = '5MB'; CREATE ROLE {plain} LOGIN PASSWORD 'plain12809'; "
                + "CREATE TABLE public.seen (id int PRIMARY KEY CHECK (id > 0)); CREATE VIEW public.seen_v AS SELECT id FROM public.seen", ct);

            await using var reader = await PgSchemaReads.OpenAsync(
                new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = plain, Password = "plain12809" }.ConnectionString, ct);
            var hashes = await PgSchemaReads.ReadAsync(reader, PgSchemaCatalogSql.ServerHashes(major), null, ct);
            var definitions = await PgSchemaReads.DefinitionsAsync(reader, major, hashes, server: true, ct);
            var objects = await PgSchemaReads.ReadAsync(reader, PgSchemaCatalogSql.DatabaseHashes(major), null, ct);
            Assert.Equal(objects.Count, (await PgSchemaReads.DefinitionsAsync(reader, major, objects, server: false, ct)).Count);
            Assert.Contains(objects, o => o.Name == "seen_v");

            var mine = Assert.Single(definitions, d => d.Kind == "role" && d.Name == role).Definition!;
            Assert.Contains($"\"member_of\": [\"{group}\"]", mine);
            Assert.Contains("\"settings\": [\"work_mem\"]", mine);
            Assert.Contains("2030-01-02 03:04:05+00", mine);
            Assert.DoesNotContain("5MB", mine);
            Assert.DoesNotContain(definitions, d => d.Definition!.Contains("SCRAM", StringComparison.Ordinal) || d.Definition.Contains("md5", StringComparison.Ordinal) || d.Definition.Contains("sekret", StringComparison.Ordinal));
            Assert.DoesNotContain(hashes, h => h.Name.StartsWith("pg_", StringComparison.Ordinal) || h.Name is "template0" or "template1");
            Assert.Contains(hashes, h => h.Kind == "database" && h.Name == scratch.DatabaseName);

            await PgSchemaReads.ExecuteAsync(connection, $"ALTER ROLE {role} CREATEDB; ALTER DATABASE {scratch.DatabaseName} CONNECTION LIMIT 7", ct);
            var after = await PgSchemaReads.ReadAsync(reader, PgSchemaCatalogSql.ServerHashes(major), null, ct);

            Assert.NotEqual(PgSchemaReads.Hash(hashes, "role", role), PgSchemaReads.Hash(after, "role", role));
            Assert.NotEqual(PgSchemaReads.Hash(hashes, "database", scratch.DatabaseName), PgSchemaReads.Hash(after, "database", scratch.DatabaseName));
            Assert.Equal(PgSchemaReads.Hash(hashes, "role", group), PgSchemaReads.Hash(after, "role", group));
        }
        finally
        {
            await PgSchemaReads.ExecuteAsync(connection, $"DROP ROLE IF EXISTS {role}; DROP ROLE IF EXISTS {group}; DROP ROLE IF EXISTS {plain}", CancellationToken.None);
        }
    }
}
