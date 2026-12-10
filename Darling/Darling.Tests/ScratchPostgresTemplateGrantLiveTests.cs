using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's
   rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #10541: the cleanup that takes a role's grants out of a store template must stay inside that database. A cluster that
/// also hosts a live store, or whose other tests grant CONNECT on their own database, must keep those grants.
/// </summary>
public sealed class ScratchPostgresTemplateGrantLiveTests
{
    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
    }

    /// <summary>Rows of <c>aclexplode</c> on the database's own ACL for <paramref name="role"/>. PUBLIC holds CONNECT by
    /// default, so <c>has_database_privilege</c> cannot tell a grant to the role from the default.</summary>
    private static Task<long> DatabaseGrantsAsync(NpgsqlConnection connection, string database, string role, CancellationToken ct) =>
        CountAsync(
            connection,
            $"""
            SELECT count(*) FROM pg_catalog.pg_database AS d
            CROSS JOIN LATERAL pg_catalog.aclexplode(d.datacl) AS a
            WHERE d.datname = '{database}' AND a.grantee = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = '{role}')
            """,
            ct);

    /// <summary>Every object-level ACL row the role has in the connected database: tables, sequences, functions, schemas
    /// and default privileges.</summary>
    private static Task<long> LocalAclRowsAsync(NpgsqlConnection connection, string role, CancellationToken ct) =>
        CountAsync(
            connection,
            $"""
            SELECT count(*) FROM pg_catalog.pg_shdepend AS d
            WHERE d.dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())
              AND d.refclassid = 'pg_catalog.pg_authid'::pg_catalog.regclass
              AND d.deptype = 'a'
              AND d.refobjid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = '{role}')
            """,
            ct);

    /// <summary>
    /// A role with grants in the cleaned database and CONNECT on a second database. The cleanup takes the first away and
    /// leaves the second. <c>DROP OWNED BY</c> took both: it also revokes a role's privileges on shared objects, which
    /// are databases, tablespaces and parameters across the whole cluster.
    /// </summary>
    [Fact]
    public async Task TheTemplateGrantCleanup_RevokesTheRolesGrantsInItsDatabase_AndLeavesItsConnectOnAnotherDatabase()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live store-template tests (they mint their own scratch databases).");
        var ct = TestContext.Current.CancellationToken;
        var role = "tmplgrant_" + Guid.NewGuid().ToString("N");

        await using var cleaned = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var other = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);

        var bodySucceeded = false;
        try
        {
            await using (var connection = new NpgsqlConnection(cleaned.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await ExecuteAsync(connection, $"CREATE ROLE \"{role}\"", ct);
                await ExecuteAsync(connection, $"GRANT CONNECT ON DATABASE \"{other.DatabaseName}\" TO \"{role}\"", ct);
                await ExecuteAsync(connection, $"GRANT CONNECT ON DATABASE \"{cleaned.DatabaseName}\" TO \"{role}\"", ct);
                await ExecuteAsync(
                    connection,
                    $"""
                    CREATE SCHEMA tmplgrant;
                    CREATE TABLE tmplgrant.t (id int);
                    CREATE SEQUENCE tmplgrant.s;
                    CREATE FUNCTION tmplgrant.f() RETURNS int LANGUAGE sql AS 'SELECT 1';
                    GRANT USAGE ON SCHEMA tmplgrant TO "{role}";
                    GRANT SELECT ON tmplgrant.t TO "{role}";
                    GRANT USAGE ON SEQUENCE tmplgrant.s TO "{role}";
                    GRANT EXECUTE ON FUNCTION tmplgrant.f() TO "{role}";
                    GRANT USAGE ON SCHEMA public TO "{role}";
                    ALTER DEFAULT PRIVILEGES IN SCHEMA tmplgrant GRANT SELECT ON TABLES TO "{role}";
                    ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON FUNCTIONS TO "{role}";
                    """,
                    ct);

                Assert.True(await LocalAclRowsAsync(connection, role, ct) >= 6, "The seeded grants must exist before the cleanup runs.");
                Assert.Equal(1L, await DatabaseGrantsAsync(connection, cleaned.DatabaseName, role, ct));
                Assert.Equal(1L, await DatabaseGrantsAsync(connection, other.DatabaseName, role, ct));

                await ScratchPostgres.RevokeRoleGrantsAsync(connection);

                Assert.Equal(0L, await LocalAclRowsAsync(connection, role, ct));
                Assert.Equal(0L, await DatabaseGrantsAsync(connection, cleaned.DatabaseName, role, ct));
                Assert.Equal(1L, await DatabaseGrantsAsync(connection, other.DatabaseName, role, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cleaned.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecuteAsync(cleanup, $"DROP OWNED BY \"{role}\"", cleanupCt);
                await ExecuteAsync(cleanup, $"REVOKE ALL ON DATABASE \"{other.DatabaseName}\" FROM \"{role}\"", cleanupCt);
                await ExecuteAsync(cleanup, $"DROP ROLE IF EXISTS \"{role}\"", cleanupCt);
            });
        }
    }
}
