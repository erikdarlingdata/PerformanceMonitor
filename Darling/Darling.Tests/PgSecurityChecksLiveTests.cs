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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12816 on a live PostgreSQL: the check states of <c>pg_security_checks</c> and what the read keeps. The hba rules come from rows the test writes
/// in place of <c>pg_hba_file_rules()</c>, because the test does not own the server's <c>pg_hba.conf</c>.
/// </summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgSecurityChecksLiveTests
{
    private const int ServerId = 912816;

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the security check live tests.");
        return connectionString!;
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> DatabaseAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Pooling = false }.ConnectionString);
        await connection.OpenAsync(ct);
        return (scratch, connection);
    }

    private static async Task<Dictionary<string, PgSecurityChecksCollector.Row>> CollectAsync(
        NpgsqlConnection connection, string hbaSource, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            PgSecurityChecksCollector.BuildQueryText(connection.PostgreSqlVersion.Major, hbaSource), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgSecurityChecksCollector.Instance.ReadAsync(reader, null!, ct);
        Assert.Equal(9, rows.Count);
        return rows.ToDictionary(r => r.CheckName, StringComparer.Ordinal);
    }

    /* One rule per row: line, type, address, netmask, method, error. Every row carries an options secret. */
    private static string Rules(params string[] rows) =>
        "SELECT * FROM (VALUES " + string.Join(", ", rows.Select(r => "(" + r + ", ARRAY['ldapbindpasswd=hunter2'])"))
        + ") AS t(line_number, file_name, type, database, user_name, address, netmask, auth_method, error, options)";

    private static string Rule(int line, string type, string? address, string? netmask, string? method, string? error = null)
    {
        static string Text(string? v) => v is null ? "NULL::text" : $"'{v}'::text";
        return $"{line}, '/etc/pg_hba.conf'::text, {Text(type)}, ARRAY['all'], ARRAY['all'], {Text(address)}, {Text(netmask)}, {Text(method)}, {Text(error)}";
    }

    [Fact]
    public async Task TheHbaStates_FollowTheRules_AndNeverCarryOptionsOrErrorText()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        async Task<string> StateAsync(string check, params string[] rules) => (await CollectAsync(connection, Rules(rules), ct))[check].State;

        Assert.Equal("ok", await StateAsync("hba_no_password", Rule(1, "host", "10.0.0.0", "255.0.0.0", "scram-sha-256")));
        Assert.Equal("review", await StateAsync("hba_no_password",
            Rule(1, "local", null, null, "trust"), Rule(2, "host", "127.0.0.1", "255.255.255.255", "trust"),
            Rule(3, "host", "::1", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", "trust"), Rule(4, "host", "samehost", null, "trust")));
        Assert.Equal("warning", await StateAsync("hba_no_password", Rule(1, "host", "10.0.0.0", "255.0.0.0", "trust")));
        /* A loopback address with a mask wide enough to match other machines is not loopback. */
        Assert.Equal("warning", await StateAsync("hba_no_password", Rule(1, "host", "127.0.0.1", "0.0.0.0", "trust")));

        Assert.Equal("review", await StateAsync("hba_clear_password",
            Rule(1, "hostssl", "all", null, "password"), Rule(2, "hostgssenc", "all", null, "password"), Rule(3, "local", null, null, "password")));
        Assert.Equal("review", await StateAsync("hba_clear_password", Rule(1, "host", "127.0.0.1", "255.255.255.255", "password")));
        Assert.Equal("warning", await StateAsync("hba_clear_password", Rule(1, "host", "all", null, "password")));
        Assert.Equal("warning", await StateAsync("hba_clear_password", Rule(1, "hostnossl", "all", null, "password")));

        Assert.Equal("review", await StateAsync("hba_md5", Rule(1, "host", "all", null, "md5")));
        Assert.Equal("ok", await StateAsync("hba_md5", Rule(1, "host", "all", null, "scram-sha-256")));

        var broken = await CollectAsync(connection, Rules(Rule(7, "host", null, null, null, "unrecognized option: hunter2")), ct);
        Assert.Equal("review", broken["hba_errors"].State);
        Assert.Contains("\"line\": 7", broken["hba_errors"].Items!, StringComparison.Ordinal);
        Assert.DoesNotContain("hunter2", string.Join(' ', broken.Values.Select(r => r.Items + r.Reason)), StringComparison.Ordinal);

        var listed = await CollectAsync(connection, Rules(Rule(1, "host", "10.0.0.0", "255.0.0.0", "trust")), ct);
        Assert.DoesNotContain("hunter2", listed["hba_no_password"].Items!, StringComparison.Ordinal);
        Assert.Equal(1, listed["hba_no_password"].ItemCount);
    }

    [Fact]
    public async Task ALoginWithoutTheGrants_GetsNotVisible_AndTheOtherChecksStillAnswer()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var role = "sec_" + Guid.NewGuid().ToString("N")[..12];
        await ExecAsync(connection, $"CREATE ROLE {role} LOGIN PASSWORD 'sec-test-pw'", ct);
        try
        {
            var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = role, Password = "sec-test-pw", Pooling = false };
            await using var limited = new NpgsqlConnection(builder.ConnectionString);
            await limited.OpenAsync(ct);
            var rows = await CollectAsync(limited, PgSecurityChecksCollector.HbaRulesSource, ct);

            foreach (var check in new[] { "hba_no_password", "hba_clear_password", "hba_md5", "hba_errors" })
            {
                Assert.Equal("not_visible", rows[check].State);
                Assert.Contains("GRANT EXECUTE", rows[check].Reason!, StringComparison.OrdinalIgnoreCase);
                Assert.Null(rows[check].ItemCount);
            }

            Assert.Equal("not_visible", rows["unencrypted_sessions"].State);
            Assert.Contains("pg_read_all_stats", rows["unencrypted_sessions"].Reason!, StringComparison.Ordinal);
            foreach (var check in new[] { "password_encryption", "superuser_logins", "server_access_logins", "public_schema_create" })
            {
                Assert.NotEqual("not_visible", rows[check].State);
            }
        }
        finally
        {
            await ExecAsync(connection, $"DROP ROLE {role}", ct);
        }
    }

    [Fact]
    public async Task PublicCreateOnThePublicSchema_WarnsInThatDatabaseOnly()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        var (other, otherConnection) = await DatabaseAsync(ct);
        await using var ___ = other;
        await using var ____ = otherConnection;
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 15, "PUBLIC has CREATE on schema public by default before PostgreSQL 15.");

        Assert.Equal("ok", (await CollectAsync(connection, PgSecurityChecksCollector.HbaRulesSource, ct))["public_schema_create"].State);
        await ExecAsync(connection, "GRANT CREATE ON SCHEMA public TO PUBLIC", ct);
        Assert.Equal("warning", (await CollectAsync(connection, PgSecurityChecksCollector.HbaRulesSource, ct))["public_schema_create"].State);
        Assert.Equal("ok", (await CollectAsync(otherConnection, PgSecurityChecksCollector.HbaRulesSource, ct))["public_schema_create"].State);
    }

    [Fact]
    public async Task TheRead_KeepsOneRowPerServerCheck_AndDropsADatabaseThatLeft()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await PgMigrations.MigrateAsync(connection, ct);

        var now = DateTime.UtcNow;
        async Task InsertAsync(DateTime at, string database, string check, string scope, string state) =>
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_security_checks (collection_id, collection_time, server_id, server_name, database_name, check_name, scope, state) VALUES ($1, $2, 912816, 'sec-srv', $3, $4, $5, $6)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), database, check, scope, state);

        await InsertAsync(now.AddDays(-3), "gone", "public_schema_create", "database", "warning");
        foreach (var database in new[] { "app", "web" })
        {
            await InsertAsync(now, database, "hba_md5", "server", "review");
            await InsertAsync(now, database, "public_schema_create", "database", "ok");
        }

        await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);
        var rows = await DarlingPgSecurityChecksReader.GetLatestAsync(store, ServerId, ct);

        Assert.Single(rows, r => r.CheckName == "hba_md5");
        Assert.Equal(new[] { "app", "web" }, rows.Where(r => r.CheckName == "public_schema_create").Select(r => r.DatabaseName).Order().ToArray());
        Assert.Equal("review", rows[0].State);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
