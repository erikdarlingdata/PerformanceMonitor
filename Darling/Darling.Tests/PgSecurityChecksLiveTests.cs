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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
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
        NpgsqlConnection connection, string hbaSource, CancellationToken ct, string sessions = PgSecurityChecksCollector.SessionsSource)
    {
        await using var command = new NpgsqlCommand(
            PgSecurityChecksCollector.BuildQueryText(connection.PostgreSqlVersion.Major, hbaSource, sessions), connection);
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
                /* The read blanks the database of a server check, so the advice cannot point at one. */
                Assert.DoesNotContain("this database", rows[check].Reason!, StringComparison.Ordinal);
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
    public async Task AFileRoleHeldThroughAGroup_NamesTheGroupThatHoldsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 11, "The file roles need PostgreSQL 11.");

        var suffix = Guid.NewGuid().ToString("N")[..12];
        var (holder, middle, direct, through, both) = ("sec_h_" + suffix, "sec_m_" + suffix, "sec_d_" + suffix, "sec_t_" + suffix, "sec_b_" + suffix);
        try
        {
            await ExecAsync(connection,
                $"CREATE ROLE {holder}; CREATE ROLE {middle}; CREATE ROLE {direct} LOGIN; CREATE ROLE {through} LOGIN; CREATE ROLE {both} LOGIN; "
                + $"GRANT pg_read_server_files TO {holder}, {direct}, {both}; GRANT {holder} TO {middle}, {both}; GRANT {middle} TO {through}", ct);
            var row = (await CollectAsync(connection, PgSecurityChecksCollector.HbaRulesSource, ct))["server_access_logins"];
            using var items = System.Text.Json.JsonDocument.Parse(row.Items!);
            string Granted(string role) =>
                Assert.Single(items.RootElement.EnumerateArray(), i => i.GetProperty("role").GetString() == role).GetProperty("granted").GetString()!;

            Assert.Equal("pg_read_server_files", Granted(direct));
            Assert.Contains(holder, Granted(through), StringComparison.Ordinal);
            Assert.DoesNotContain(middle, Granted(through), StringComparison.Ordinal);
            Assert.DoesNotContain("directly", Granted(through), StringComparison.Ordinal);
            Assert.Contains(holder, Granted(both), StringComparison.Ordinal);
            Assert.Contains("directly", Granted(both), StringComparison.Ordinal);
        }
        finally
        {
            await ExecAsync(connection,
                $"DROP ROLE IF EXISTS {through}; DROP ROLE IF EXISTS {both}; DROP ROLE IF EXISTS {direct}; DROP ROLE IF EXISTS {middle}; DROP ROLE IF EXISTS {holder}", ct);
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

    [Fact]
    public async Task AFileWithAnError_HidesTheCleanRuleChecks_AndKeepsAWarning()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var rows = await CollectAsync(connection,
            Rules(Rule(1, "host", "all", null, "password"), Rule(2, "host", null, null, null, "bad line")), ct);

        Assert.Equal("not_visible", rows["hba_no_password"].State);
        Assert.NotNull(rows["hba_no_password"].Reason);
        Assert.Equal("not_visible", rows["hba_md5"].State);
        Assert.Equal("warning", rows["hba_clear_password"].State);
        Assert.Equal("review", rows["hba_errors"].State);
    }

    [Fact]
    public async Task TheMonitorsOwnSessions_AreNotCounted_AndAnotherApplicationIs()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        async Task<NpgsqlConnection> OpenAsync(string application)
        {
            var opened = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
                { Pooling = false, SslMode = SslMode.Disable, ApplicationName = application }.ConnectionString);
            await opened.OpenAsync(ct);
            return opened;
        }

        await using var monitor = await OpenAsync("sec-monitor");
        await using var twin = await OpenAsync("sec-monitor");
        const string remote = "(SELECT pid, datname, usename, application_name, backend_type, '192.0.2.4'::inet AS client_addr FROM pg_catalog.pg_stat_activity "
            + "WHERE application_name LIKE 'sec-%')";

        Assert.Equal("ok", (await CollectAsync(monitor, PgSecurityChecksCollector.HbaRulesSource, ct, remote))["unencrypted_sessions"].State);

        await using var app = await OpenAsync("sec-app");
        var row = (await CollectAsync(monitor, PgSecurityChecksCollector.HbaRulesSource, ct, remote))["unencrypted_sessions"];
        Assert.Equal("warning", row.State);
        Assert.Equal(1, row.ItemCount);
        Assert.Contains("sec-app", row.Items!, StringComparison.Ordinal);
    }

    private static async Task InsertCheckAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, string database, string check, string scope, string state) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_security_checks (collection_id, collection_time, server_id, server_name, database_name, check_name, scope, state) VALUES ($1, $2, 912816, 'sec-srv', $3, $4, $5, $6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), database, check, scope, state);

    private static NpgsqlDataSource Store(ScratchPostgres scratch) =>
        NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);

    [Fact]
    public async Task AServerCheck_KeepsTheWorstReadableState()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await PgMigrations.MigrateAsync(connection, ct);

        var now = DateTime.UtcNow;
        await InsertCheckAsync(connection, ct, now, "a", "password_encryption", "server", "ok");
        await InsertCheckAsync(connection, ct, now, "b", "password_encryption", "server", "warning");
        await InsertCheckAsync(connection, ct, now, "a", "hba_md5", "server", "not_visible");
        await InsertCheckAsync(connection, ct, now, "b", "hba_md5", "server", "ok");

        await using var store = Store(scratch);
        var rows = await DarlingPgSecurityChecksReader.GetLatestAsync(store, ServerId, ct);
        Assert.Equal("warning", Assert.Single(rows, r => r.CheckName == "password_encryption").State);
        Assert.Equal("ok", Assert.Single(rows, r => r.CheckName == "hba_md5").State);
    }

    [Fact]
    public async Task AnOkRuleCheck_SaysWhatItLeavesOpen_AndNoOtherCheckDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO servers (server_id, server_name) VALUES (912816, 'sec-srv')");
        foreach (var (check, state) in new[] { ("hba_md5", "ok"), ("hba_no_password", "warning"), ("password_encryption", "ok") })
        {
            await InsertCheckAsync(connection, ct, DateTime.UtcNow, "a", check, "server", state);
        }

        await using var store = Store(scratch);
        using var answer = JsonDocument.Parse(await DarlingMcpPgSecurityTools.GetPgSecurityChecks(store, "sec-srv", ct));
        var said = answer.RootElement.GetProperty("checks").EnumerateArray()
            .Where(c => c.TryGetProperty("when_ok", out var open) && open.ValueKind == JsonValueKind.String)
            .Select(c => c.GetProperty("check_name").GetString());
        Assert.Equal(new[] { "hba_md5" }, said);

        /* #13734: the text of the problem comes only with a check that found it. */
        var problems = answer.RootElement.GetProperty("checks").EnumerateArray()
            .Where(c => c.TryGetProperty("what_it_means", out var means) && means.ValueKind == JsonValueKind.String)
            .Select(c => c.GetProperty("check_name").GetString());
        Assert.Equal(new[] { "hba_no_password" }, problems);
    }

    [Fact]
    public async Task ADatabaseTheNewestRunDidNotRead_IsNamed_AndItsRowIsOld()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO servers (server_id, server_name) VALUES (912816, 'sec-srv')");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, excluded_databases) VALUES (912816, 'sec-srv', 'sec-srv', ARRAY['left_out'])");

        var now = DateTime.UtcNow;
        await InsertCheckAsync(connection, ct, now.AddHours(-6), "locked", "public_schema_create", "database", "ok");
        await InsertCheckAsync(connection, ct, now, "app", "public_schema_create", "database", "ok");
        foreach (var (name, template, connectable) in new[]
            { ("app", false, true), ("locked", false, true), ("left_out", false, true), ("template1", true, true), ("template0", true, false), ("rdsadmin", false, true), ("cloudsqladmin", false, true), ("alloydbadmin", false, true) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_database_size_stats (collection_id, collection_time, server_id, server_name, database_name, is_template, allows_connections) VALUES ($1, $2, 912816, 'sec-srv', $3, $4, $5)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now), name, template, connectable);
        }

        await using var store = Store(scratch);
        using var answer = JsonDocument.Parse(await DarlingMcpPgSecurityTools.GetPgSecurityChecks(store, "sec-srv", ct));
        Assert.Equal(new[] { "locked" }, answer.RootElement.GetProperty("databases_not_read").EnumerateArray().Select(d => d.GetString()));
        var old = answer.RootElement.GetProperty("checks").EnumerateArray().ToDictionary(c => c.GetProperty("database").GetString()!, c => c.GetProperty("old").GetBoolean());
        Assert.True(old["locked"]);
        Assert.False(old["app"]);

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, enabled, databases) VALUES (912816, 'pg_security_checks', TRUE, ARRAY['app'])");
        Assert.Empty(await DarlingPgSecurityChecksReader.GetNotReadDatabasesAsync(store, ServerId, ct));
    }

    [Fact]
    public async Task RowsOfACollectorThatStopped_AreMarkedOld()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await PgMigrations.MigrateAsync(connection, ct);
        await InsertCheckAsync(connection, ct, DateTime.UtcNow.AddDays(-20), "app", "hba_md5", "server", "ok");

        await using var store = Store(scratch);
        Assert.True(Assert.Single(await DarlingPgSecurityChecksReader.GetLatestAsync(store, ServerId, ct)).IsOld);
    }

    [Fact]
    public async Task AFailedFirstRun_IsNotAnsweredAsNoRunYet()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO servers (server_id, server_name) VALUES (912816, 'sec-srv')");

        await using var store = Store(scratch);
        async Task<(string? Reason, string Message)> AnswerAsync()
        {
            using var answer = JsonDocument.Parse(await DarlingMcpPgSecurityTools.GetPgSecurityChecks(store, "sec-srv", ct));
            Assert.Equal("unavailable", answer.RootElement.GetProperty("status").GetString());
            return (answer.RootElement.GetProperty("hints").GetProperty("reason").GetString(), answer.RootElement.GetProperty("message").GetString()!);
        }

        Assert.Equal("no_run", (await AnswerAsync()).Reason);

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message) VALUES (1, 912816, 'sec-srv', 'pg_security_checks', $1, 'ERROR', 'boom-42')",
            DarlingMcpTestData.Naive(DateTime.UtcNow));
        var failed = await AnswerAsync();
        Assert.Equal("last_run_failed", failed.Reason);
        Assert.Contains("boom-42", failed.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailedRunAfterStoredResults_IsSaid_WithTheTimeOfTheResults()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await DatabaseAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO servers (server_id, server_name) VALUES (912816, 'sec-srv')");
        var stored = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddHours(-6));
        await InsertCheckAsync(connection, ct, stored, "app", "hba_md5", "server", "ok");

        await using var store = Store(scratch);
        async Task<JsonElement> AnswerAsync(int logId, DateTime at, string status, string? error)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message) VALUES ($1::bigint, 912816, 'sec-srv', 'pg_security_checks', $2, $3, $4::text)",
                (long)logId, DarlingMcpTestData.Naive(at), status, (object?)error ?? DBNull.Value);
            using var answer = JsonDocument.Parse(await DarlingMcpPgSecurityTools.GetPgSecurityChecks(store, "sec-srv", ct));
            Assert.Single(answer.RootElement.GetProperty("checks").EnumerateArray());
            return answer.RootElement.Clone();
        }

        Assert.False((await AnswerAsync(1, stored.AddSeconds(2), "SUCCESS", null)).GetProperty("last_run_failed").GetBoolean());

        var failed = await AnswerAsync(2, stored.AddHours(5), "ERROR", "boom-42");
        Assert.True(failed.GetProperty("last_run_failed").GetBoolean());
        Assert.Equal(stored, failed.GetProperty("results_at").GetDateTime().ToUniversalTime());
        Assert.Contains("boom-42", failed.GetProperty("not_read_note").GetString(), StringComparison.Ordinal);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
