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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// The PostgreSQL arm of <c>get_resource_use_by_tag</c> and <c>test_query_tag_rule</c> (#12363) on a real store, with
/// <c>collect.pg_session_states</c> seeded directly.
/// </summary>
public sealed class PgQueryTagRollupLiveTests
{
    private const int PgServer = 7601;
    private const int SqlServer = 7602;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Ctx(NpgsqlConnection Store, NpgsqlDataSource Source, CancellationToken Ct);

    private static async Task WithStoreAsync(Func<Ctx, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the PostgreSQL query-tag pins.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var store = new NpgsqlConnection(connectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);
        await using var source = NpgsqlDataSource.Create(connectionString);
        await ExecAsync(store, "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, created_date, modified_date) "
            + $"VALUES ({PgServer}, 'pg-one', 'pg-one', TRUE, 'postgres', now(), now())", ct);
        await ExecAsync(store, "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, engine_kind, created_date, modified_date) "
            + $"VALUES ({SqlServer}, 'sql-two', 'sql-two', TRUE, 15, 'sqlserver', now(), now())", ct);

        var bodySucceeded = false;
        try
        {
            await body(new Ctx(store, source, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string Literal(DateTime utc) => "'" + utc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'::timestamp";

    private static string Quote(string? text) => text is null ? "NULL" : "'" + text.Replace("'", "''", StringComparison.Ordinal) + "'";

    private static Task SampleAsync(Ctx c, DateTime at, string? app, string state, string? waitEventType = null, string? user = "svc", string? db = "sales", string client = "10.0.0.5") =>
        ExecAsync(c.Store,
            "INSERT INTO collect.pg_session_states (collection_id, collection_time, server_id, server_name, pid, database_name, username, application_name, "
            + "client_addr, backend_type, state, wait_event_type) VALUES ("
            + $"{CollectionIdGenerator.Next()}, {Literal(at)}, {PgServer}, 'pg-one', 100, {Quote(db)}, {Quote(user)}, {Quote(app)}, {Quote(client)}, "
            + $"'client backend', {Quote(state)}, {Quote(waitEventType)})", c.Ct);

    private static async Task<int> TagAsync(Ctx c, string name)
    {
        await using var command = new NpgsqlCommand("INSERT INTO config.query_tags (name) VALUES ($1) RETURNING id", c.Store);
        command.Parameters.Add(new NpgsqlParameter { Value = name });
        return Convert.ToInt32(await command.ExecuteScalarAsync(c.Ct), CultureInfo.InvariantCulture);
    }

    private static Task RuleAsync(Ctx c, string field, string pattern, int tag) =>
        ExecAsync(c.Store, $"INSERT INTO config.query_tag_rules (tag_id, match_field, pattern, created_by) VALUES ({tag}, '{field}', {Quote(pattern)}, 'test')", c.Ct);

    private static JsonElement PgSection(JsonDocument doc) =>
        doc.RootElement.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("section").GetString() == "pg_active_sessions");

    /// <summary>
    /// Active samples are counted per tag by the application-name rule, the sample at the window's end counts and the one at its start does
    /// not, an idle session counts nowhere, and sessions no rule tags (a different application, and a NULL one) are the untagged row.
    /// </summary>
    [Fact]
    public async Task ActiveSamplesAreCountedPerTag_WithAnUntaggedRow_OverAHalfOpenWindow()
    {
        await WithStoreAsync(async c =>
        {
            var end = DateTime.UtcNow.AddHours(-1);
            end = new DateTime(end.Ticks - (end.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
            var start = end.AddHours(-2);
            var billing = await TagAsync(c, "billing");
            await RuleAsync(c, "application", "billing-*", billing);

            await SampleAsync(c, end.AddMinutes(-30), "billing-api", "active");
            await SampleAsync(c, end, "billing-worker", "active", waitEventType: "Lock");
            await SampleAsync(c, start, "billing-api", "active");
            await SampleAsync(c, end.AddMinutes(-20), "billing-api", "idle in transaction");
            await SampleAsync(c, end.AddMinutes(-10), "reporting", "active");
            await SampleAsync(c, end.AddMinutes(-5), null, "active");

            using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRollupTools.GetResourceUseByTagCore(
                c.Source, "pg-one", 2, null, 25, end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), null, c.Ct));
            var section = PgSection(doc);

            Assert.Equal("ok", section.GetProperty("status").GetString());
            Assert.Equal(1, doc.RootElement.GetProperty("sections").GetArrayLength());
            var row = section.GetProperty("tag_rows").EnumerateArray().Single(r => r.GetProperty("tag").GetString() == "billing");
            Assert.Equal(2, row.GetProperty("own").GetProperty("active_session_samples").GetDouble());
            Assert.Equal(1, row.GetProperty("own").GetProperty("waiting_session_samples").GetDouble());
            Assert.Equal(2, section.GetProperty("untagged").GetProperty("active_session_samples").GetDouble());
            Assert.Equal(4, section.GetProperty("total").GetProperty("active_session_samples").GetDouble());
            Assert.Contains("not CPU time", section.GetProperty("unit").GetString() ?? string.Empty, StringComparison.OrdinalIgnoreCase);
        });
    }

    /// <summary>A sample stored with a /32 or /128 suffix and one without are one client, and a host rule written either way matches both (#12643).</summary>
    [Fact]
    public async Task AClientAddressStoredWithAndWithoutItsMask_IsOneClient()
    {
        await WithStoreAsync(async c =>
        {
            var at = DateTime.UtcNow.AddMinutes(-30);
            var tag = await TagAsync(c, "billing");
            await RuleAsync(c, "host", "10.0.0.5/32", tag);
            await RuleAsync(c, "host", "2001:db8::5", tag);
            foreach (var client in new[] { "10.0.0.5/32", "10.0.0.5", "2001:db8::5/128", "2001:db8::5" })
            {
                await SampleAsync(c, at, "billing-api", "active", client: client);
            }

            var identities = await new QueryTagRuleStore(c.Source).ReadPgSessionIdentitiesAsync(PgServer, at.AddHours(-1), at.AddHours(1), c.Ct);
            Assert.Equal(
                [("10.0.0.5", 2L), ("2001:db8::5", 2L)],
                identities.Select(i => (i.Identity.ClientAddr!, i.Samples)).OrderBy(i => i.Item1, StringComparer.Ordinal));

            using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRollupTools.GetResourceUseByTagCore(
                c.Source, "pg-one", 2, null, 25, null, null, c.Ct));
            var row = PgSection(doc).GetProperty("tag_rows").EnumerateArray().Single(r => r.GetProperty("tag").GetString() == "billing");
            Assert.Equal(4, row.GetProperty("own").GetProperty("active_session_samples").GetDouble());
        });
    }

    /// <summary>A mixed fleet answers both arms: the SQL Server sections and the PostgreSQL section, each with its own name.</summary>
    [Fact]
    public async Task AMixedFleet_AnswersTheSqlServerSections_AndThePostgresSection()
    {
        await WithStoreAsync(async c =>
        {
            var billing = await TagAsync(c, "billing");
            await RuleAsync(c, "application", "billing-*", billing);
            await SampleAsync(c, DateTime.UtcNow.AddMinutes(-30), "billing-api", "active");

            using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRollupTools.GetResourceUseByTagCore(c.Source, null, 24, null, 25, null, null, c.Ct));
            var names = doc.RootElement.GetProperty("sections").EnumerateArray().Select(s => s.GetProperty("section").GetString()).ToList();

            Assert.Contains("plan_cache", names);
            Assert.Contains("pg_active_sessions", names);
            var pg = PgSection(doc).GetProperty("servers").EnumerateArray().Single();
            Assert.Equal("pg-one", pg.GetProperty("server").GetString());
        });
    }

    /// <summary>
    /// A rule on a field with no PostgreSQL meaning says it does not apply to a PostgreSQL target, where the old read answered zero matches.
    /// A rule on the application field is tested against the stored session identities.
    /// </summary>
    [Fact]
    public async Task TestQueryTagRule_OnAPostgresServer_RefusesAnObjectRule_AndTestsAnApplicationRule()
    {
        await WithStoreAsync(async c =>
        {
            var billing = await TagAsync(c, "billing");
            await SampleAsync(c, DateTime.UtcNow.AddMinutes(-30), "billing-api", "active");
            var store = new QueryTagRuleStore(c.Source);

            using var objectRule = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(
                store, null, "object", "dbo.*", billing, 100, PgServer, 168, TimeProvider.System, c.Ct));
            Assert.Equal("not_applicable", objectRule.RootElement.GetProperty("status").GetString());
            Assert.Contains("does not apply to PostgreSQL targets", objectRule.RootElement.GetProperty("message").GetString());

            using var appRule = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(
                store, null, "application", "billing-*", billing, 100, PgServer, 168, TimeProvider.System, c.Ct));
            Assert.Equal("ok", appRule.RootElement.GetProperty("status").GetString());
            Assert.Equal(1, appRule.RootElement.GetProperty("identities_matched").GetInt32());
            Assert.Equal(1, appRule.RootElement.GetProperty("would_tag_samples").GetInt32());
        });
    }

    /// <summary>
    /// The dry run counts by rule, as the SQL Server arm does (#12363 review): a higher-ranked rule that carries the same tag still holds
    /// the identity, so the tested rule's identity is held and not would_tag.
    /// </summary>
    [Fact]
    public async Task TestQueryTagRule_OnAPostgresServer_CountsByRule_SoASameTagHigherRuleHoldsTheIdentity()
    {
        await WithStoreAsync(async c =>
        {
            var billing = await TagAsync(c, "billing");
            var store = new QueryTagRuleStore(c.Source);
            await store.InsertRuleAsync(QueryTagRuleField.Application, "billing-*", 100, true, billing, null, "test", c.Ct);
            var tested = await store.InsertRuleAsync(QueryTagRuleField.Application, "billing-api", 200, true, billing, null, "test", c.Ct);
            await SampleAsync(c, DateTime.UtcNow.AddMinutes(-30), "billing-api", "active");
            await SampleAsync(c, DateTime.UtcNow.AddMinutes(-20), "billing-api", "active");

            using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(
                store, (int)tested.Id, null, null, null, 100, PgServer, 168, TimeProvider.System, c.Ct));

            Assert.Equal(1, doc.RootElement.GetProperty("identities_matched").GetInt32());
            Assert.Equal(0, doc.RootElement.GetProperty("would_tag_identities").GetInt32());
            Assert.Equal(0, doc.RootElement.GetProperty("would_tag_samples").GetInt32());
            Assert.Equal(1, doc.RootElement.GetProperty("held_by_higher_rule").GetInt32());
            Assert.Equal("held_by_higher_rule", doc.RootElement.GetProperty("samples")[0].GetProperty("outcome").GetString());
            Assert.False(doc.RootElement.GetProperty("samples_truncated").GetBoolean());
        });
    }

    /// <summary>
    /// The PostgreSQL arm reads the hours asked for (#12363 review): the SQL Server widening to the sighting stamp's width does not apply
    /// to session samples, so a sample older than a short window is not counted and the answer does not say it widened. An out of range
    /// window is refused, never clamped.
    /// </summary>
    [Fact]
    public async Task TestQueryTagRule_OnAPostgresServer_KeepsTheRequestedHours_AndRefusesOutOfRangeHours()
    {
        await WithStoreAsync(async c =>
        {
            var billing = await TagAsync(c, "billing");
            var store = new QueryTagRuleStore(c.Source);
            await SampleAsync(c, DateTime.UtcNow.AddMinutes(-30), "billing-api", "active");
            await SampleAsync(c, DateTime.UtcNow.AddHours(-3), "billing-worker", "active");

            using var shortWindow = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(
                store, null, "application", "billing-*", billing, 100, PgServer, 1, TimeProvider.System, c.Ct));
            Assert.Equal(1, shortWindow.RootElement.GetProperty("window_hours").GetInt32());
            Assert.Equal(1, shortWindow.RootElement.GetProperty("identities_examined").GetInt32());
            Assert.DoesNotContain("widened", shortWindow.RootElement.GetProperty("message").GetString(), StringComparison.OrdinalIgnoreCase);

            foreach (var hours in new[] { 0, DarlingMcpQueryTagRuleTools.MaxWindowHours + 1 })
            {
                using var refused = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(
                    store, null, "application", "billing-*", billing, 100, PgServer, hours, TimeProvider.System, c.Ct));
                Assert.Equal("invalid_window", refused.RootElement.GetProperty("refusal").GetString());
            }
        });
    }

    /// <summary>The identity list is cut at MaxSamples and the answer says so, as the SQL Server arm does (#12363 review).</summary>
    [Fact]
    public async Task TestQueryTagRule_OnAPostgresServer_SaysWhenTheSamplesListIsCut()
    {
        await WithStoreAsync(async c =>
        {
            var billing = await TagAsync(c, "billing");
            var store = new QueryTagRuleStore(c.Source);
            for (var i = 0; i < DarlingMcpQueryTagRuleTools.MaxSamples + 1; i++)
            {
                await SampleAsync(c, DateTime.UtcNow.AddMinutes(-30), "billing-" + i.ToString(CultureInfo.InvariantCulture), "active");
            }

            using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(
                store, null, "application", "billing-*", billing, 100, PgServer, 168, TimeProvider.System, c.Ct));

            Assert.Equal(DarlingMcpQueryTagRuleTools.MaxSamples + 1, doc.RootElement.GetProperty("identities_matched").GetInt32());
            Assert.Equal(DarlingMcpQueryTagRuleTools.MaxSamples, doc.RootElement.GetProperty("samples").GetArrayLength());
            Assert.True(doc.RootElement.GetProperty("samples_truncated").GetBoolean());
        });
    }

    /// <summary>#13504: a rule for every server is tested on the PostgreSQL servers too, in the tool and in the Viewer.</summary>
    [Fact]
    public async Task TestQueryTagRule_OnEveryServer_TestsThePostgresServers()
    {
        await WithStoreAsync(async c =>
        {
            var billing = await TagAsync(c, "billing");
            var store = new QueryTagRuleStore(c.Source);
            var viewer = new ManageQueryTagsModel(c.Source, 30, readOnly: false);
            var form = new QueryTagRuleForm(QueryTagRuleField.Application, "billing-*", billing, 100, true, null);
            await SampleAsync(c, DateTime.UtcNow.AddMinutes(-30), "billing-api", "active");

            async Task<JsonElement> TestAsync(string field, string pattern)
            {
                using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(
                    store, null, field, pattern, billing, 100, null, 168, TimeProvider.System, c.Ct));
                return doc.RootElement.Clone();
            }

            var mixed = await TestAsync("application", "billing-*");
            Assert.Equal("ok", mixed.GetProperty("status").GetString());
            Assert.Equal(0, mixed.GetProperty("keys_examined").GetInt32());
            Assert.Equal(1, mixed.GetProperty("postgres").GetProperty("would_tag_identities").GetInt32());
            Assert.Equal(PgServer, mixed.GetProperty("postgres").GetProperty("samples")[0].GetProperty("server_id").GetInt32());
            Assert.Contains("billing-api", await viewer.TestRuleAsync(form, null), StringComparison.Ordinal);

            var comment = await TestAsync("comment", "app=web");
            Assert.True(comment.GetProperty("applies_to_postgres").GetBoolean());
            Assert.Equal(1, comment.GetProperty("identities_examined").GetInt32());

            await ExecAsync(c.Store, $"DELETE FROM servers WHERE server_id = {SqlServer}", c.Ct);
            var postgresOnly = await TestAsync("application", "billing-*");
            Assert.Equal(1, postgresOnly.GetProperty("would_tag_identities").GetInt32());
            Assert.Contains("billing-api", await viewer.TestRuleAsync(form, null), StringComparison.Ordinal);
        });
    }

    /// <summary>#13504: a read of the session samples that times out is not an answer: the reply names what narrows it, and is never "ok".</summary>
    [Fact]
    public async Task TestQueryTagRule_WhenTheSessionReadTimesOut_SaysNothingWasTested()
    {
        await WithStoreAsync(async c =>
        {
            var billing = await TagAsync(c, "billing");
            var store = new QueryTagRuleStore(c.Source, commandTimeoutSeconds: 1);
            var viewer = new ManageQueryTagsModel(c.Source, 1, readOnly: false);
            await using var transaction = await c.Store.BeginTransactionAsync(c.Ct);
            await ExecAsync(c.Store, "LOCK TABLE collect.pg_session_states IN ACCESS EXCLUSIVE MODE", c.Ct);

            async Task<JsonElement> TestAsync(string field, string pattern, int? server)
            {
                using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(
                    store, null, field, pattern, billing, 100, server, 168, TimeProvider.System, c.Ct));
                return doc.RootElement.Clone();
            }

            var mixed = await TestAsync("application", "billing-*", null);
            Assert.Equal("unavailable", mixed.GetProperty("status").GetString());
            var words = mixed.GetProperty("postgres").GetProperty("message").GetString()!;

            /* #13742: the same fact in each reply, and server_id is named only when the call left it out. */
            var fact = words[..(words.IndexOf('.', StringComparison.Ordinal) + 1)];
            Assert.Contains("server_id", words, StringComparison.Ordinal);
            foreach (var (server, alone) in new[] { ((int?)PgServer, await TestAsync("application", "billing-*", PgServer)), (null, await TestAsync("comment", "app=web", null)) })
            {
                Assert.Equal("error", alone.GetProperty("status").GetString());
                var message = alone.GetProperty("message").GetString()!;
                Assert.Contains(fact, message, StringComparison.Ordinal);
                Assert.Equal(server is null, message.Contains("server_id", StringComparison.Ordinal));
            }

            foreach (var server in new int?[] { PgServer, null })
            {
                var form = new QueryTagRuleForm(QueryTagRuleField.Application, "billing-*", billing, 100, true, server);
                Assert.Contains("Not tested", await viewer.TestRuleAsync(form, null), StringComparison.Ordinal);
            }
        });
    }
}
