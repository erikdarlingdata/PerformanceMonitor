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
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// The statement-comment tags of PostgreSQL session samples (#12363, V394): the rung, the <c>comment</c> rule field and the rollup that reads
/// <c>collect.pg_session_states.comment_tags</c>, on a real store.
/// </summary>
public sealed class PgSessionCommentTagsLiveTests
{
    private const int PgServer = 7701;
    private const int SqlServer = 7702;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Ctx(NpgsqlConnection Store, NpgsqlDataSource Source, CancellationToken Ct);

    private static async Task WithStoreAsync(Func<Ctx, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the comment tag pins.");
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

    private static async Task<bool> RefusedAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        try
        {
            await ExecAsync(connection, sql, ct);
            return false;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.CheckViolation)
        {
            return true;
        }
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private const string CommentRuleInsert =
        "INSERT INTO config.query_tag_rules (tag_id, match_field, pattern, created_by) VALUES (NULL, 'comment', 'k=v', 'test')";

    /// <summary>
    /// A fresh store has both columns and accepts a <c>comment</c> rule. The rung applies twice without error, the rewind artifact puts the old CHECK back
    /// (a comment rule is refused again and the columns are gone), and a climb from that state applies the rung once and accepts the field.
    /// </summary>
    [Fact]
    public async Task TheRungAddsTheColumnsAndTheField_AppliesTwice_AndTheRewindRestoresTheOldCheck()
    {
        await WithStoreAsync(async c =>
        {
            Assert.Equal(394, PgSessionCommentTags.Version);
            Assert.Equal(2, await ScalarAsync(c.Store,
                "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'pg_session_states' AND column_name IN ('comment_tags', 'comment_maybe_cut')", c.Ct));
            await ExecAsync(c.Store, "INSERT INTO config.query_tags (name) VALUES ('t')", c.Ct);
            await ExecAsync(c.Store, CommentRuleInsert.Replace("NULL", "(SELECT min(id) FROM config.query_tags)", StringComparison.Ordinal), c.Ct);

            await ExecAsync(c.Store, PgSessionCommentTags.MigrationSql, c.Ct);
            await ExecAsync(c.Store, PgSessionCommentTags.MigrationSql, c.Ct);

            var rewind = RungRewindArtifacts.Ladder.Single(r => r.Version == 394).DropSql;
            Assert.NotNull(rewind);
            await ExecAsync(c.Store, rewind!, c.Ct);
            Assert.Equal(0, await ScalarAsync(c.Store,
                "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'pg_session_states' AND column_name IN ('comment_tags', 'comment_maybe_cut')", c.Ct));
            Assert.True(await RefusedAsync(c.Store, CommentRuleInsert.Replace("NULL", "(SELECT min(id) FROM config.query_tags)", StringComparison.Ordinal), c.Ct));

            await ExecAsync(c.Store, "DELETE FROM darling_schema_version WHERE version = 394", c.Ct);
            Assert.Equal(1, await PgMigrations.MigrateAsync(c.Store, c.Ct));
            await ExecAsync(c.Store, CommentRuleInsert.Replace("NULL", "(SELECT min(id) FROM config.query_tags)", StringComparison.Ordinal), c.Ct);
            Assert.Equal(0, await PgMigrations.MigrateAsync(c.Store, c.Ct));
        });
    }

    private static Task SampleAsync(Ctx c, DateTime at, string app, string? commentTags, bool? cut = false) =>
        ExecAsync(c.Store,
            "INSERT INTO collect.pg_session_states (collection_id, collection_time, server_id, server_name, pid, database_name, username, application_name, "
            + "client_addr, backend_type, state, comment_tags, comment_maybe_cut) VALUES ("
            + $"{CollectionIdGenerator.Next()}, '{at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}'::timestamp, {PgServer}, 'pg-one', 100, 'sales', 'svc', '{app}', "
            + $"'10.0.0.5', 'client backend', 'active', {(commentTags is null ? "NULL" : $"'{commentTags}'::jsonb")}, {(cut is null ? "NULL" : cut.Value ? "true" : "false")})", c.Ct);

    private static async Task<int> TagAsync(Ctx c, string name)
    {
        await using var command = new NpgsqlCommand("INSERT INTO config.query_tags (name) VALUES ($1) RETURNING id", c.Store);
        command.Parameters.Add(new NpgsqlParameter { Value = name });
        return Convert.ToInt32(await command.ExecuteScalarAsync(c.Ct), CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// A <c>comment</c> rule tags the session samples whose parsed tags match it: <c>key=value</c> (value ignoring case, <c>*</c> a wildcard) and
    /// <c>key</c> alone. A sample with no tags, another value and an idle session stay untagged, a sample whose text reached the cut is counted in
    /// <c>comment_maybe_cut</c>, and a SQL Server server refuses the field.
    /// </summary>
    [Fact]
    public async Task ACommentRuleTagsTheMatchingSamples_CountsTheCutOnes_AndASqlServerRefusesTheField()
    {
        await WithStoreAsync(async c =>
        {
            var end = DateTime.UtcNow.AddHours(-1);
            end = new DateTime(end.Ticks - (end.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
            var cart = await TagAsync(c, "cart");
            var any = await TagAsync(c, "has-team");
            var store = new QueryTagRuleStore(c.Source);

            using var created = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.CreateCore(store, "comment", "route=/cart*", cart, 10, true, PgServer, "test", c.Ct));
            Assert.Equal("created", created.RootElement.GetProperty("status").GetString());
            using var keyOnly = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.CreateCore(store, "comment", "team", any, 20, true, null, "test", c.Ct));
            Assert.Equal("created", keyOnly.RootElement.GetProperty("status").GetString());

            await SampleAsync(c, end.AddMinutes(-30), "web", """{"route":"/Cart/add","team":"a"}""");
            await SampleAsync(c, end.AddMinutes(-29), "web", """{"route":"/cart"}""");
            await SampleAsync(c, end.AddMinutes(-28), "web", """{"team":"b"}""");
            await SampleAsync(c, end.AddMinutes(-27), "web", """{"route":"/orders"}""");
            await SampleAsync(c, end.AddMinutes(-26), "web", null, cut: true);
            await SampleAsync(c, end.AddMinutes(-25), "web", null, cut: null);

            using var doc = JsonDocument.Parse(await DarlingMcpQueryTagRollupTools.GetResourceUseByTagCore(
                c.Source, "pg-one", 2, null, 25, end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), null, c.Ct));
            var section = doc.RootElement.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("section").GetString() == "pg_active_sessions");

            double Own(string tag) => section.GetProperty("tag_rows").EnumerateArray()
                .Single(r => r.GetProperty("tag").GetString() == tag).GetProperty("own").GetProperty("active_session_samples").GetDouble();
            Assert.Equal(2, Own("cart"));
            Assert.Equal(1, Own("has-team"));
            Assert.Equal(3, section.GetProperty("untagged").GetProperty("active_session_samples").GetDouble());
            Assert.Equal(1, section.GetProperty("comment_maybe_cut").GetInt64());

            using var dry = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(store, null, "comment", "route=/orders", cart, 100, PgServer, 168, TimeProvider.System, c.Ct));
            Assert.Equal("ok", dry.RootElement.GetProperty("status").GetString());
            Assert.Equal(1, dry.RootElement.GetProperty("identities_matched").GetInt32());

            using var refused = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.CreateCore(store, "comment", "route=/cart*", cart, 10, true, SqlServer, "test", c.Ct));
            Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
            Assert.Equal("comment_postgres_only", refused.RootElement.GetProperty("refusal").GetString());
            using var refusedDry = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(store, null, "comment", "route=/cart*", cart, 100, SqlServer, 168, TimeProvider.System, c.Ct));
            Assert.Equal("comment_postgres_only", refusedDry.RootElement.GetProperty("refusal").GetString());

            /* A rule whose server was removed can still be paused (#12968). Moving it to a SQL Server server is refused. */
            var orphan = await store.InsertRuleAsync(QueryTagRuleField.Comment, "route=/old*", 30, true, cart, 99, "test", c.Ct);
            using var paused = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.UpdateCore(store, orphan.Id, """{"enabled":false}""", c.Ct));
            Assert.Equal("updated", paused.RootElement.GetProperty("status").GetString());
            using var moved = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.UpdateCore(store, orphan.Id, $"{{\"server_id\":{SqlServer}}}", c.Ct));
            Assert.Equal("comment_postgres_only", moved.RootElement.GetProperty("refusal").GetString());

            /* The collector keeps no per-request trace key, so a rule naming one is refused on create and on a dry run, on a PostgreSQL server too. */
            using var traceCreate = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.CreateCore(store, "comment", "traceparent=00-*", cart, 10, true, PgServer, "test", c.Ct));
            Assert.Equal("invalid", traceCreate.RootElement.GetProperty("status").GetString());
            Assert.Equal("trace_key_not_kept", traceCreate.RootElement.GetProperty("refusal").GetString());
            using var traceDry = JsonDocument.Parse(await DarlingMcpQueryTagRuleTools.TestCore(store, null, "comment", "TraceState", cart, 100, PgServer, 168, TimeProvider.System, c.Ct));
            Assert.Equal("trace_key_not_kept", traceDry.RootElement.GetProperty("refusal").GetString());
        });
    }

    /// <summary>
    /// The collector bounds the statement text on the monitored server (#12363): a 10 kB statement with a leading and a trailing sqlcommenter
    /// comment still gives both tags, the head column is at most 1024 characters and the tail column at most 1024, a short statement comes back
    /// whole, a statement with no comment opener comes back NULL, and a redacted row hands over nothing. The expressions are the collector's own
    /// constants, evaluated on a real server over a stand-in for pg_stat_activity.
    /// </summary>
    [Fact]
    public async Task TheCollectorBoundsTheStatementText_AndAHugeStatementStillGivesBothTags()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the comment tag pins.");
        var ct = TestContext.Current.CancellationToken;
        await using var source = NpgsqlDataSource.Create(ConnectionString!);

        async Task<(string? Head, string? Tail)> ReturnedAsync(string query, string backendType = "client backend")
        {
            await using var command = source.CreateCommand(
                $"SELECT {PgSessionStatesCollector.QueryTextSql}, {PgSessionStatesCollector.QueryTailSql} "
                + "FROM (SELECT @backend AS backend_type, @query AS query) AS a");
            command.Parameters.AddWithValue("backend", backendType);
            command.Parameters.AddWithValue("query", query);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            return (reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1));
        }

        var huge = "/* app:billing */ SELECT " + string.Join(", ", Enumerable.Range(0, 2000).Select(i => "col" + i))
            + " FROM invoices /*controller='orders',route='%2Fcart'*/;";
        Assert.True(huge.Length > 10_000);
        var (head, tail) = await ReturnedAsync(huge);
        Assert.NotNull(head);
        Assert.NotNull(tail);
        Assert.True(head!.Length <= 1024 && tail!.Length <= 1024);
        Assert.Equal("""{"app":"billing","controller":"orders","route":"/cart"}""", PgQueryComment.TagsJson(head, tail));

        var shortText = "/* app:web */ SELECT 1";
        Assert.Equal((shortText, (string?)null), await ReturnedAsync(shortText));
        Assert.Equal((null, null), await ReturnedAsync("SELECT " + new string('x', 10_000)));
        Assert.Equal((null, null), await ReturnedAsync(huge, "autovacuum worker"));
        Assert.Equal((null, null), await ReturnedAsync("<insufficient privilege>"));
    }
}
