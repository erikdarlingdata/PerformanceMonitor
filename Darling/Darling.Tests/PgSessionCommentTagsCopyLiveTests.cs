/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// The statement-comment tags reach <c>collect.pg_session_states.comment_tags</c> (jsonb) through the binary COPY the collector runner uses (#12363):
/// a string written to a <see cref="CollectorColumnType.Json"/> column goes as <c>jsonb</c>, and a tag value that held <c>%00</c> carries no U+0000,
/// which jsonb refuses (22P05) and which would fail the whole batch.
/// </summary>
public sealed class PgSessionCommentTagsCopyLiveTests
{
    private const int PgServer = 7711;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task CommentTagsWrittenThroughTheBinaryCopy_ReadBackAsJsonb_AndAStrippedNulDoesNotFailTheBatch()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the comment tag COPY pin.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;

        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(connectionString);
            await store.OpenAsync(ct);
            await PgMigrations.MigrateAsync(store, ct);
            await using (var server = new NpgsqlCommand(
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, created_date, modified_date) "
                + $"VALUES ({PgServer}, 'pg-copy', 'pg-copy', TRUE, 'postgres', now(), now())", store))
            {
                await server.ExecuteNonQueryAsync(ct);
            }

            /* The tags come through the collector's own parser: a %00 in a key's value, a value that is only %00, and a trace key that is not kept. */
            var tags = PgQueryComment.TagsJson("SELECT 1 /* route='%2Fcart',a='%00b',n='%00',traceparent='00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01' */");
            Assert.NotNull(tags);

            var runTime = new DateTime(2026, 10, 19, 12, 0, 0, DateTimeKind.Unspecified);
            await WriteAsync(store, runTime, 100, tags, ct);
            await WriteAsync(store, runTime, 101, null, ct);

            var read = new Dictionary<string, string>(StringComparer.Ordinal);
            await using (var command = new NpgsqlCommand(
                "SELECT t.key, t.value FROM collect.pg_session_states s CROSS JOIN LATERAL jsonb_each_text(s.comment_tags) t WHERE s.pid = 100", store))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    read[reader.GetString(0)] = reader.GetString(1);
                }
            }

            Assert.Equal(new Dictionary<string, string> { ["route"] = "/cart", ["a"] = "b", ["n"] = string.Empty }, read);

            await using var nulls = new NpgsqlCommand("SELECT count(*) FROM collect.pg_session_states WHERE pid = 101 AND comment_tags IS NULL", store);
            Assert.Equal(1L, await nulls.ExecuteScalarAsync(ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>One row through the collector's own payload and the runner's writer setup (<c>UseJsonColumns</c>, then the binary import).</summary>
    private static async Task WriteAsync(NpgsqlConnection connection, DateTime runTime, int pid, string? commentTags, CancellationToken ct)
    {
        var definition = PgSessionStatesCollector.Instance;
        var row = new PgSessionStatesCollector.Row(
            BackendId: pid, Pid: pid, DatabaseName: "sales", Username: "svc", ApplicationName: "web", ClientAddr: "10.0.0.5", BackendType: "client backend",
            State: "active", WaitEventType: null, WaitEvent: null, CommandTag: null, QueryId: null, StateDurationMs: 0, XactDurationMs: 0,
            QueryDurationMs: 0, BackendDurationMs: 0, XminAge: 0, XidAge: 0, HorizonAge: 0, IsIdleInTransaction: false, IsHorizonHolder: false,
            StateIsRedacted: false, TotalSessions: 1, ActiveSessions: 1, IdleInTransactionSessions: 0, ReportableSessions: 1,
            CommentTags: commentTags, CommentMaybeCut: false);
        var context = new CollectorContext { ServerId = PgServer, ServerName = "pg-copy", CollectionTime = runTime, Deltas = null! };

        var writer = new PgCollectorRowWriter();
        writer.UseJsonColumns(definition);
        await using var importer = await connection.BeginBinaryImportAsync(PgCollectorRowWriter.CopyCommandFor(definition), ct);
        writer.Importer = importer;
        await importer.StartRowAsync(ct);
        writer.Value(CollectionIdGenerator.Next());
        writer.Value(runTime).Value(PgServer).Value("pg-copy");
        writer.BeginPayload();
        definition.WritePayload(row, writer, context);
        writer.EndPayload(definition.PayloadColumns.Count);
        await importer.CompleteAsync(ct);
    }
}
