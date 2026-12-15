/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* The statement capture of the first-call budget harness (#11777). Each fact mints its own plain scratch database, so no
   rows or relations are shared with another live class. pg_stat_statements settings are cluster-wide and its reset is
   too, so the class runs in the collection of the other classes that reset it or change cluster settings, and puts the
   two settings it changes back when it is done. */
[Collection("darling-config-env")]
public sealed class DarlingFirstCallStatementCaptureLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<T> ScalarAsync<T>(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task AKnownStatementRunBetweenResetAndRead_IsCounted_AndTheHelpersOwnStatementsAreNot()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live statement-capture tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, plainPostgres: true);
        Assert.SkipUnless((await ScalarAsync<string>(scratch.ConnectionString, "SHOW shared_preload_libraries", ct)).Contains("pg_stat_statements", StringComparison.Ordinal),
            "pg_stat_statements is not in shared_preload_libraries of this cluster, so there is nothing to capture.");

        try
        {
            var prepared = await DarlingFirstCallStatementCapture.PrepareAsync(scratch.ConnectionString, ct);
            Assert.True(prepared.Ready, prepared.Reason);

            /* Both settings take effect on a reload alone, so no restart is pending for them. */
            Assert.Equal("on", await ScalarAsync<string>(scratch.ConnectionString, "SELECT current_setting('pg_stat_statements.track_planning')", ct));
            Assert.Equal("off", await ScalarAsync<string>(scratch.ConnectionString, "SELECT current_setting('pg_stat_statements.save')", ct));
            Assert.False(await ScalarAsync<bool>(scratch.ConnectionString,
                "SELECT COALESCE(bool_or(pending_restart), false) FROM pg_settings WHERE name IN ('pg_stat_statements.track_planning', 'pg_stat_statements.save')", ct));

            await using var work = new NpgsqlConnection(scratch.ConnectionString);
            await work.OpenAsync(ct);
            await ExecAsync(work, "CREATE TABLE capture_probe (id int)", ct);

            var reset = await DarlingFirstCallStatementCapture.ResetAsync(scratch.ConnectionString, ct);
            Assert.True(reset.Ready, reset.Reason);

            for (var i = 0; i < 3; i++)
                await ExecAsync(work, "SELECT pg_sleep(0.01), count(*) FROM capture_probe WHERE id > 12345", ct);
            /* Whitespace runs and a text longer than the cut. */
            await ExecAsync(work, "SELECT\n\t\tcount(*)\n  FROM capture_probe /* " + new string('x', 500) + " */ WHERE id < 7", ct);

            var capture = await DarlingFirstCallStatementCapture.ReadAsync(scratch.ConnectionString, DarlingFirstCallStatementCapture.DefaultTop, ct);
            Assert.True(capture.Captured, capture.Reason);
            Assert.Null(capture.Reason);

            var probe = Assert.Single(capture.Top, s => s.Query.Contains("pg_sleep", StringComparison.Ordinal));
            Assert.Equal(3, probe.Calls);
            Assert.True(probe.ExecMs > 0, "the probe ran three times and slept in each, so it has execution time");

            var cut = Assert.Single(capture.Top, s => s.Query.StartsWith("SELECT count(*) FROM capture_probe", StringComparison.Ordinal));
            Assert.Equal(DarlingFirstCallStatementCapture.QueryTextMax, cut.Query.Length);
            Assert.DoesNotContain(cut.Query, c => c is '\n' or '\t' or '\r');

            /* The helper's own statements (the extension, the settings, the reload, the reset, both reads) are in no figure. */
            Assert.DoesNotContain(capture.Top, s => s.Query.Contains(DarlingFirstCallStatementCapture.Tag, StringComparison.Ordinal));
            Assert.Empty(capture.Top.Where(s => s.Query.Contains("pg_stat_statements", StringComparison.Ordinal)).Select(s => s.Query));
            Assert.NotNull(capture.Totals);
            Assert.True(capture.Top.Count < DarlingFirstCallStatementCapture.DefaultTop);
            Assert.Equal(capture.Top.Count, capture.Totals!.Statements);
            Assert.Equal(capture.Top.Sum(s => s.Calls), capture.Totals.Calls);

            var ordered = capture.Top.Select(s => s.PlanMs + s.ExecMs).ToList();
            Assert.Equal(ordered.OrderByDescending(x => x), ordered);

            /* The top N cut applies to the list and not to the totals. */
            var one = await DarlingFirstCallStatementCapture.ReadAsync(scratch.ConnectionString, 1, ct);
            Assert.Single(one.Top);
            Assert.Equal(capture.Totals.Statements, one.Totals!.Statements);
        }
        finally
        {
            await using var cleanup = new NpgsqlConnection(scratch.ConnectionString);
            await cleanup.OpenAsync(CancellationToken.None);
            await ExecAsync(cleanup, "ALTER SYSTEM RESET pg_stat_statements.track_planning", CancellationToken.None);
            await ExecAsync(cleanup, "ALTER SYSTEM RESET pg_stat_statements.save", CancellationToken.None);
            await ExecAsync(cleanup, "SELECT pg_reload_conf()", CancellationToken.None);
        }
    }

    [Fact]
    public async Task AStoreWithoutTheExtension_OrWithNoServer_AnswersNotCapturedWithAReason_AndNeverThrows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live statement-capture tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, plainPostgres: true);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await ExecAsync(connection, "DROP EXTENSION IF EXISTS pg_stat_statements", ct);
        }

        var capture = await DarlingFirstCallStatementCapture.ReadAsync(scratch.ConnectionString, DarlingFirstCallStatementCapture.DefaultTop, ct);
        Assert.False(capture.Captured);
        Assert.False(string.IsNullOrWhiteSpace(capture.Reason));
        Assert.Null(capture.Totals);
        Assert.Empty(capture.Top);
        var reset = await DarlingFirstCallStatementCapture.ResetAsync(scratch.ConnectionString, ct);
        Assert.False(reset.Ready);
        Assert.False(string.IsNullOrWhiteSpace(reset.Reason));

        /* No server at all: the connection is refused at once. */
        var nowhere = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Host = "127.0.0.1", Port = 1, Timeout = 3 }.ConnectionString;
        var refused = await DarlingFirstCallStatementCapture.ReadAsync(nowhere, 5, ct);
        Assert.False(refused.Captured);
        Assert.False(string.IsNullOrWhiteSpace(refused.Reason));
        Assert.False((await DarlingFirstCallStatementCapture.PrepareAsync(nowhere, ct)).Ready);
    }

    [Fact]
    public void TheMarkdownBlock_AndTheJsonShape_CarryTheTopStatements_OrTheReasonThereAreNone()
    {
        var capture = new DarlingFirstCallStatementCapture.Capture(true, null,
            new DarlingFirstCallStatementCapture.Totals(2, 5, 1.5, 20.25, 7, 90),
            [new DarlingFirstCallStatementCapture.StatementRow(42, 4, 1.5, 19.0, 8, 7, 80, "SELECT a | b FROM t WHERE c = 'x`y'")]);

        var markdown = DarlingFirstCallStatementCapture.RenderMarkdown("get_x", capture);
        Assert.Contains("get_x", markdown, StringComparison.Ordinal);
        Assert.Contains("2 statements, 5 calls", markdown, StringComparison.Ordinal);
        var row = Assert.Single(markdown.Split('\n'), l => l.Contains("SELECT a", StringComparison.Ordinal));
        Assert.Equal(8, row.Count(c => c == '|'));   /* the '|' inside the statement text does not add a cell */

        var json = JsonSerializer.SerializeToElement(new { statements = capture });
        var node = json.GetProperty("statements");
        Assert.True(node.GetProperty("captured").GetBoolean());
        Assert.Equal(JsonValueKind.Null, node.GetProperty("reason").ValueKind);
        Assert.Equal(5, node.GetProperty("totals").GetProperty("calls").GetInt64());
        Assert.Equal(42, node.GetProperty("top")[0].GetProperty("queryid").GetInt64());

        var missing = DarlingFirstCallStatementCapture.RenderMarkdown("get_x", DarlingFirstCallStatementCapture.Capture.NotCaptured("no extension"));
        Assert.Contains("Not captured: no extension", missing, StringComparison.Ordinal);
        Assert.False(JsonSerializer.SerializeToElement(DarlingFirstCallStatementCapture.Capture.NotCaptured("no extension")).GetProperty("captured").GetBoolean());
    }
}
