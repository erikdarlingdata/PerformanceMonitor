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
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>
/// The log tail statements over a log file the test writes. Stand-ins for the server's file and setting functions take the place
/// of the <c>pg_catalog</c> ones, so the statements run on a server that keeps no log file of its own.
/// </summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgLogTailStatementsRowsLiveTests
{
    private const string PlanBody = " ms  plan:\n\t{\n\t  \"Plan\": { \"Node Type\": \"Result\" }\n\t}\n";
    private const string DeadlockBody =
        "2026-08-26 22:25:24.100 UTC [1549] DETAIL:  Process 1549 waits for ShareLock on transaction 809; blocked by process 1556.\n"
        + "\tProcess 1556 waits for ShareLock on transaction 808; blocked by process 1549.\n"
        + "2026-08-26 22:25:24.100 UTC [1549] HINT:  See server log for query details.\n";

    /// <summary>The byte route looks for the marker before it reads the log as text: each spelling of it has to be found (#4058).</summary>
    [Theory]
    [InlineData("")]
    [InlineData("00000: ")]
    public async Task APlanInTheLog_IsFoundOnTheByteRoute(string sqlState)
    {
        var rows = await ReadAsync(
            PgPlanCaptureCollector.Instance,
            $"2026-08-25 14:50:11.111 UTC [81] 5103 LOG:  {sqlState}duration: 11.877{PlanBody}",
            "%m [%p] %Q ", binary: true);

        var row = Assert.Single(rows, r => r[0] is long);
        Assert.Equal(5103L, row[0]);
        Assert.Equal(11.877, row[1]);
    }

    [Theory]
    [InlineData("")]
    [InlineData("40P01: ")]
    public async Task ADeadlockInTheLog_IsFoundOnTheByteRoute(string sqlState)
    {
        var rows = await ReadAsync(
            PgDeadlocksCollector.Instance,
            $"2026-08-26 22:25:24.100 UTC [1549] ERROR:  {sqlState}deadlock detected\n{DeadlockBody}",
            "%m [%p] ", binary: true);

        Assert.Single(rows, r => r[0] is string text && text.Contains("waits for ShareLock", StringComparison.Ordinal));
    }

    /// <summary>The events read carries the target's own line prefix beside the log text (#4501).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheEventsRead_CarriesTheTargetsLinePrefix(bool binary)
    {
        var rows = await ReadAsync(
            PgLogEventsCollector.Instance, "2026-08-26 22:25:24.100 UTC [4102] LOG:  checkpoint starting: time\n", "%m [%p] %a ", binary);

        var row = Assert.Single(rows, r => r[1] is string);
        Assert.Equal("UTC", row[1]);
        Assert.Equal("%m [%p] %a ", row[2]);
    }

    private static async Task<List<object[]>> ReadAsync<TRow>(ICollectorDefinition<TRow> collector, string log, string linePrefix, bool binary)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await SeedAsync(connection, log, linePrefix, ct);

        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = LiveClock.Now(),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, PostgresVersionNum = 170000 },
            PgReadBinaryFileGranted = binary,
            LogHashKey = TestLogHashKeys.Fixed,
            PgCurrentLogFileGranted = true,
        };
        var query = collector.BuildQuery(context);
        var text = query.Text;
        foreach (var function in new[] { "pg_ls_logdir", "pg_current_logfile", "pg_read_binary_file", "pg_read_file", "current_setting" })
        {
            text = text.Replace($"pg_catalog.{function}(", $"pm_log.{function}(", StringComparison.Ordinal);
        }

        await using var command = LiveTailQuery.Command(new CollectorQuery(text, query.Parameters), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<object[]>();
        while (await reader.ReadAsync(ct))
        {
            var row = new object[reader.FieldCount];
            reader.GetValues(row);
            rows.Add(row);
        }

        return rows;
    }

    private static async Task SeedAsync(NpgsqlConnection connection, string log, string linePrefix, CancellationToken ct)
    {
        await ExecuteAsync(connection, """
            CREATE SCHEMA pm_log;
            CREATE TABLE pm_log.target (body text, line_prefix text);
            CREATE FUNCTION pm_log.pg_ls_logdir() RETURNS TABLE (name text, size bigint, modification timestamptz)
                LANGUAGE sql AS $$ SELECT 'postgresql.log', octet_length(body)::bigint, now() FROM pm_log.target $$;
            CREATE FUNCTION pm_log.pg_current_logfile(format text) RETURNS text LANGUAGE sql AS $$ SELECT 'log/postgresql.log' $$;
            CREATE FUNCTION pm_log.pg_read_binary_file(file text, start_at bigint, bytes bigint) RETURNS bytea
                LANGUAGE sql AS $$ SELECT substring(convert_to(body, 'UTF8') FROM start_at::int + 1 FOR bytes::int) FROM pm_log.target $$;
            CREATE FUNCTION pm_log.pg_read_file(file text, start_at bigint, bytes bigint) RETURNS text
                LANGUAGE sql AS $$ SELECT convert_from(pm_log.pg_read_binary_file(file, start_at, bytes), 'UTF8') $$;
            CREATE FUNCTION pm_log.current_setting(setting text, missing_ok boolean DEFAULT false) RETURNS text
                LANGUAGE sql AS $$
                    SELECT CASE setting
                               WHEN 'logging_collector' THEN 'on'
                               WHEN 'log_destination' THEN 'stderr'
                               WHEN 'log_directory' THEN 'log'
                               WHEN 'log_timezone' THEN 'UTC'
                               WHEN 'log_line_prefix' THEN line_prefix
                               ELSE pg_catalog.current_setting(setting, missing_ok)
                           END
                    FROM pm_log.target $$;
            """, ct);
        await using var insert = new NpgsqlCommand("INSERT INTO pm_log.target VALUES ($1, $2)", connection);
        insert.Parameters.AddWithValue(log);
        insert.Parameters.AddWithValue(linePrefix);
        await insert.ExecuteNonQueryAsync(ct);
    }
}
