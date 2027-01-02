/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>Each client-timeout window statement, run alone: only the named server's rows, from the bound floor on, of its own kind.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class AttentionWindowStatementsRowsLiveTests
{
    [Fact]
    public async Task EachStatement_ReadsOneServerFromTheFloorOn_AndOnlyItsOwnCollectorStatusAndKind()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* Far from today: a statement that reads the store's clock returns nothing. */
        var floor = new DateTime(2020, 3, 10, 6, 0, 0, DateTimeKind.Unspecified);

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
VALUES (1, 1, 's', 'attention', $1, 5, 'SUCCESS'),
       (2, 1, 's', 'attention', $1 - INTERVAL '1 second', 5, 'SUCCESS'),
       (3, 1, 's', 'attention', $1 + INTERVAL '1 minute', 5, 'SESSION_MISSING'),
       (4, 1, 's', 'wait_stats', $1 + INTERVAL '2 minutes', 5, 'SUCCESS'),
       (5, 2, 's', 'attention', $1 + INTERVAL '3 minutes', 5, 'SUCCESS')", floor);

        /* Every row carries every column, so only the predicates can leave one out. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO attention_events (attention_event_id, collection_time, server_id, server_name, event_kind, attention_count,
                              database_name, client_app_name, statement_fingerprint, statement_text, interrupt_duration_us)
VALUES (1, $1, 1, 's', 'sample', 100, 'kept', 'kept', 'kept', 'kept', 5000000),
       (2, $1, 1, 's', 'count', 7, 'count-row', 'count-row', 'kept', 'count-row', 5000000),
       (3, $1 - INTERVAL '1 second', 1, 's', 'count', 1000, 'early', 'early', 'kept', 'early', 5000000),
       (4, $1 - INTERVAL '1 second', 1, 's', 'sample', 1000, 'early', 'early', 'kept', 'early', 5000000),
       (5, $1 + INTERVAL '1 minute', 2, 's', 'count', 1000, 'other', 'other', 'kept', 'other', 5000000),
       (6, $1 + INTERVAL '1 minute', 2, 's', 'sample', 1000, 'other', 'other', 'kept', 'other', 5000000)", floor);

        var at = floor.ToString("s");
        Assert.Equal([at], await RowsAsync(AttentionWindowSql.Runs("collection_log"), 1));
        Assert.Equal([at + "|7"], await RowsAsync(AttentionWindowSql.Counts("attention_events"), 2));
        Assert.Equal([at + "|kept|kept|1"], await RowsAsync(AttentionWindowSql.SampleGroups("attention_events"), 4));
        Assert.Equal(["kept|1|kept"], await RowsAsync(AttentionWindowSql.TopStatements("attention_events"), 3));
        Assert.Equal(["kept|1"], await RowsAsync(AttentionWindowSql.TopBy("attention_events", "database_name"), 2));

        async Task<List<string>> RowsAsync(string sql, int columns)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            command.Parameters.AddWithValue(1);
            command.Parameters.AddWithValue(floor);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = new List<string>();
            while (await reader.ReadAsync(ct))
            {
                var cells = new string[columns];
                for (var i = 0; i < columns; i++)
                {
                    cells[i] = reader.GetValue(i) is DateTime time ? time.ToString("s") : reader.GetValue(i).ToString()!;
                }

                rows.Add(string.Join("|", cells));
            }

            return rows;
        }
    }
}
