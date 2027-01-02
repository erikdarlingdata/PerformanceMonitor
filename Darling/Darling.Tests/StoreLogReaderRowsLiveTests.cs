/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database. */
/// <summary>The store log reads: what each window counts, the quiet hours included.</summary>
public sealed class StoreLogReaderRowsLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheWindow_CountsCapturesOnce_FillsQuietHours_AndReturnsOnlyRowsWithText()
    {
        await OnAStoreAsync(async (store, connectionString, ct) =>
        {
            var start = new DateTime(2026, 3, 1, 10, 0, 0, DateTimeKind.Unspecified);
            var end = start.AddHours(3);
            var loud = StoreLogClassifier.ClassNames[0];
            var late = StoreLogClassifier.UnclassifiedClass;

            /* The writer's session is nine hours ahead: a column that holds a time zone would move every row. */
            await ExecAsync(store, "SET TIME ZONE 'Asia/Tokyo'", ct);
            await ExecAsync(store, "INSERT INTO config.store_log_read_marker (log_file, byte_offset, last_size, updated_at) VALUES ('a.log', 1, 1, '2026-03-01 10:30')", ct);

            /* 10:30 read two files. The rows at 10:00 and 13:01 are outside the window, the one at 13:00 is its end. */
            await ExecAsync(store, """
                INSERT INTO collect.store_log_captures (capture_time, log_file, bytes_read, bytes_pending, lines_read, entries_read, offset_reset, groups_dropped) VALUES
                ('2026-03-01 10:00', 'a.log', 1000, 0, 1, 1, false, 0),
                ('2026-03-01 10:30', 'a.log', 10, 7, 1, 1, false, 0),
                ('2026-03-01 10:30', 'b.log', 20, 7, 1, 1, true, 0),
                ('2026-03-01 11:30', 'a.log', 30, 7, 1, 1, false, 0),
                ('2026-03-01 13:00', 'a.log', 40, 5, 1, 1, false, 0),
                ('2026-03-01 13:01', 'a.log', 1000, 9, 1, 1, false, 0);
                """, ct);
            await ExecAsync(store, $"""
                INSERT INTO collect.store_log_events (capture_time, event_class, severity, occurrences, message_text, sample_line) VALUES
                ('2026-03-01 10:00', '{loud}', 'ERROR', 100, 'too early', 's'),
                ('2026-03-01 10:30', '{loud}', 'ERROR', 6, NULL, NULL),
                ('2026-03-01 13:00', '{late}', 'ERROR', 2, 'division by zero', '2026-03-01 13:00:00.000 UTC [123] ERROR:  division by zero'),
                ('2026-03-01 13:01', '{loud}', 'ERROR', 100, 'too late', 's');
                """, ct);

            await using var postgres = NpgsqlDataSource.Create(connectionString);
            var captures = await DarlingStoreLogReader.GetCaptureSummaryAsync(postgres, start, end, 3, ct);
            Assert.Equal(3, captures.Captures);
            Assert.Equal(4, captures.FileReads);
            Assert.Equal(3, captures.CaptureHours);
            Assert.Equal(100, captures.BytesRead);
            Assert.Equal(5, captures.BytesPending);

            /* Six in one of three captured hours: the median hour is a quiet one. */
            var census = await DarlingStoreLogReader.GetClassCensusAsync(postgres, start, end, ct);
            Assert.Equal(2, census.Count);
            var loudRow = Assert.Single(census, c => c.EventClass == loud);
            Assert.Equal(6, loudRow.OccurrencesWindow);
            Assert.Equal(0, loudRow.OccurrencesLastHour);
            Assert.Equal(0d, loudRow.PerHourMedian);
            Assert.Equal(6, loudRow.PerHourMax);
            Assert.Equal(3, loudRow.HoursInWindow);
            Assert.Equal(2, Assert.Single(census, c => c.EventClass == late).OccurrencesLastHour);

            var (retained, _, total) = await DarlingStoreLogReader.GetRetainedEventsAsync(postgres, start, end, 10, 0, null, cancellationToken: ct);
            Assert.Equal("division by zero", Assert.Single(retained).MessageText);
            Assert.Equal(1, total);

            await using var marker = postgres.CreateCommand("SELECT updated_at::text FROM config.store_log_read_marker");
            Assert.Equal("2026-03-01 10:30:00", await marker.ExecuteScalarAsync(ct));
        });
    }

    private static async Task OnAStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);

        var bodySucceeded = false;
        try
        {
            await body(store, scratch.ConnectionString, ct);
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
}
