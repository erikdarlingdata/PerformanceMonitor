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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres and hands the recorder readings as values, so no server
   setting changes and nothing is shared with another live class. */
/// <summary>
/// #10087: a setting whose value and <c>pending_restart</c> did not move and whose source only flipped between the two sources that vary by connection
/// (<c>session</c> and <c>override</c>) is not a change. The recorder writes no row for it and the read leaves out the rows already stored. Every other
/// move still is a change. The readings are handed to <see cref="StoreSettingChanges.CaptureAsync(NpgsqlConnection, IReadOnlyList{StoreSettingReading}, CancellationToken)"/>
/// as values, so no server setting is changed and no pair depends on how a backend reports a source.
/// #11217: the same holds for <c>pending_restart</c> read differently by another connection with no reload between: the recorder writes a row for it only
/// when the server has loaded its configuration since the setting's last row, and the read leaves out stored rows that no reload separates.
/// #11928: the read lists a row that moves <c>pending_restart</c> alone only when the flag turns on after a reload for a setting the command line does not fix,
/// so the two rows a managed store writes at every service start never push a real change off the page. The flag of a real change is a field of its own row.
/// </summary>
public sealed class StoreSettingSourceFlipLiveTests
{
    private const string Setting = "transaction_read_only";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<(ScratchPostgres Scratch, NpgsqlDataSource Source, NpgsqlConnection Capture)> StartAsync(CancellationToken ct)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the store setting source flip live pins (each mints its own scratch database).");
        var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var capture = new NpgsqlConnection(scratch.ConnectionString);
        await capture.OpenAsync(ct);
        return (scratch, NpgsqlDataSource.Create(scratch.ConnectionString), capture);
    }

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountRowsAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var command = source.CreateCommand("SELECT count(*) FROM collect.store_setting_changes");
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static IReadOnlyList<StoreSettingReading> Reading(string value, string source, string? sourceFile, int? sourceLine, bool pendingRestart) =>
        new[] { new StoreSettingReading(Setting, value, null, source, sourceFile, sourceLine, pendingRestart) };

    private static async Task<JsonElement> ReadAsync(NpgsqlDataSource source, string? setting, CancellationToken ct, int limit = DarlingMcpStoreSettingChangesTools.DefaultLimit)
    {
        var json = await DarlingMcpStoreSettingChangesTools.GetStoreSettingChanges(source, 7, setting, limit, ct);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    /* Each row: the first reading (value, source, file, pending_restart), the second reading, the change rows the second capture writes, the state rows it
       refreshes, and the fields the row names as changed (empty for no row). A source file comes with a line, and the lines differ between the two readings. */
    [Theory]
    // A flip between the connection-varying sources, either way, with the value and pending_restart unchanged: no row, and a quiet minute writes nothing.
    [InlineData("off", "session", null, false, "off", "override", null, false, 0, 0, "")]
    [InlineData("off", "override", null, false, "off", "session", null, false, 0, 0, "")]
    [InlineData("off", "session", null, false, "off", "session", null, false, 0, 0, "")]
    // A value change on the same source, and on a flipped source.
    [InlineData("off", "session", null, false, "on", "session", null, false, 1, 1, "value")]
    [InlineData("off", "session", null, false, "on", "override", null, false, 1, 1, "value,source")]
    // The source moves to or from a source that does not vary by connection.
    [InlineData("off", "default", null, false, "off", "configuration file", "/pg/postgresql.auto.conf", false, 1, 1, "source")]
    [InlineData("off", "session", null, false, "off", "default", null, false, 1, 1, "source")]
    [InlineData("off", "default", null, false, "off", "override", null, false, 1, 1, "source")]
    [InlineData("off", "configuration file", "/pg/postgresql.conf", false, "off", "command line", null, false, 1, 1, "source")]
    // A changed source file: with the value, with the source, and alone (the move of a file or line alone refreshes the state and writes no row).
    [InlineData("off", "configuration file", "/pg/postgresql.conf", false, "on", "configuration file", "/pg/postgresql.auto.conf", false, 1, 1, "value")]
    [InlineData("off", "command line", null, false, "off", "configuration file", "/pg/postgresql.auto.conf", false, 1, 1, "source")]
    [InlineData("off", "configuration file", "/pg/postgresql.conf", false, "off", "configuration file", "/pg/postgresql.auto.conf", false, 0, 1, "")]
    // A pending_restart toggle on its own, in both directions, and with a source flip beside it. The server has not reloaded since the setting was
    // first tracked, so the flag only reads differently on another connection (#11217): no row. With a value or a source that is a change beside it, the row
    // is written and names every field that moved.
    [InlineData("off", "session", null, false, "off", "session", null, true, 0, 0, "")]
    [InlineData("off", "session", null, true, "off", "session", null, false, 0, 0, "")]
    [InlineData("off", "session", null, false, "off", "override", null, true, 0, 0, "")]
    [InlineData("off", "configuration file", "/pg/postgresql.conf", false, "off", "configuration file", "/pg/postgresql.conf", true, 0, 1, "")]
    [InlineData("off", "session", null, false, "on", "session", null, true, 1, 1, "value,pending_restart")]
    [InlineData("off", "default", null, false, "off", "configuration file", "/pg/postgresql.auto.conf", true, 1, 1, "source,pending_restart")]
    public async Task TheRecorder_WritesARow_OnlyForAMoveThatIsNotASourceFlipBetweenSessionAndOverride(
        string oldValue, string oldSource, string? oldFile, bool oldPendingRestart,
        string newValue, string newSource, string? newFile, bool newPendingRestart,
        int expectedRows, int expectedRefreshed, string expectedChanged)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, capture) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        await using var ___ = capture;
        var ok = false;
        try
        {
            var baseline = await StoreSettingChanges.CaptureAsync(capture, Reading(oldValue, oldSource, oldFile, oldFile is null ? null : 3, oldPendingRestart), ct);
            Assert.True(baseline.IsBaseline);

            var second = await StoreSettingChanges.CaptureAsync(capture, Reading(newValue, newSource, newFile, newFile is null ? null : 5, newPendingRestart), ct);
            Assert.Equal(expectedRows, second.Changes);
            Assert.Equal(expectedRefreshed, second.Stored);
            Assert.Equal(expectedRows, (int)await CountRowsAsync(source, ct));

            if (expectedRows == 1)
            {
                var read = await ReadAsync(source, Setting, ct);
                var row = Assert.Single(read.GetProperty("changes").EnumerateArray().ToArray());
                Assert.Equal(oldValue, row.GetProperty("old_value").GetString());
                Assert.Equal(newValue, row.GetProperty("new_value").GetString());
                Assert.Equal(oldSource, row.GetProperty("old_source").GetString());
                Assert.Equal(newSource, row.GetProperty("new_source").GetString());
                Assert.Equal(expectedChanged, string.Join(",", row.GetProperty("changed").EnumerateArray().Select(e => e.GetString())));
            }

            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ARunOfSourceFlips_WritesNoRows_AndAFlipThenARealChangeIsOneRowWithTheFirstSourceSeen()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, capture) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        await using var ___ = capture;
        var ok = false;
        try
        {
            await StoreSettingChanges.CaptureAsync(capture, Reading("off", "session", null, null, false), ct);
            for (var minute = 0; minute < 20; minute++)
            {
                var flip = await StoreSettingChanges.CaptureAsync(capture, Reading("off", minute % 2 == 0 ? "override" : "session", null, null, false), ct);
                Assert.Equal(0, flip.Changes);
                Assert.Equal(0, flip.Stored);
            }

            Assert.Equal(0L, await CountRowsAsync(source, ct));

            var real = await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.auto.conf", 1, false), ct);
            Assert.Equal(1, real.Changes);
            var row = Assert.Single((await ReadAsync(source, Setting, ct)).GetProperty("changes").EnumerateArray().ToArray());
            Assert.Equal("session", row.GetProperty("old_source").GetString());
            Assert.Equal("configuration file", row.GetProperty("new_source").GetString());
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheRead_ReturnsTheThreeRealChanges_InsideTheDefaultLimit_BehindAThousandStoredSourceFlips()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, capture) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        await using var ___ = capture;
        var ok = false;
        try
        {
            /* The baseline gives the read a state to report, so it answers with rows and not with "no baseline yet". */
            await StoreSettingChanges.CaptureAsync(capture, Reading("off", "session", null, null, false), ct);

            /* Three real changes, the oldest rows of the window: a value change, a default to configuration file source change, and a value change
               that leaves a restart pending (#11928: the flag alone would not be listed, the flag beside a value change is). */
            await ExecAsync(source, @"
INSERT INTO collect.store_setting_changes
    (seen_at, setting_name, old_value, new_value, old_source, new_source, old_sourcefile, new_sourcefile, old_sourceline, new_sourceline, old_pending_restart, new_pending_restart)
VALUES
    (timezone('UTC', now()) - interval '51 hours', 'real_value', '4096', '8192', 'configuration file', 'configuration file', '/pg/postgresql.conf', '/pg/postgresql.auto.conf', 3, 1, false, false),
    (timezone('UTC', now()) - interval '50 hours', 'real_source', 'off', 'off', 'default', 'configuration file', NULL, '/pg/postgresql.auto.conf', NULL, 2, false, false),
    (timezone('UTC', now()) - interval '49 hours', 'real_restart', 'on', 'off', 'configuration file', 'configuration file', '/pg/postgresql.conf', '/pg/postgresql.conf', 4, 4, false, true)", ct);

            /* A thousand flips of one setting between session and override, each newer than the real changes: one a minute for the last 1,000 minutes. */
            await ExecAsync(source, @"
INSERT INTO collect.store_setting_changes
    (seen_at, setting_name, old_value, new_value, old_source, new_source, old_pending_restart, new_pending_restart)
SELECT timezone('UTC', now()) - make_interval(mins => g),
       'transaction_read_only', 'off', 'off',
       CASE WHEN g % 2 = 0 THEN 'session' ELSE 'override' END,
       CASE WHEN g % 2 = 0 THEN 'override' ELSE 'session' END,
       false, false
FROM generate_series(1, 1000) AS g", ct);
            Assert.Equal(1003L, await CountRowsAsync(source, ct));

            var read = await ReadAsync(source, null, ct);
            Assert.Equal(3, read.GetProperty("changes_returned").GetInt32());
            Assert.False(read.GetProperty("truncated").GetBoolean());
            var rows = read.GetProperty("changes").EnumerateArray().ToArray();
            Assert.Equal(new[] { "real_restart", "real_source", "real_value" }, rows.Select(r => r.GetProperty("setting_name").GetString()).ToArray());
            Assert.Equal("value", string.Join(",", rows[2].GetProperty("changed").EnumerateArray().Select(e => e.GetString())));
            Assert.Equal("source", string.Join(",", rows[1].GetProperty("changed").EnumerateArray().Select(e => e.GetString())));
            Assert.Equal("value,pending_restart", string.Join(",", rows[0].GetProperty("changed").EnumerateArray().Select(e => e.GetString())));

            /* The flipping setting alone has nothing left to list, and the limit is never spent on it. */
            var flipsOnly = await ReadAsync(source, "transaction_read_only", ct);
            Assert.Equal("empty", flipsOnly.GetProperty("status").GetString());

            var onePage = await ReadAsync(source, null, ct, limit: 2);
            Assert.True(onePage.GetProperty("truncated").GetBoolean());
            Assert.Equal(2, onePage.GetProperty("changes_returned").GetInt32());
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The server's last reload, as far as the recorder can tell, is any time after the setting's first tracking: the state's clock moves back past it.</summary>
    private static Task SimulateAReloadAsync(NpgsqlDataSource source, CancellationToken ct) =>
        ExecAsync(source, "UPDATE collect.store_setting_state SET tracked_since = timestamp '2000-01-01'", ct);

    private static string Changed(JsonElement row) => string.Join(",", row.GetProperty("changed").EnumerateArray().Select(e => e.GetString()));

    [Fact]
    public async Task ARunOfPendingRestartFlips_WithNoReload_WritesNoRows_AndTheStateKeepsItsFlag()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, capture) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        await using var ___ = capture;
        var ok = false;
        try
        {
            await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, false), ct);
            for (var minute = 0; minute < 20; minute++)
            {
                var flip = await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, minute % 2 == 0), ct);
                Assert.Equal(0, flip.Changes);
                Assert.Equal(0, flip.Stored);
            }

            Assert.Equal(0L, await CountRowsAsync(source, ct));
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AReloadWithPendingRestartTrue_WritesOneRow_AndLaterFlipsAtThatLoadTimeWriteNone_UntilTheNextReload()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, capture) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        await using var ___ = capture;
        var ok = false;
        try
        {
            await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, false), ct);
            await SimulateAReloadAsync(source, ct);

            var reload = await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, true), ct);
            Assert.Equal(1, reload.Changes);
            Assert.Equal(1L, await CountRowsAsync(source, ct));

            /* The same reload, read through other connections: the flag reads false and true again, and none of it is a row. */
            foreach (var pending in new[] { false, true, false, false, true })
            {
                var flip = await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, pending), ct);
                Assert.Equal(0, flip.Changes);
            }

            Assert.Equal(1L, await CountRowsAsync(source, ct));
            var row = Assert.Single((await ReadAsync(source, Setting, ct)).GetProperty("changes").EnumerateArray().ToArray());
            Assert.Equal("pending_restart", Changed(row));
            Assert.False(row.GetProperty("old_pending_restart").GetBoolean());
            Assert.True(row.GetProperty("new_pending_restart").GetBoolean());
            Assert.NotEqual(JsonValueKind.Null, row.GetProperty("conf_load_time").ValueKind);

            /* A second reload, after that row (moved back inside the retention, which the capture that wrote a row prunes): the flag read differently from the state's (true), so it is recorded once more. */
            await ExecAsync(source, "UPDATE collect.store_setting_changes SET seen_at = timezone('UTC', now()) - interval '399 days'", ct);
            var second = await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, false), ct);
            Assert.Equal(1, second.Changes);
            Assert.Equal(0, (await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, true), ct)).Changes);
            Assert.Equal(2L, await CountRowsAsync(source, ct));

            /* #11928: the second row clears the flag, which is not a change to the setting, and the row that turned it on is 399 days old, outside the
               default week, so the read has nothing to list. */
            Assert.Equal("empty", (await ReadAsync(source, Setting, ct)).GetProperty("status").GetString());
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AValueChange_WithTheLoadTimeUnchanged_StillWritesItsRow_WithEveryFieldThatMoved()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, capture) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        await using var ___ = capture;
        var ok = false;
        try
        {
            await StoreSettingChanges.CaptureAsync(capture, Reading("4096", "configuration file", "/pg/postgresql.conf", 3, false), ct);

            var change = await StoreSettingChanges.CaptureAsync(capture, Reading("8192", "configuration file", "/pg/postgresql.conf", 3, true), ct);
            Assert.Equal(1, change.Changes);

            /* The state took the new flag with the value, so the flag reading back as it was is a flip of the flag alone and writes nothing. */
            var back = await StoreSettingChanges.CaptureAsync(capture, Reading("8192", "configuration file", "/pg/postgresql.conf", 3, false), ct);
            Assert.Equal(0, back.Changes);

            var row = Assert.Single((await ReadAsync(source, Setting, ct)).GetProperty("changes").EnumerateArray().ToArray());
            Assert.Equal("value,pending_restart", Changed(row));
            Assert.Equal("4096", row.GetProperty("old_value").GetString());
            Assert.Equal("8192", row.GetProperty("new_value").GetString());
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheRead_ReturnsTheRealChangeAsTheNewestRow_BehindFiveStoredPendingRestartFlipsWithNoReload()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, capture) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        await using var ___ = capture;
        var ok = false;
        try
        {
            await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, false), ct);

            /* One real value change three days ago, loaded at a reload an hour before it. Five flips of the flag after it, a minute apart, each stamped with
               that same load time. */
            await ExecAsync(source, @"
INSERT INTO collect.store_setting_changes
    (seen_at, conf_load_time, setting_name, old_value, new_value, old_source, new_source, old_pending_restart, new_pending_restart)
VALUES
    (timezone('UTC', now()) - interval '3 days', timezone('UTC', now()) - interval '3 days 1 hour', 'work_mem', '4096', '8192', 'configuration file', 'configuration file', false, false)", ct);
            await ExecAsync(source, @"
INSERT INTO collect.store_setting_changes
    (seen_at, conf_load_time, setting_name, old_value, new_value, old_source, new_source, old_pending_restart, new_pending_restart)
SELECT timezone('UTC', now()) - interval '2 days' + make_interval(mins => g),
       timezone('UTC', now()) - interval '3 days 1 hour', 'work_mem', '8192', '8192', 'configuration file', 'configuration file',
       g % 2 = 0, g % 2 = 1
FROM generate_series(1, 5) AS g", ct);

            var read = await ReadAsync(source, null, ct, limit: 1);
            Assert.Equal(1, read.GetProperty("changes_returned").GetInt32());
            Assert.False(read.GetProperty("truncated").GetBoolean());
            var row = Assert.Single(read.GetProperty("changes").EnumerateArray().ToArray());
            Assert.Equal("value", Changed(row));
            Assert.Equal("8192", row.GetProperty("new_value").GetString());

            /* A flag move after a reload (the load time is later than the row before it) is still listed. */
            await ExecAsync(source, @"
INSERT INTO collect.store_setting_changes
    (seen_at, conf_load_time, setting_name, old_value, new_value, old_source, new_source, old_pending_restart, new_pending_restart)
VALUES
    (timezone('UTC', now()) - interval '1 day', timezone('UTC', now()) - interval '1 day 1 minute', 'work_mem', '8192', '8192', 'configuration file', 'configuration file', false, true)", ct);
            var after = await ReadAsync(source, "work_mem", ct);
            var rows = after.GetProperty("changes").EnumerateArray().ToArray();
            Assert.Equal(new[] { "pending_restart", "value" }, rows.Select(Changed).ToArray());
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }
    /// <summary>
    /// #11928: a managed store writes two rows for a setting the command line fixes at every service start, the flag on after the start and off after the
    /// next reload, with the value and source unchanged. Neither is listed, and the real change stored before them is the only row. A flag that turns on after a
    /// reload for a setting the command line does not fix is still listed, and its clearing is not.
    /// </summary>
    [Fact]
    public async Task TheRead_ListsNoPendingRestartFlipsOfACommandLineSetting_OrTheirClearing_AndTheRealChangeIsTheOnlyRow()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, capture) = await StartAsync(ct);
        await using var _ = scratch;
        await using var __ = source;
        await using var ___ = capture;
        var ok = false;
        try
        {
            await StoreSettingChanges.CaptureAsync(capture, Reading("off", "configuration file", "/pg/postgresql.conf", 3, false), ct);

            await ExecAsync(source, @"
INSERT INTO collect.store_setting_changes
    (seen_at, conf_load_time, setting_name, old_value, new_value, old_source, new_source, old_pending_restart, new_pending_restart)
VALUES
    (timezone('UTC', now()) - interval '5 days', timezone('UTC', now()) - interval '5 days 1 hour', 'work_mem', '4096', '8192', 'configuration file', 'configuration file', false, false),
    (timezone('UTC', now()) - interval '4 days', timezone('UTC', now()) - interval '4 days 1 minute', 'listen_addresses', '*', '*', 'command line', 'command line', false, true),
    (timezone('UTC', now()) - interval '3 days', timezone('UTC', now()) - interval '3 days 1 minute', 'listen_addresses', '*', '*', 'command line', 'command line', true, false),
    (timezone('UTC', now()) - interval '2 days', timezone('UTC', now()) - interval '2 days 1 minute', 'shared_buffers', '16384', '16384', 'configuration file', 'configuration file', false, true),
    (timezone('UTC', now()) - interval '1 day', timezone('UTC', now()) - interval '1 day 1 minute', 'shared_buffers', '16384', '16384', 'configuration file', 'configuration file', true, false)", ct);

            var read = await ReadAsync(source, null, ct);
            var rows = read.GetProperty("changes").EnumerateArray().ToArray();
            Assert.Equal(new[] { "shared_buffers", "work_mem" }, rows.Select(r => r.GetProperty("setting_name").GetString()).ToArray());
            Assert.Equal(new[] { "pending_restart", "value" }, rows.Select(Changed).ToArray());
            Assert.Equal("empty", (await ReadAsync(source, "listen_addresses", ct)).GetProperty("status").GetString());
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, ok, static (_, _) => Task.CompletedTask);
        }
    }
}
