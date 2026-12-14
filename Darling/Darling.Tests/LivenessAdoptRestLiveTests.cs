/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #10049: a cycle of the retention pass's adopt step that reaches the end of a table's keys with no row adopted in any of
/// its passes rests for <see cref="LivenessAdoptState.DefaultRest"/> before the next cycle, and a cycle that adopted a row
/// starts the next one at once. These run whole retention passes against a migrated store. The wall clock is the test's, a
/// value it advances by days, and a counting slice clock shows that a resting pass runs no slice: a slice reads that clock
/// twice and a resting pass reads it never. Nothing here waits.
/// </summary>
public sealed class LivenessAdoptRestLiveTests
{
    private const string Skip =
        "Set DARLING_TEST_PG to a Postgres connection string to run the live liveness adopt rest tests (each mints its own scratch database).";

    private const string DimTable = PayloadDimensions.QueryPlanDimTable;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string SeenTable => PayloadDimensionSeen.TableName(DimTable);

    [Fact]
    public async Task ACycleThatEndsWithNothingAdopted_Rests_RunsNoSliceUntilTheRestIsOver_ThenStartsAtTheFirstKey()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await InsertRowsAsync(connection, first: 1, last: 12, ct);
        var keys = await KeysAsync(connection, ct);
        await using var postgres = DataSource(scratch);
        var wall = new WallClock();
        var slices = new SliceClock();
        var state = NewState(wall, slices, slicesPerPass: 1, keepsCursorInStore: false);

        /* Five keys a slice and one slice a pass: the cycle is three passes, and no row in it needs adopting. */
        await PassAsync(postgres, state, ct);
        Assert.Equal(Hex(keys[4]), Hex((byte[])Assert.Single(state.CursorOf(SeenTable)!)));
        Assert.Null(state.RestEndsUtc(SeenTable));
        await PassAsync(postgres, state, ct);
        Assert.Equal(Hex(keys[9]), Hex((byte[])Assert.Single(state.CursorOf(SeenTable)!)));
        var last = await PassAsync(postgres, state, ct);
        Assert.Null(state.CursorOf(SeenTable));
        Assert.Equal(wall.Now + LivenessAdoptState.DefaultRest, state.RestEndsUtc(SeenTable));
        Assert.Contains(last.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal) && line.Contains("rests until", StringComparison.Ordinal));

        /* A row written with the trigger off during the rest, and passes from the first day to the last second of the rest:
           none reads the slice clock, none moves the cursor, and each logs one Debug line for the table and nothing above it. */
        await InsertRowsAsync(connection, first: 13, last: 13, ct, triggerOff: true);
        var readsAtRest = slices.Reads;
        foreach (var elapsed in new[] { TimeSpan.FromDays(1), LivenessAdoptState.DefaultRest - TimeSpan.FromSeconds(1) })
        {
            wall.Set(wall.Start + elapsed);
            var log = await PassAsync(postgres, state, ct);
            Assert.Equal(readsAtRest, slices.Reads);
            Assert.Null(state.CursorOf(SeenTable));
            Assert.Single(log.Lines, line => line.StartsWith("Debug:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal));
            Assert.DoesNotContain(log.Lines, line => !line.StartsWith("Debug:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal));
            Assert.Single(await MissingAsync(connection, ct));
        }

        /* The rest is over at its end: the pass starts the next cycle at the first key of the table as it is now. */
        wall.Set(wall.Start + LivenessAdoptState.DefaultRest);
        var keysNow = await KeysAsync(connection, ct);
        Assert.Equal(13, keysNow.Count);
        var started = await PassAsync(postgres, state, ct);
        Assert.True(slices.Reads > readsAtRest, started.Joined);
        Assert.Equal(Hex(keysNow[4]), Hex((byte[])Assert.Single(state.CursorOf(SeenTable)!)));
        Assert.Null(state.RestEndsUtc(SeenTable));
        Assert.Contains(started.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal) && line.Contains("read 5 key(s)", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ACycleThatAdoptedARow_StartsTheNextCycleAtTheNextPass()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);

        /* Nine rows the trigger stamps and three it does not. */
        await InsertRowsAsync(connection, first: 1, last: 9, ct);
        await InsertRowsAsync(connection, first: 10, last: 12, ct, triggerOff: true);
        Assert.Equal(3, (await MissingAsync(connection, ct)).Count);
        await using var postgres = DataSource(scratch);
        var wall = new WallClock();
        var state = NewState(wall, new SliceClock(), slicesPerPass: 3, keepsCursorInStore: false);

        /* Five keys a slice and three slices a pass: one pass is the whole cycle, and it adopts the three rows. */
        var first = await PassAsync(postgres, state, ct);
        Assert.Empty(await MissingAsync(connection, ct));
        Assert.Null(state.CursorOf(SeenTable));
        Assert.Null(state.RestEndsUtc(SeenTable));
        Assert.Contains(first.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains("adopted 3 row(s)", StringComparison.Ordinal) && line.Contains("starts at the first key", StringComparison.Ordinal));

        /* The next pass, at the same instant, runs the next cycle from the first key. It adopts nothing, so the table rests. */
        var second = await PassAsync(postgres, state, ct);
        Assert.Contains(second.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal) && line.Contains("read 12 key(s)", StringComparison.Ordinal) && line.Contains("adopted 0 row(s)", StringComparison.Ordinal));
        Assert.Equal(wall.Now + LivenessAdoptState.DefaultRest, state.RestEndsUtc(SeenTable));
    }

    [Fact]
    public async Task TheRest_SurvivesARestart_AndAnOlderBuildReadsItsStoredValueAsNoCursor()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await InsertRowsAsync(connection, first: 1, last: 12, ct);
        var keys = await KeysAsync(connection, ct);
        await using var postgres = DataSource(scratch);
        var wall = new WallClock();
        var slices = new SliceClock();

        /* The first service ends its cycle in one pass, and the store holds when it ended. */
        var first = NewState(wall, slices, slicesPerPass: 3, keepsCursorInStore: true);
        await PassAsync(postgres, first, ct);
        var ended = wall.Now;
        Assert.Equal(ended + LivenessAdoptState.DefaultRest, first.RestEndsUtc(SeenTable));
        var stored = await StoredAsync(connection, SeenTable, ct);
        Assert.Equal(LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(null, 0, ended)), stored);
        Assert.Null(LivenessAdoptState.DecodeCursor(stored, 1));

        /* A new state, as after a restart three days later, reads the rest and runs no slice. */
        wall.Set(ended.AddDays(3));
        var readsBefore = slices.Reads;
        var second = NewState(wall, slices, slicesPerPass: 3, keepsCursorInStore: true);
        var log = await PassAsync(postgres, second, ct);
        Assert.Equal(readsBefore, slices.Reads);
        Assert.Equal(ended + LivenessAdoptState.DefaultRest, second.RestEndsUtc(SeenTable));
        Assert.Single(log.Lines, line => line.StartsWith("Debug:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal));
        Assert.Equal(stored, await StoredAsync(connection, SeenTable, ct));

        /* A new state after the rest runs the cycle, and the store then holds the cursor in the form an older build reads. */
        wall.Set(ended + LivenessAdoptState.DefaultRest);
        var third = NewState(wall, slices, slicesPerPass: 1, keepsCursorInStore: true);
        await PassAsync(postgres, third, ct);
        Assert.True(slices.Reads > readsBefore);
        Assert.Equal(LivenessAdoptState.EncodeCursor(new object[] { keys[4] }), await StoredAsync(connection, SeenTable, ct));
    }

    [Fact]
    public async Task ARowWrittenWithTheTriggerOffDuringARest_IsAdoptedByTheFirstCycleAfterIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await InsertRowsAsync(connection, first: 1, last: 12, ct);
        await using var postgres = DataSource(scratch);
        var wall = new WallClock();
        var state = NewState(wall, new SliceClock(), slicesPerPass: 3, keepsCursorInStore: true);

        await PassAsync(postgres, state, ct);
        Assert.NotNull(state.RestEndsUtc(SeenTable));

        /* Two rows written in replica mode, which fires no trigger, during the rest. */
        await InsertRowsAsync(connection, first: 13, last: 14, ct, triggerOff: true);
        Assert.Equal(2, (await MissingAsync(connection, ct)).Count);
        wall.Set(wall.Start.AddDays(6));
        await PassAsync(postgres, state, ct);
        Assert.Equal(2, (await MissingAsync(connection, ct)).Count);

        /* The first cycle after the rest adopts both, stamped with their own stamps, and finds more to do next. */
        wall.Set(wall.Start + LivenessAdoptState.DefaultRest);
        var log = await PassAsync(postgres, state, ct);
        Assert.True(0 == (await MissingAsync(connection, ct)).Count, log.Joined);
        Assert.Contains(log.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal) && line.Contains("adopted 2 row(s)", StringComparison.Ordinal));
        Assert.Null(state.RestEndsUtc(SeenTable));
        Assert.Equal(
            14L,
            await CountAsync(connection, $"SELECT count(*) FROM collect.{DimTable} AS d JOIN {SeenTable} AS s ON s.digest = d.digest AND s.last_seen = d.last_seen", ct));
    }

    [Fact]
    public async Task ACycleSpanningSeveralPassesAndRestarts_ThatAdoptedARowInItsFirstPass_DoesNotRestAtItsEnd()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await InsertRowsAsync(connection, first: 1, last: 12, ct);
        var keys = await KeysAsync(connection, ct);
        await using var postgres = DataSource(scratch);
        var wall = new WallClock();
        var slices = new SliceClock();

        /* The second key loses its stamp row, so the first pass of the cycle adopts it and the others adopt nothing. Each pass
           is a new state, as a service restarted between passes. */
        await ExecuteAsync(connection, $"DELETE FROM {SeenTable} WHERE digest = $1", ct, Bytea(keys[1]));
        var first = NewState(wall, slices, slicesPerPass: 1, keepsCursorInStore: true);
        await PassAsync(postgres, first, ct);
        Assert.Empty(await MissingAsync(connection, ct));
        var stored = await StoredAsync(connection, SeenTable, ct);
        Assert.Equal(1, LivenessAdoptState.DecodeProgress(stored, 1).CycleAdopted);
        Assert.Equal(Hex(keys[4]), Hex((byte[])Assert.Single(LivenessAdoptState.DecodeProgress(stored, 1).Cursor!)));
        Assert.Null(LivenessAdoptState.DecodeCursor(stored, 1));

        var second = NewState(wall, slices, slicesPerPass: 1, keepsCursorInStore: true);
        await PassAsync(postgres, second, ct);
        Assert.Equal(1, second.ProgressOf(SeenTable).CycleAdopted);
        Assert.Equal(Hex(keys[9]), Hex((byte[])Assert.Single(second.CursorOf(SeenTable)!)));

        /* The third pass reaches the end of the keys: the cycle adopted a row, so the table does not rest and the store holds
           no cursor. */
        var third = NewState(wall, slices, slicesPerPass: 1, keepsCursorInStore: true);
        var end = await PassAsync(postgres, third, ct);
        Assert.Null(third.CursorOf(SeenTable));
        Assert.Null(third.RestEndsUtc(SeenTable));
        Assert.Equal(string.Empty, await StoredAsync(connection, SeenTable, ct));
        Assert.DoesNotContain(end.Lines, line => line.Contains(SeenTable, StringComparison.Ordinal) && line.Contains("rests until", StringComparison.Ordinal));

        /* The next pass starts the next cycle at the first key. */
        var fourth = NewState(wall, slices, slicesPerPass: 1, keepsCursorInStore: true);
        await PassAsync(postgres, fourth, ct);
        Assert.Equal(Hex(keys[4]), Hex((byte[])Assert.Single(fourth.CursorOf(SeenTable)!)));
    }

    [Fact]
    public async Task ARestThatCannotBeReadBack_IsNoRest_AndTheCycleStarts()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await InsertRowsAsync(connection, first: 1, last: 12, ct);
        var keys = await KeysAsync(connection, ct);
        await using var postgres = DataSource(scratch);
        var wall = new WallClock();
        var future = JsonRest(wall.Now.AddDays(2));

        /* A rest that is not a time, one dated after now, and text that is not the form: each starts the cycle at the first
           key and fails nothing. */
        foreach (var value in new[] { "[\"r:not a time\"]", future, "{\"r\":1}" })
        {
            await ExecuteAsync(
                connection,
                "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, $1, $2, $3, now()) "
                + "ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value",
                ct, LivenessAdoptState.CursorStateCollectorName, SeenTable, value);
            var state = NewState(wall, new SliceClock(), slicesPerPass: 1, keepsCursorInStore: true);
            var log = await PassAsync(postgres, state, ct);
            var cursor = state.CursorOf(SeenTable);
            Assert.True(cursor is not null, $"{value}: {log.Joined}");
            Assert.Equal(Hex(keys[4]), Hex((byte[])Assert.Single(cursor!)));
            Assert.DoesNotContain(log.Lines, line => line.StartsWith("Warning:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal));
            Assert.Equal("SUCCESS", await LastRunStatusAsync(connection, ct));
        }
    }

    [Fact]
    public async Task ARestThatCouldNotBeWritten_IsWrittenByTheNextPass_EvenWhileTheTableRests()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await InsertRowsAsync(connection, first: 1, last: 12, ct);
        await using var postgres = DataSource(scratch);
        var wall = new WallClock();
        var slices = new SliceClock();

        /* A trigger that refuses the adopt step's state rows: the pass that ends the cycle cannot write the rest. */
        await ExecuteAsync(
            connection,
            "CREATE FUNCTION collect.refuse_adopt_state() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RAISE EXCEPTION 'adopt state refused'; END $f$",
            ct);
        await ExecuteAsync(
            connection,
            "CREATE TRIGGER refuse_adopt_state BEFORE INSERT OR UPDATE ON collect.collector_state FOR EACH ROW "
            + "WHEN (NEW.collector_name = 'retention_liveness_adopt') EXECUTE FUNCTION collect.refuse_adopt_state()",
            ct);
        var first = NewState(wall, slices, slicesPerPass: 3, keepsCursorInStore: true);
        var log = await PassAsync(postgres, first, ct);
        Assert.NotNull(first.RestEndsUtc(SeenTable));
        Assert.True(first.WritePending(SeenTable), log.Joined);
        Assert.Null(await StoredAsync(connection, SeenTable, ct));
        Assert.DoesNotContain(log.Lines, line => line.StartsWith("Warning:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal));
        Assert.Equal("SUCCESS", await LastRunStatusAsync(connection, ct));

        /* With the store writable again, a pass inside the rest runs no slice and writes the rest. */
        await ExecuteAsync(connection, "DROP TRIGGER refuse_adopt_state ON collect.collector_state", ct);
        var ended = wall.Now;
        wall.Set(ended.AddDays(1));
        var readsBefore = slices.Reads;
        await PassAsync(postgres, first, ct);
        Assert.Equal(readsBefore, slices.Reads);
        Assert.False(first.WritePending(SeenTable));
        Assert.Equal(LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(null, 0, ended)), await StoredAsync(connection, SeenTable, ct));

        /* A restart after that keeps the rest. */
        var second = NewState(wall, slices, slicesPerPass: 3, keepsCursorInStore: true);
        await PassAsync(postgres, second, ct);
        Assert.Equal(readsBefore, slices.Reads);
        Assert.Equal(ended + LivenessAdoptState.DefaultRest, second.RestEndsUtc(SeenTable));
    }

    [Fact]
    public async Task EachTableRestsOnItsOwn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var textSeen = PayloadDimensionSeen.TableName(PayloadDimensions.QueryTextDimTable);

        /* The plan dimension holds rows the trigger never stamped, and the text dimension holds nothing. */
        await InsertRowsAsync(connection, first: 1, last: 4, ct, triggerOff: true);
        await using var postgres = DataSource(scratch);
        var wall = new WallClock();
        var state = NewState(wall, new SliceClock(), slicesPerPass: 3, keepsCursorInStore: true);

        await PassAsync(postgres, state, ct);
        Assert.Null(state.RestEndsUtc(SeenTable));
        Assert.Equal(wall.Now + LivenessAdoptState.DefaultRest, state.RestEndsUtc(textSeen));

        /* The next pass runs the plan dimension's cycle again, which adopts nothing, and only logs a Debug line for the text
           dimension. */
        var log = await PassAsync(postgres, state, ct);
        Assert.Contains(log.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(SeenTable, StringComparison.Ordinal) && line.Contains("adopted 0 row(s)", StringComparison.Ordinal));
        Assert.DoesNotContain(log.Lines, line => !line.StartsWith("Debug:", StringComparison.Ordinal) && line.Contains(textSeen, StringComparison.Ordinal));
        Assert.Single(log.Lines, line => line.StartsWith("Debug:", StringComparison.Ordinal) && line.Contains(textSeen, StringComparison.Ordinal));
        Assert.NotNull(state.RestEndsUtc(SeenTable));
    }

    [Fact]
    public void TheStoredProgressForm_RoundTrips_AndAnOlderBuildReadsAnyValueThatIsNotItsOwnAsNoCursor()
    {
        var digest = new byte[] { 0x00, 0x7F, 0x80, 0xFF };
        var ended = new DateTime(2026, 6, 1, 12, 30, 15, 123, DateTimeKind.Utc).AddTicks(4567);

        /* A rest, a cursor that has adopted rows, and a cursor that has adopted none, for a one-column key and a three-column key. */
        var rest = LivenessAdoptState.DecodeProgress(LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(null, 0, ended)), 1);
        Assert.Equal(ended, rest.RestStartedUtc);
        Assert.Equal(DateTimeKind.Utc, rest.RestStartedUtc!.Value.Kind);
        Assert.Null(rest.Cursor);

        var adopted = LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(new object[] { digest }, 7, null))!;
        var decoded = LivenessAdoptState.DecodeProgress(adopted, 1);
        Assert.Equal(7, decoded.CycleAdopted);
        Assert.Equal(Convert.ToHexString(digest), Convert.ToHexString((byte[])Assert.Single(decoded.Cursor!)));
        Assert.Null(decoded.RestStartedUtc);

        var textKey = new object[] { -7, "db:\"x\" é", long.MaxValue };
        var threeColumns = LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(textKey, 2, null))!;
        Assert.Equal(textKey, LivenessAdoptState.DecodeProgress(threeColumns, 3).Cursor);
        Assert.Equal(2, LivenessAdoptState.DecodeProgress(threeColumns, 3).CycleAdopted);

        /* A cycle that has adopted nothing is stored as the cursor alone, and no progress is the empty string. */
        var plain = LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(new object[] { digest }, 0, null));
        Assert.Equal(LivenessAdoptState.EncodeCursor(new object[] { digest }), plain);
        Assert.Equal(0, LivenessAdoptState.DecodeProgress(plain, 1).CycleAdopted);
        Assert.Equal(string.Empty, LivenessAdoptState.EncodeProgress(LivenessAdoptState.AdoptProgress.Start));
        Assert.Equal(LivenessAdoptState.AdoptProgress.Start, LivenessAdoptState.DecodeProgress(string.Empty, 1));
        Assert.Equal(LivenessAdoptState.AdoptProgress.Start, LivenessAdoptState.DecodeProgress(null, 1));
        Assert.Null(LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(new object[] { Guid.Empty }, 1, null)));

        /* What does not read back is the start of a cycle: not the form, a rest that is not a time or not UTC, a count that is
           not a positive number, and a cursor of another key's width. */
        foreach (var text in new[] { "not a cursor", "[\"r:2026-06-01\"]", "[\"r:2026-06-01T12:00:00.0000000+02:00\"]", "[\"a:1\"]", "[\"x:00\",\"a:0\"]", "[\"x:00\",\"a:-1\"]", "[\"x:00\",\"a:x\"]", "[null]" })
        {
            Assert.Equal(LivenessAdoptState.AdoptProgress.Start, LivenessAdoptState.DecodeProgress(text, 1));
        }

        Assert.Equal(LivenessAdoptState.AdoptProgress.Start, LivenessAdoptState.DecodeProgress(adopted, 3));

        /* An older build parses the stored value with DecodeCursor alone: a rest and a cursor with a count are no cursor for it,
           so it starts the table at its first key, where it began every cycle. */
        Assert.Null(LivenessAdoptState.DecodeCursor(LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(null, 0, ended)), 1));
        Assert.Null(LivenessAdoptState.DecodeCursor(LivenessAdoptState.EncodeProgress(new LivenessAdoptState.AdoptProgress(null, 0, ended)), 3));
        Assert.Null(LivenessAdoptState.DecodeCursor(adopted, 1));
        Assert.Null(LivenessAdoptState.DecodeCursor(threeColumns, 3));
    }

    private static string JsonRest(DateTime started) =>
        System.Text.Json.JsonSerializer.Serialize(new[] { "r:" + started.ToString("O", CultureInfo.InvariantCulture) });

    /// <summary>A state as a service that has just started: five keys a slice, <paramref name="slicesPerPass"/> slices a pass, each slice one second on the counting clock.</summary>
    private static LivenessAdoptState NewState(WallClock wall, SliceClock slices, int slicesPerPass, bool keepsCursorInStore) =>
        new(
            sliceKeys: 5, sliceKeysFloor: 1, budget: TimeSpan.FromSeconds(slicesPerPass), sliceTimeoutSeconds: 30,
            secondsClock: slices.Read, keepsCursorInStore: keepsCursorInStore, utcClock: wall.Read);

    private static async Task<CapturingTestLogger> PassAsync(NpgsqlDataSource postgres, LivenessAdoptState state, CancellationToken ct)
    {
        var log = new CapturingTestLogger();
        await DarlingRetention.PurgeAsync(postgres, timescaleAvailable: false, log, ct, retentionDaysFor: _ => 30, livenessAdopt: state);
        return log;
    }

    /// <summary>The test's wall clock, a value it sets and never waits for.</summary>
    private sealed class WallClock
    {
        public DateTime Start { get; } = new(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc);

        public DateTime Now { get; private set; } = new(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc);

        public DateTime Read() => Now;

        public void Set(DateTime value) => Now = value;
    }

    /// <summary>A slice clock that reads one second later each time and counts its reads: a slice reads it twice, a resting pass never.</summary>
    private sealed class SliceClock
    {
        private double _seconds;

        public int Reads { get; private set; }

        public double Read()
        {
            Reads++;
            return _seconds++;
        }
    }

    private static NpgsqlDataSource DataSource(ScratchPostgres scratch) =>
        NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    /// <summary>
    /// Inserts plan dimension rows <paramref name="first"/> to <paramref name="last"/>, each with the digest of its own name,
    /// stamped by the insert trigger or, with <paramref name="triggerOff"/>, written in replica mode so the trigger never runs.
    /// </summary>
    private static async Task InsertRowsAsync(NpgsqlConnection connection, int first, int last, CancellationToken ct, bool triggerOff = false)
    {
        if (triggerOff)
        {
            await ExecuteAsync(connection, "SET session_replication_role = replica", ct);
        }

        await ExecuteAsync(
            connection,
            $"INSERT INTO collect.{DimTable} (digest, {PayloadDimensions.PayloadColumnOf(DimTable)}, last_seen) "
            + $"SELECT sha256(('adopt-' || gs)::bytea), 'adopt-' || gs, $1 FROM generate_series({first}, {last}) AS gs",
            ct, WholeSecondNow().AddHours(-1));

        if (triggerOff)
        {
            await ExecuteAsync(connection, "SET session_replication_role = DEFAULT", ct);
        }
    }

    private static Task<List<byte[]>> KeysAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DigestsAsync(connection, $"SELECT digest FROM collect.{DimTable} ORDER BY digest", ct);

    private static Task<List<byte[]>> MissingAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DigestsAsync(
            connection,
            $"SELECT d.digest FROM collect.{DimTable} AS d WHERE NOT EXISTS (SELECT 1 FROM {SeenTable} AS s WHERE s.digest = d.digest) ORDER BY d.digest",
            ct);

    private static async Task<List<byte[]>> DigestsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        var digests = new List<byte[]>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            digests.Add((byte[])reader.GetValue(0));
        }

        return digests;
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The state value the store holds for <paramref name="livenessTable"/>, or null when it holds no row.</summary>
    private static async Task<string?> StoredAsync(NpgsqlConnection connection, string livenessTable, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT state_value FROM collect.collector_state WHERE server_id = 0 AND collector_name = $1 AND state_key = $2", connection);
        command.Parameters.AddWithValue(LivenessAdoptState.CursorStateCollectorName);
        command.Parameters.AddWithValue(livenessTable);
        return await command.ExecuteScalarAsync(ct) as string;
    }

    /// <summary>The status of the newest run record a retention pass wrote.</summary>
    private static async Task<string> LastRunStatusAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT status FROM collect.collection_log WHERE collector_name = 'data_retention' ORDER BY collection_time DESC LIMIT 1",
            connection);
        var status = await command.ExecuteScalarAsync(ct);
        Assert.True(status is string, "the retention pass wrote no run record");
        return (string)status!;
    }

    private static DateTime WholeSecondNow()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }

    private static string Hex(byte[] digest) => Convert.ToHexString(digest);

    private static NpgsqlParameter Bytea(byte[] value) => new() { NpgsqlDbType = NpgsqlDbType.Bytea, Value = value };

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var parameter in parameters)
        {
            if (parameter is NpgsqlParameter typed)
            {
                command.Parameters.Add(typed);
            }
            else if (parameter is DateTime stamp)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });
            }
            else
            {
                command.Parameters.AddWithValue(parameter);
            }
        }

        await command.ExecuteNonQueryAsync(ct);
    }
}
