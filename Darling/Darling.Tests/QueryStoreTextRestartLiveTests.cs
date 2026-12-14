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
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10225, the text side: what a service restart does to the liveness touch of <c>collect.query_store_text</c>, against a real
/// store. The text probe cache is the plan probe cache's twin (<see cref="QueryStoreProbeCache"/>, the same lifetime, the same
/// guard width), so a restart empties it the same way: the first cycle probes every referenced text, and the touch writes only
/// the seen rows past the guard. An entry that counts from the cycle that confirmed it expires, for every text that cycle
/// confirmed, one guard window later in a single cycle, and that cycle probes and writes the whole referenced set at once.
/// An entry that counts from the stamp the text's seen row holds expires when the guard lets the row be written again, so a
/// restart leaves the touches where the stamps put them.
///
/// <para>The text row's own stamp has its own, wider interval (<see cref="QueryStoreTextSeen.TextRowRefreshHours"/>), and the
/// statement that refreshes it runs on every probe. The simulation follows both writes.</para>
///
/// <para><b>#1776 own-store</b>: every test mints its own scratch database. Times are whole seconds, so the store's
/// microsecond timestamps compare equal to the values written.</para>
/// </summary>
public sealed class QueryStoreTextRestartLiveTests
{
    private const int Server = -1022502;
    private const string Database = "restart_text_db";
    private const string QueryHash = "0xBB";

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> CreateStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10225 text restart tests (each mints its own scratch database).");

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        return (scratch, connection);
    }

    private static DateTime WholeSecondNow()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }

    private static async Task<int> ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = 600;
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = parameter });
        }

        return await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>A text row stamped <paramref name="textStamp"/>, and its seen row (the insert trigger writes it at the same stamp)
    /// moved to <paramref name="seenStamp"/>.</summary>
    private static async Task SeedTextAsync(NpgsqlConnection connection, long queryId, DateTime textStamp, DateTime seenStamp, CancellationToken ct)
    {
        await ExecAsync(
            connection,
            "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, query_hash, last_seen) VALUES ($1, $2, $3, $4, $5, $6)",
            ct, Server, Database, queryId, "select " + queryId.ToString(CultureInfo.InvariantCulture), QueryHash, textStamp);
        await ExecAsync(
            connection,
            "UPDATE collect.query_store_text_seen SET last_seen = $4 WHERE server_id = $1 AND database_name = $2 AND query_id = $3",
            ct, Server, Database, queryId, seenStamp);
    }

    private sealed record RowState(DateTime LastSeen, string Xmin, string Ctid);

    private static async Task<Dictionary<long, RowState>> StatesAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT query_id, last_seen, xmin::text, ctid::text FROM {table} WHERE server_id = $1 AND database_name = $2", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = Server });
        command.Parameters.Add(new NpgsqlParameter { Value = Database });
        var states = new Dictionary<long, RowState>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            states[reader.GetInt64(0)] = new RowState(reader.GetDateTime(1), reader.GetString(2), reader.GetString(3));
        }

        return states;
    }

    private static Task<Dictionary<long, RowState>> SeenStatesAsync(NpgsqlConnection connection, CancellationToken ct) =>
        StatesAsync(connection, QueryStoreTextSeen.TableName, ct);

    private static Task<Dictionary<long, RowState>> TextStatesAsync(NpgsqlConnection connection, CancellationToken ct) =>
        StatesAsync(connection, QueryStoreTextStore.TableName, ct);

    private static async Task<HashSet<long>> IdsStampedAsync(NpgsqlConnection connection, string table, DateTime stamp, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT query_id FROM {table} WHERE server_id = $1 AND database_name = $2 AND last_seen = $3", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = Server });
        command.Parameters.Add(new NpgsqlParameter { Value = Database });
        command.Parameters.Add(new NpgsqlParameter { Value = stamp });
        var ids = new HashSet<long>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            ids.Add(reader.GetInt64(0));
        }

        return ids;
    }

    /// <summary>The probe reports the stamp each text's seen row holds once the batch has run: the batch time for a seen row the touch
    /// wrote (a row past the guard, and a text with no seen row, which the touch inserts) and the stored stamp for a row inside the
    /// guard, which the batch does not write. An id the store holds no text for reports none.</summary>
    [Fact]
    public async Task TheTextProbe_ReportsTheStampEachSeenRowHoldsAfterTheTouch_AndNothingForATextTheStoreDoesNotHold()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;

        var now = WholeSecondNow();
        var guard = QueryStoreLivenessTouchGuard.GuardHours;
        var insideStamp = now.AddHours(-(guard - 1));
        await SeedTextAsync(connection, 1, now.AddHours(-3), insideStamp, ct);
        await SeedTextAsync(connection, 2, now.AddHours(-3), now.AddHours(-(guard + 1)), ct);
        await SeedTextAsync(connection, 3, now.AddHours(-3), now.AddHours(-3), ct);
        await ExecAsync(connection, "DELETE FROM collect.query_store_text_seen WHERE server_id = $1 AND database_name = $2 AND query_id = 3", ct, Server, Database);
        var before = await SeenStatesAsync(connection, ct);
        Assert.Equal(new long[] { 1, 2 }, before.Keys.OrderBy(id => id).ToArray());

        var verdicts = await QueryStoreFetchProbe.TouchAndProbeTextsAsync(
            connection, Server, Database, new (long, string?)[] { (1L, QueryHash), (2L, QueryHash), (3L, QueryHash), (4L, QueryHash) }, now, 60, ct);

        Assert.Equal(new long[] { 1, 2, 3, 4 }, verdicts.Select(verdict => verdict.Id).ToArray());
        var after = await SeenStatesAsync(connection, ct);
        Assert.Equal(before[1], after[1]);
        Assert.Equal(now, after[2].LastSeen);
        Assert.Equal(now, after[3].LastSeen);
        Assert.False(after.ContainsKey(4));
        Assert.Equal(
            new DateTime?[] { insideStamp, now, now, null },
            verdicts.Select(verdict => verdict.StampedAtUtc).ToArray());
        Assert.Equal(new[] { true, true, true, false }, verdicts.Select(verdict => verdict.Resolved).ToArray());
        Assert.All(verdicts, verdict => Assert.False(verdict.HashStale));
    }

    /// <summary>A text probe cache that counts from the stamp the verdict reports expires each entry when the guard lets that seen row be
    /// written again: a stamp two hours old leaves ten hours, one six hours old leaves six, and a row the touch wrote just now leaves a
    /// whole guard window. Counted from the batch time none of them would expire before a whole window.</summary>
    [Fact]
    public async Task TheTextConfirmation_ExpiresWhenTheGuardLetsTheSeenRowBeWrittenAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;

        var now = WholeSecondNow();
        var guard = QueryStoreLivenessTouchGuard.GuardHours;
        var ttl = TimeSpan.FromHours(guard);
        await SeedTextAsync(connection, 1, now.AddHours(-2), now.AddHours(-2), ct);
        await SeedTextAsync(connection, 2, now.AddHours(-6), now.AddHours(-6), ct);
        await SeedTextAsync(connection, 3, now.AddHours(-(guard + 1)), now.AddHours(-(guard + 1)), ct);

        var references = new List<(long Id, string? Hash)> { (1, QueryHash), (2, QueryHash), (3, QueryHash) };
        var cache = new QueryStoreProbeCache();
        var toProbe = cache.SelectNeedingProbe(Server, Database, references, now, ttl);
        Assert.Equal(3, toProbe.Count);
        var verdicts = await QueryStoreFetchProbe.TouchAndProbeTextsAsync(connection, Server, Database, toProbe, now, 60, ct);
        foreach (var verdict in verdicts)
        {
            cache.Confirm(Server, Database, verdict.Id, QueryHash, verdict.ConfirmedAtUtc(now));
        }

        long[] DueAt(TimeSpan later) => cache.SelectNeedingProbe(Server, Database, references, now + later, ttl).Select(reference => reference.Id).ToArray();
        var second = TimeSpan.FromSeconds(1);
        Assert.Empty(DueAt(TimeSpan.FromHours(guard - 6) - second));
        Assert.Equal(new long[] { 2 }, DueAt(TimeSpan.FromHours(guard - 6)));
        Assert.Equal(new long[] { 1, 2 }, DueAt(TimeSpan.FromHours(guard - 2)));
        Assert.Equal(new long[] { 1, 2 }, DueAt(ttl - second));
        Assert.Equal(new long[] { 1, 2, 3 }, DueAt(ttl));
    }

    /// <summary>One simulated cycle of the live path.</summary>
    private sealed record Cycle(int Index, DateTime Now, int Referenced, int Probed, int Touched, int Refreshed, long WalBytes, long Fpi);

    private static readonly TimeSpan CycleSpan = TimeSpan.FromMinutes(15);
    private static readonly DateTime SimStart = new(2026, 6, 1, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A cycle's batch time: the cadence plus a few seconds that differ from cycle to cycle, as a service's cycles do, so no
    /// cycle lands exactly one guard window after another. Whole seconds, so the store's timestamps compare equal.</summary>
    private static DateTime CycleTime(int cycle) => SimStart + (CycleSpan * cycle) + TimeSpan.FromSeconds((cycle * 37L) % 45);

    /// <summary>Which texts a cycle's batch references: six in ten every cycle, three in ten about every eighth, one in ten about
    /// every sixty-fourth. A fixed function of the text and the cycle, so a run repeats exactly.</summary>
    private static bool IsReferenced(long queryId, int cycle)
    {
        var shape = queryId % 10;
        if (shape < 6)
        {
            return true;
        }

        return (queryId * 31 + (long)cycle * 17) % (shape < 9 ? 8 : 64) == 0;
    }

    /// <summary>What a probe cache entry counts from. <c>FromTheRowStamp</c> is the live path. <c>FromTheBatchTime</c> counts every
    /// confirmation from the cycle that made it, so it is the control: it shows that the harness sees the wave that counting
    /// produces, which is what makes a pass of the live path mean something.</summary>
    private enum Confirmation
    {
        FromTheRowStamp,
        FromTheBatchTime,
    }

    private static bool WalLab => Environment.GetEnvironmentVariable("DARLING_LAB_WAL") == "1";

    private static async Task<(long WalBytes, long Fpi)> WalAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        var bytes = await CountAsync(connection, "SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint", ct);
        var fpi = await CountAsync(connection, "SELECT wal_fpi FROM pg_stat_wal", ct);
        return (bytes, fpi);
    }

    /// <summary>Runs the live path's probe over simulated 15 minute cycles against the real statements and the real probe cache, from
    /// a store that has been running: every seen stamp inside its guard window with a cache entry at each, and every text row's own
    /// stamp a whole number of guard windows older, up to the text row's refresh interval. A restart cycle replaces the cache with an
    /// empty one and changes nothing in the store. Every cycle checks the store against a model of the two guards: the seen rows the
    /// batch touched are exactly the probed rows whose seen stamp was older than the guard, the text rows it refreshed are exactly the
    /// probed rows whose own stamp was older than the refresh interval, no other row moved, and the stamp each verdict reports is the
    /// one its seen row holds afterwards.</summary>
    private static async Task<List<Cycle>> SimulateAsync(
        int texts, int cycles, IReadOnlySet<int> restartCycles, Confirmation confirmation, CancellationToken ct)
    {
        var (scratch, connection) = await CreateStoreAsync(ct);
        await using var scratchOwner = scratch;
        await using var connectionOwner = connection;

        var guard = TimeSpan.FromHours(QueryStoreLivenessTouchGuard.GuardHours);
        var refresh = TimeSpan.FromHours(QueryStoreTextSeen.TextRowRefreshHours);
        var seenStamp = "$1::timestamp - interval '1 minute' - ((query_id * 7919) % ($2 * 60 + 1)) * interval '1 minute'";
        var windows = (QueryStoreTextSeen.TextRowRefreshHours / QueryStoreLivenessTouchGuard.GuardHours).ToString(CultureInfo.InvariantCulture);
        await ExecAsync(
            connection,
            $"INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, query_hash, last_seen) SELECT $4, $5, query_id, 'select ' || repeat(md5(query_id::text), 40), '{QueryHash}', {seenStamp} - (((query_id / 7) % {windows}) * $2) * interval '1 hour' FROM generate_series(1, $3::bigint) AS query_id",
            ct, SimStart, QueryStoreLivenessTouchGuard.GuardHours, texts, Server, Database);
        await ExecAsync(
            connection,
            $"UPDATE collect.query_store_text_seen SET last_seen = {seenStamp} WHERE server_id = $3 AND database_name = $4",
            ct, SimStart, QueryStoreLivenessTouchGuard.GuardHours, Server, Database);
        await ExecAsync(connection, "ANALYZE collect.query_store_text", ct);
        await ExecAsync(connection, "ANALYZE collect.query_store_text_seen", ct);

        var seenStamps = (await SeenStatesAsync(connection, ct)).ToDictionary(pair => pair.Key, pair => pair.Value.LastSeen);
        var textStamps = (await TextStatesAsync(connection, ct)).ToDictionary(pair => pair.Key, pair => pair.Value.LastSeen);
        Assert.Equal(texts, seenStamps.Count);
        Assert.Equal(texts, textStamps.Count);
        var cache = new QueryStoreProbeCache();
        foreach (var (id, seeded) in seenStamps)
        {
            cache.Confirm(Server, Database, id, QueryHash, seeded);
        }

        var records = new List<Cycle>(cycles);
        for (var cycle = 0; cycle < cycles; cycle++)
        {
            var now = CycleTime(cycle);
            if (restartCycles.Contains(cycle))
            {
                cache = new QueryStoreProbeCache();
            }

            if (WalLab && cycle % 2 == 0)
            {
                await ExecAsync(connection, "CHECKPOINT", ct);
            }

            var references = new List<(long Id, string? Hash)>();
            for (long id = 1; id <= texts; id++)
            {
                if (IsReferenced(id, cycle))
                {
                    references.Add((id, QueryHash));
                }
            }

            var toProbe = cache.SelectNeedingProbe(Server, Database, references, now, guard);
            var walBefore = WalLab ? await WalAsync(connection, ct) : default;
            var touchedIds = new HashSet<long>();
            var refreshedIds = new HashSet<long>();
            var reportedStamps = new Dictionary<long, DateTime?>();
            if (toProbe.Count > 0)
            {
                var verdicts = await QueryStoreFetchProbe.TouchAndProbeTextsAsync(connection, Server, Database, toProbe, now, 600, ct);
                foreach (var verdict in verdicts.Where(v => v.Resolved && !v.HashStale))
                {
                    cache.Confirm(Server, Database, verdict.Id, QueryHash, confirmation == Confirmation.FromTheRowStamp ? verdict.ConfirmedAtUtc(now) : now);
                    reportedStamps[verdict.Id] = verdict.StampedAtUtc;
                }

                touchedIds = await IdsStampedAsync(connection, QueryStoreTextSeen.TableName, now, ct);
                refreshedIds = await IdsStampedAsync(connection, QueryStoreTextStore.TableName, now, ct);
            }

            var walAfter = WalLab ? await WalAsync(connection, ct) : default;
            var dueSeen = toProbe.Where(probe => seenStamps[probe.Id] < now - guard).Select(probe => probe.Id).ToHashSet();
            var dueText = toProbe.Where(probe => textStamps[probe.Id] < now - refresh).Select(probe => probe.Id).ToHashSet();
            Assert.True(
                dueSeen.SetEquals(touchedIds),
                $"cycle {cycle}: the batch touched {touchedIds.Count} seen rows and the guard makes {dueSeen.Count} of the {toProbe.Count} probed rows due");
            Assert.True(
                dueText.SetEquals(refreshedIds),
                $"cycle {cycle}: the batch refreshed {refreshedIds.Count} text rows and the refresh interval makes {dueText.Count} of the {toProbe.Count} probed rows due");
            foreach (var (id, reported) in reportedStamps)
            {
                Assert.Equal((DateTime?)(touchedIds.Contains(id) ? now : seenStamps[id]), reported);
            }

            foreach (var id in touchedIds)
            {
                seenStamps[id] = now;
            }

            foreach (var id in refreshedIds)
            {
                textStamps[id] = now;
            }

            records.Add(new Cycle(cycle, now, references.Count, toProbe.Count, touchedIds.Count, refreshedIds.Count, walAfter.WalBytes - walBefore.WalBytes, walAfter.Fpi - walBefore.Fpi));
        }

        return records;
    }

    private static void WriteLab(string title, IReadOnlyList<Cycle> records, IReadOnlySet<int> restartCycles)
    {
        var path = Environment.GetEnvironmentVariable("DARLING_LAB_OUT");
        if (string.IsNullOrEmpty(path))
        {
            return;
        }

        var lines = new List<string> { title, "hour_from_start,restart,referenced,probed,touched,refreshed,wal_bytes,wal_fpi" };
        foreach (var hour in records.GroupBy(record => record.Index / 4).OrderBy(group => group.Key))
        {
            var restart = hour.Any(record => restartCycles.Contains(record.Index)) ? "restart" : string.Empty;
            lines.Add(string.Join(
                ',',
                hour.Key.ToString(CultureInfo.InvariantCulture),
                restart,
                hour.Sum(record => (long)record.Referenced).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => (long)record.Probed).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => (long)record.Touched).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => (long)record.Refreshed).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => record.WalBytes).ToString(CultureInfo.InvariantCulture),
                hour.Sum(record => record.Fpi).ToString(CultureInfo.InvariantCulture)));
        }

        File.AppendAllLines(path, lines);
    }

    /// <summary>Five simulated days of cycles three times over the same seed: with no restart, with two restarts (the second at 05:30
    /// of day four, the first twelve and three quarter hours before it), and with two restarts under a cache that counts every
    /// confirmation from the cycle that made it. The model check in every cycle holds in all three runs. A restart changes only the
    /// probe: its cold cycle probes every referenced text, and the seen rows it touches in every cycle are exactly the rows the run
    /// without a restart touches. Counted from the batch time, a restart puts every continuously referenced text in one guard window
    /// of its own, and one guard window later the whole set is touched in a single cycle.</summary>
    [Fact]
    public async Task AfterARestart_TheTextTouchesAreTheSteadyStateOnes_AndTheControlShowsTheWaveACachedBatchTimeMakes()
    {
        var ct = TestContext.Current.CancellationToken;
        var texts = int.TryParse(Environment.GetEnvironmentVariable("DARLING_LAB_TEXT_ROWS"), NumberStyles.None, CultureInfo.InvariantCulture, out var rows) ? rows : 1000;
        const int days = 5;
        const int cyclesPerDay = 96;
        var firstRestart = (3 * cyclesPerDay) + (16 * 4) + 3;
        var secondRestart = (4 * cyclesPerDay) + (5 * 4) + 2;
        var restarts = new HashSet<int> { firstRestart, secondRestart };
        var none = new HashSet<int>();

        var steady = await SimulateAsync(texts, days * cyclesPerDay, none, Confirmation.FromTheRowStamp, ct);
        var restarted = await SimulateAsync(texts, days * cyclesPerDay, restarts, Confirmation.FromTheRowStamp, ct);
        var control = await SimulateAsync(texts, days * cyclesPerDay, restarts, Confirmation.FromTheBatchTime, ct);
        WriteLab($"no restart, {texts} texts", steady, none);
        WriteLab($"restarts at cycles {firstRestart} and {secondRestart}, {texts} texts, counting from the row stamp", restarted, restarts);
        WriteLab($"restarts at cycles {firstRestart} and {secondRestart}, {texts} texts, counting from the batch time", control, restarts);

        Assert.Equal(steady.Select(record => record.Touched), restarted.Select(record => record.Touched));
        foreach (var restart in restarts)
        {
            Assert.Equal(restarted[restart].Referenced, restarted[restart].Probed);
            Assert.True(steady[restart].Probed < steady[restart].Referenced, "without a restart the warm cache answers for the texts it confirmed inside the guard");
        }

        const int window = 60;
        var steadyPeak = steady.Skip(firstRestart).Take(window).Max(record => record.Touched);
        var restartedPeak = restarted.Skip(firstRestart).Take(window).Max(record => record.Touched);
        var controlPeak = control.Skip(firstRestart).Take(window).Max(record => record.Touched);
        Assert.Equal(steadyPeak, restartedPeak);
        Assert.True(controlPeak >= texts / 4, $"counted from the batch time, the busiest cycle after the restart touches {controlPeak} of {texts} texts");
        Assert.True(controlPeak > 2 * steadyPeak, $"counted from the batch time, the busiest cycle after the restart touches {controlPeak} rows against {steadyPeak} in the run without a restart");
    }
}
