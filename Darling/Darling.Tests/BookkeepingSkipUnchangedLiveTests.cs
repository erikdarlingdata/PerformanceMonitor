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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10223: small bookkeeping writes stop rewriting rows whose values did not change. Every test reads a row's <c>xmin</c> (the transaction that
/// wrote this row version), so a rewrite of identical values shows as a moved xmin. Each statement is also run in the form it had before the
/// filter, as the control that proves the harness sees a rewrite: the old form moves the xmin of an unchanged row and the new one does not.
/// </summary>
public sealed class BookkeepingSkipUnchangedLiveTests
{
    private const int StateServerId = -1022301;
    private const string AlertServerKey = "-1022302";
    private const int SummaryServerId = -1022303;
    private const int PruneServerId = -1022304;
    private static readonly DateTime BaseTime = new(2026, 11, 1, 12, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly TimeSpan InsideWidth = TimeSpan.FromSeconds(DarlingCollectorRunner.CollectorStateStampRefreshSeconds - 100);
    private static readonly TimeSpan PastWidth = TimeSpan.FromSeconds(DarlingCollectorRunner.CollectorStateStampRefreshSeconds + 1);

    /* The statements as they were before the filter: the controls. */
    private const string DevCollectorStateSql = @"
INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at)
SELECT $1, u.collector_name, u.state_key, u.state_value, $5
FROM unnest($2::text[], $3::text[], $4::text[]) AS u(collector_name, state_key, state_value)
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    private const string DevPairSql = @"
INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at)
VALUES ($1, $2, 1, NULL, $3)
ON CONFLICT (server_id, metric_name) DO UPDATE SET updated_at = EXCLUDED.updated_at";

    private const string DevEdgeSql = @"
INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at)
VALUES ($1, $2, $3, NULL, $4)
ON CONFLICT (server_id, metric_name) DO UPDATE SET
    watermark = EXCLUDED.watermark,
    watermark_time = NULL,
    updated_at = EXCLUDED.updated_at";

    private const string DevFailedJobSql = @"
INSERT INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at)
VALUES ($1, $2, 0, $3, $4)
ON CONFLICT (server_id, metric_name) DO UPDATE SET
    watermark = 0,
    watermark_time = EXCLUDED.watermark_time,
    updated_at = EXCLUDED.updated_at";

    private const string DevQueryStatsSummarySql = @"
INSERT INTO collect.query_stats_collection AS t
    (server_id, collection_time, database_name, n, sum_elapsed, sum_exec, max_interval)
SELECT server_id, collection_time, database_name, COUNT(*), SUM(delta_elapsed_time)::bigint, SUM(delta_execution_count)::bigint, MAX(sample_interval_seconds)
FROM collect.query_stats
WHERE server_id = $1::integer AND collection_time = $2::timestamp
GROUP BY server_id, collection_time, database_name
ON CONFLICT (server_id, collection_time, database_name) DO UPDATE SET
    n = EXCLUDED.n, sum_elapsed = EXCLUDED.sum_elapsed, sum_exec = EXCLUDED.sum_exec, max_interval = EXCLUDED.max_interval";

    private const string DevProcedureTotalsSql = @"
INSERT INTO collect.procedure_stats_totals AS t
    (server_id, collection_time, database_name, total_elapsed_time, total_execution_count, row_count, max_sample_interval_seconds)
SELECT server_id, collection_time, database_name, SUM(delta_elapsed_time)::bigint, SUM(delta_execution_count)::bigint, COUNT(*), MAX(sample_interval_seconds)
FROM collect.procedure_stats
WHERE server_id = $1::integer AND collection_time = $2::timestamp
GROUP BY server_id, collection_time, database_name
ON CONFLICT (server_id, collection_time, database_name) DO UPDATE SET
    total_elapsed_time = EXCLUDED.total_elapsed_time, total_execution_count = EXCLUDED.total_execution_count,
    row_count = EXCLUDED.row_count, max_sample_interval_seconds = EXCLUDED.max_sample_interval_seconds";

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = source.CreateCommand(sql);
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(parameter as NpgsqlParameter ?? new NpgsqlParameter { Value = parameter });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One row per key: the key and the row version's xmin joined with the row's content.</summary>
    private static async Task<Dictionary<string, string>> SnapshotAsync(NpgsqlDataSource source, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = source.CreateCommand(sql);
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = parameter });
        }

        var rows = new Dictionary<string, string>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[reader.GetString(0)] = reader.GetString(1);
        }

        return rows;
    }

    private static NpgsqlParameter TextArray(IEnumerable<string> values) =>
        new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = values.ToArray() };

    private static NpgsqlParameter Stamp(DateTime value) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(value) };

    private static NpgsqlParameter Int(int value) => new() { NpgsqlDbType = NpgsqlDbType.Integer, Value = value };

    private static NpgsqlParameter Text(string value) => new() { NpgsqlDbType = NpgsqlDbType.Text, Value = value };

    private const string CollectorStateRowsSql =
        "SELECT state_key, xmin::text || '|' || state_value || '|' || updated_at::text FROM collect.collector_state WHERE server_id = $1 ORDER BY 1";

    private static Task<Dictionary<string, string>> StateRowsAsync(NpgsqlDataSource source, int serverId, CancellationToken ct) =>
        SnapshotAsync(source, CollectorStateRowsSql, ct, serverId);

    private static string Xmin(string snapshotValue) => snapshotValue[..snapshotValue.IndexOf('|', StringComparison.Ordinal)];

    private static void AssertSameVersion(string expected, string actual) => Assert.Equal(expected, actual);

    private static void AssertNewVersion(string before, string after) => Assert.NotEqual(Xmin(before), Xmin(after));

    private static async Task AgeAsync(NpgsqlDataSource source, string table, string where, TimeSpan age, CancellationToken ct) =>
        await ExecAsync(source, $"UPDATE {table} SET updated_at = updated_at - make_interval(secs => {age.TotalSeconds.ToString(CultureInfo.InvariantCulture)}) WHERE {where}", ct);

    /* ---------------- collector_state ---------------- */

    [Fact]
    public async Task CollectorState_UnchangedRepeat_KeepsTheRowVersion_ChangedAndStaleStillWrite()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(source, new CollectorDeltaCalculator());

        var state = new Dictionary<string, string>(StringComparer.Ordinal) { ["k1"] = "v1", ["k2"] = "v2" };
        await runner.SaveCollectorStateAsync(StateServerId, "owner_x", state, ct);
        var first = await StateRowsAsync(source, StateServerId, ct);
        Assert.Equal(2, first.Count);

        /* An unchanged repeat inside the width writes nothing: same xmin, same stamp. */
        await runner.SaveCollectorStateAsync(StateServerId, "owner_x", state, ct);
        Assert.Equal(first, await StateRowsAsync(source, StateServerId, ct));

        /* The control: the statement as it was moves both versions. */
        await ExecAsync(source, DevCollectorStateSql, ct,
            Int(StateServerId), TextArray(["owner_x", "owner_x"]), TextArray(["k1", "k2"]), TextArray(["v1", "v2"]), Stamp(DateTime.UtcNow));
        var afterDev = await StateRowsAsync(source, StateServerId, ct);
        AssertNewVersion(first["k1"], afterDev["k1"]);
        AssertNewVersion(first["k2"], afterDev["k2"]);

        /* A changed value writes its own row and leaves the other alone. */
        await runner.SaveCollectorStateAsync(StateServerId, "owner_x", new Dictionary<string, string>(StringComparer.Ordinal) { ["k1"] = "v1b", ["k2"] = "v2" }, ct);
        var afterChange = await StateRowsAsync(source, StateServerId, ct);
        AssertNewVersion(afterDev["k1"], afterChange["k1"]);
        Assert.Contains("|v1b|", afterChange["k1"], StringComparison.Ordinal);
        AssertSameVersion(afterDev["k2"], afterChange["k2"]);

        /* A stamp inside the width is not refreshed. */
        await AgeAsync(source, "collect.collector_state", $"server_id = {StateServerId}", InsideWidth, ct);
        var aged = await StateRowsAsync(source, StateServerId, ct);
        await runner.SaveCollectorStateAsync(StateServerId, "owner_x", new Dictionary<string, string>(StringComparer.Ordinal) { ["k1"] = "v1b", ["k2"] = "v2" }, ct);
        Assert.Equal(aged, await StateRowsAsync(source, StateServerId, ct));

        /* A stamp past the width is written again with the same value, and the stamp moves to now. */
        await AgeAsync(source, "collect.collector_state", $"server_id = {StateServerId}", TimeSpan.FromSeconds(200), ct);
        var stale = await StateRowsAsync(source, StateServerId, ct);
        await runner.SaveCollectorStateAsync(StateServerId, "owner_x", new Dictionary<string, string>(StringComparer.Ordinal) { ["k1"] = "v1b", ["k2"] = "v2" }, ct);
        var refreshed = await StateRowsAsync(source, StateServerId, ct);
        AssertNewVersion(stale["k1"], refreshed["k1"]);
        AssertNewVersion(stale["k2"], refreshed["k2"]);
        var newest = (DateTime)(await ReadScalarAsync(source, $"SELECT min(updated_at) FROM collect.collector_state WHERE server_id = {StateServerId}", ct))!;
        Assert.True((DateTime.UtcNow - newest).Duration() < TimeSpan.FromMinutes(5), $"the refreshed stamp is naive UTC now, stored {newest:o}");
    }

    [Fact]
    public async Task OwnedCollectorState_UnchangedRepeat_KeepsTheRowVersion_ChangedValueWrites()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        Task SaveAsync(string value) => ExecAsync(source, DarlingCollectorRunner.SaveOwnedCollectorStateRowsSql, ct,
            Int(StateServerId), Text("owner_y"), TextArray(["a", "b"]), TextArray([value, "fixed"]), Stamp(DateTime.UtcNow));

        await SaveAsync("one");
        var first = await StateRowsAsync(source, StateServerId, ct);
        await SaveAsync("one");
        Assert.Equal(first, await StateRowsAsync(source, StateServerId, ct));

        await SaveAsync("two");
        var changed = await StateRowsAsync(source, StateServerId, ct);
        AssertNewVersion(first["a"], changed["a"]);
        AssertSameVersion(first["b"], changed["b"]);

        await AgeAsync(source, "collect.collector_state", $"server_id = {StateServerId}", PastWidth, ct);
        var stale = await StateRowsAsync(source, StateServerId, ct);
        await SaveAsync("two");
        var refreshed = await StateRowsAsync(source, StateServerId, ct);
        AssertNewVersion(stale["a"], refreshed["a"]);
        AssertNewVersion(stale["b"], refreshed["b"]);
    }

    /// <summary>
    /// The orphaned-key prune compares a row's <c>updated_at</c> with the newest database_states snapshot, and a stamp that moves less often must
    /// not change what it keeps: a database the snapshot lists is kept whatever its stamp, a row first written after the snapshot has a stamp
    /// newer than it and stays newer (an unchanged save does not move it backwards), and only a database that is in neither is pruned.
    /// </summary>
    [Fact]
    public async Task PruneOrphanedDatabaseState_KeepsEveryLiveKey_WhenUnchangedSavesLeaveTheStampOld()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(source, new CollectorDeltaCalculator());
        var (owner, prefix) = QueryStorePerDatabaseState.PrunableKeys.First();

        var newest = Naive(DateTime.UtcNow.AddMinutes(-30));
        foreach (var database in new[] { "live_a", "live_b" })
        {
            await ExecAsync(source,
                "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES (0, $1, $2, 'prune', $3, 5, 'ONLINE', false)",
                ct, Stamp(newest), Int(PruneServerId), Text(database));
        }

        /* The state rows as a long-running service leaves them: the two listed databases stamped before the snapshot but inside the refresh width
           (their values have not moved since, so the guard skips every rewrite and the stamp stays behind the snapshot), one database created
           after the snapshot, one dropped before it. */
        async Task StateAsync(string database, DateTime stamp) => await ExecAsync(source,
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, 'v', $4)",
            ct, Int(PruneServerId), Text(owner), Text(prefix + database), Stamp(stamp));
        await StateAsync("live_a", newest.AddMinutes(-20));
        await StateAsync("live_b", newest.AddMinutes(-25));
        await StateAsync("created_after", newest.AddMinutes(5));
        await StateAsync("dropped", newest.AddMinutes(-10));

        /* Each live key is saved again with its stored value: nothing is written, so no stamp moves. */
        var rows = new List<(string, string, string)> { (owner, prefix + "live_a", "v"), (owner, prefix + "live_b", "v"), (owner, prefix + "created_after", "v") };
        var before = await StateRowsAsync(source, PruneServerId, ct);
        await runner.SaveCollectorStateRowsAsync(PruneServerId, rows, ct);
        Assert.Equal(before, await StateRowsAsync(source, PruneServerId, ct));

        Assert.True(await runner.PruneOrphanedQueryStoreDatabaseStateAsync(PruneServerId, ct));

        var after = await StateRowsAsync(source, PruneServerId, ct);
        Assert.Equal(
            new[] { prefix + "created_after", prefix + "live_a", prefix + "live_b" },
            after.Keys.OrderBy(static key => key, StringComparer.Ordinal).ToArray());
    }

    /* ---------------- PgAlertStateStore ---------------- */

    private const string WatermarkRowsSql =
        "SELECT metric_name, xmin::text || '|' || watermark::text || '|' || COALESCE(watermark_time::text, '-') || '|' || updated_at::text FROM config_edge_trigger_watermarks WHERE server_id = $1 ORDER BY 1";

    private static Task<Dictionary<string, string>> WatermarkRowsAsync(NpgsqlDataSource source, CancellationToken ct) =>
        SnapshotAsync(source, WatermarkRowsSql, ct, int.Parse(AlertServerKey, CultureInfo.InvariantCulture));

    /// <summary>An empty answer means the store has no row. A store that cannot be read throws, so the caller can try again.</summary>
    [Fact]
    public async Task IncidentOccurrences_AFailedRead_Throws_AndTheNextReadReturnsTheSavedRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new PgAlertStateStore(source);
        var at = new DateTime(2026, 7, 1, 6, 0, 0);
        await store.SaveIncidentOccurrencesAsync(AlertServerKey, "Owed Clears",
            new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal) { ["clear"] = new(1, 1, at, at) });

        await ExecAsync(source, "ALTER TABLE config.incident_occurrences RENAME TO incident_occurrences_away", ct);
        await Assert.ThrowsAsync<PostgresException>(() => store.LoadIncidentOccurrencesAsync(AlertServerKey, "Owed Clears"));

        await ExecAsync(source, "ALTER TABLE config.incident_occurrences_away RENAME TO incident_occurrences", ct);
        Assert.Equal("clear", Assert.Single(await store.LoadIncidentOccurrencesAsync(AlertServerKey, "Owed Clears")).Key);
    }

    [Fact]
    public async Task UnannouncedPairs_RepeatedSet_KeepsRowVersions_OneStatementForTheSet_StaleStampWrites()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new PgAlertStateStore(source);
        var prefix = PgAlertStateStore.UnannouncedPairMetricPrefix;
        var serverId = int.Parse(AlertServerKey, CultureInfo.InvariantCulture);

        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["pair_a", "pair_b"]);
        var first = await WatermarkRowsAsync(source, ct);
        Assert.Equal(new[] { prefix + "pair_a", prefix + "pair_b" }, first.Keys.ToArray());

        /* The same set again writes no row. */
        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["pair_a", "pair_b"]);
        Assert.Equal(first, await WatermarkRowsAsync(source, ct));

        /* The control: the per-pair statement as it was moves an unchanged pair's version. */
        await ExecAsync(source, DevPairSql, ct, Int(serverId), Text(prefix + "pair_a"), Stamp(DateTime.UtcNow));
        var afterDev = await WatermarkRowsAsync(source, ct);
        AssertNewVersion(first[prefix + "pair_a"], afterDev[prefix + "pair_a"]);

        /* A new pair writes only itself, and a pair that left the set is forgotten. */
        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["pair_a", "pair_b", "pair_c"]);
        var withC = await WatermarkRowsAsync(source, ct);
        Assert.Equal(3, withC.Count);
        AssertSameVersion(afterDev[prefix + "pair_a"], withC[prefix + "pair_a"]);
        AssertSameVersion(afterDev[prefix + "pair_b"], withC[prefix + "pair_b"]);
        Assert.Equal(prefix + "pair_c", Assert.Single(withC.Keys.Except(afterDev.Keys)));

        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["pair_a"]);
        var onlyA = await WatermarkRowsAsync(source, ct);
        Assert.Equal(new[] { prefix + "pair_a" }, onlyA.Keys.ToArray());
        AssertSameVersion(withC[prefix + "pair_a"], onlyA[prefix + "pair_a"]);

        /* An empty set clears them all. */
        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, []);
        Assert.Empty(await WatermarkRowsAsync(source, ct));

        /* A stamp inside the width is left alone, one past it is written again. */
        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["pair_a"]);
        await AgeAsync(source, "config_edge_trigger_watermarks", $"server_id = {serverId}", InsideWidth, ct);
        var inside = await WatermarkRowsAsync(source, ct);
        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["pair_a"]);
        Assert.Equal(inside, await WatermarkRowsAsync(source, ct));

        await AgeAsync(source, "config_edge_trigger_watermarks", $"server_id = {serverId}", TimeSpan.FromSeconds(200), ct);
        var stale = await WatermarkRowsAsync(source, ct);
        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["pair_a"]);
        AssertNewVersion(stale[prefix + "pair_a"], (await WatermarkRowsAsync(source, ct))[prefix + "pair_a"]);
    }

    [Fact]
    public async Task EdgeTriggerWatermark_UnchangedRepeat_KeepsTheRowVersion_ChangedShapeAndStaleStampWrite()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new PgAlertStateStore(source);
        var serverId = int.Parse(AlertServerKey, CultureInfo.InvariantCulture);
        const string metric = "Blocking Events";

        await store.SaveEdgeTriggerWatermarkAsync(AlertServerKey, metric, 3);
        var first = await WatermarkRowsAsync(source, ct);
        await store.SaveEdgeTriggerWatermarkAsync(AlertServerKey, metric, 3);
        Assert.Equal(first, await WatermarkRowsAsync(source, ct));

        await ExecAsync(source, DevEdgeSql, ct, Int(serverId), Text(metric), Int(3), Stamp(DateTime.UtcNow));
        var afterDev = await WatermarkRowsAsync(source, ct);
        AssertNewVersion(first[metric], afterDev[metric]);

        await store.SaveEdgeTriggerWatermarkAsync(AlertServerKey, metric, 4);
        var changed = await WatermarkRowsAsync(source, ct);
        AssertNewVersion(afterDev[metric], changed[metric]);
        Assert.Contains("|4|-|", changed[metric], StringComparison.Ordinal);

        /* A row that carries a time is a different shape for a count watermark: it is written back to NULL. */
        await ExecAsync(source, $"UPDATE config_edge_trigger_watermarks SET watermark_time = now() AT TIME ZONE 'UTC' WHERE server_id = {serverId}", ct);
        var shaped = await WatermarkRowsAsync(source, ct);
        await store.SaveEdgeTriggerWatermarkAsync(AlertServerKey, metric, 4);
        var reset = await WatermarkRowsAsync(source, ct);
        AssertNewVersion(shaped[metric], reset[metric]);
        Assert.Contains("|4|-|", reset[metric], StringComparison.Ordinal);

        await AgeAsync(source, "config_edge_trigger_watermarks", $"server_id = {serverId}", InsideWidth, ct);
        var inside = await WatermarkRowsAsync(source, ct);
        await store.SaveEdgeTriggerWatermarkAsync(AlertServerKey, metric, 4);
        Assert.Equal(inside, await WatermarkRowsAsync(source, ct));

        await AgeAsync(source, "config_edge_trigger_watermarks", $"server_id = {serverId}", TimeSpan.FromSeconds(200), ct);
        var stale = await WatermarkRowsAsync(source, ct);
        await store.SaveEdgeTriggerWatermarkAsync(AlertServerKey, metric, 4);
        AssertNewVersion(stale[metric], (await WatermarkRowsAsync(source, ct))[metric]);
    }

    [Fact]
    public async Task FailedJobWatermark_UnchangedRepeat_KeepsTheRowVersion_ChangedTimeAndStaleStampWrite()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new PgAlertStateStore(source);
        var serverId = int.Parse(AlertServerKey, CultureInfo.InvariantCulture);
        const string metric = "Failed Agent Job";
        var runTime = Naive(BaseTime);

        await store.SaveFailedJobWatermarkAsync(AlertServerKey, new FailedJobWatermark(runTime));
        var first = await WatermarkRowsAsync(source, ct);
        await store.SaveFailedJobWatermarkAsync(AlertServerKey, new FailedJobWatermark(runTime));
        Assert.Equal(first, await WatermarkRowsAsync(source, ct));
        Assert.Equal(new FailedJobWatermark(runTime), (await store.LoadFailedJobWatermarkAsync(AlertServerKey))!.Value);

        await ExecAsync(source, DevFailedJobSql, ct, Int(serverId), Text(metric), Stamp(runTime), Stamp(DateTime.UtcNow));
        var afterDev = await WatermarkRowsAsync(source, ct);
        AssertNewVersion(first[metric], afterDev[metric]);

        await store.SaveFailedJobWatermarkAsync(AlertServerKey, new FailedJobWatermark(runTime.AddMinutes(7), 42));
        var changed = await WatermarkRowsAsync(source, ct);
        AssertNewVersion(afterDev[metric], changed[metric]);
        Assert.Equal(new FailedJobWatermark(runTime.AddMinutes(7), 42), (await store.LoadFailedJobWatermarkAsync(AlertServerKey))!.Value);

        await AgeAsync(source, "config_edge_trigger_watermarks", $"server_id = {serverId}", PastWidth, ct);
        var stale = await WatermarkRowsAsync(source, ct);
        await store.SaveFailedJobWatermarkAsync(AlertServerKey, new FailedJobWatermark(runTime.AddMinutes(7), 42));
        var restamped = await WatermarkRowsAsync(source, ct);
        AssertNewVersion(stale[metric], restamped[metric]);

        /* The same time with another row id is a changed row. */
        await store.SaveFailedJobWatermarkAsync(AlertServerKey, new FailedJobWatermark(runTime.AddMinutes(7), 43));
        AssertNewVersion(restamped[metric], (await WatermarkRowsAsync(source, ct))[metric]);
        Assert.Equal(43, (await store.LoadFailedJobWatermarkAsync(AlertServerKey))!.Value.InstanceId);
    }

    /* ---------------- unannounced pairs: a name that is in the set twice ---------------- */

    /// <summary>Records every insert and update of <c>config_edge_trigger_watermarks</c> as <c>OP name</c>, so "written once" is a count of
    /// writes and not an inference from the row that is left.</summary>
    private static async Task InstallWatermarkWriteProbeAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await ExecAsync(source, "CREATE TABLE public.watermark_write_probe (metric_name text NOT NULL, op text NOT NULL)", ct);
        await ExecAsync(source,
            "CREATE FUNCTION public.watermark_write_probe_fn() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN "
            + "INSERT INTO public.watermark_write_probe VALUES (NEW.metric_name, TG_OP); RETURN NEW; END $f$", ct);
        await ExecAsync(source,
            "CREATE TRIGGER watermark_write_probe AFTER INSERT OR UPDATE ON config_edge_trigger_watermarks "
            + "FOR EACH ROW EXECUTE FUNCTION public.watermark_write_probe_fn()", ct);
    }

    private static async Task<string[]> WatermarkWritesAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var command = source.CreateCommand("SELECT op || ' ' || metric_name FROM public.watermark_write_probe");
        var writes = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            writes.Add(reader.GetString(0));
        }

        writes.Sort(StringComparer.Ordinal);
        return writes.ToArray();
    }

    /// <summary>
    /// The set handed to <c>ReplaceUnannouncedPairsAsync</c> is a collection, so a name can be in it twice. The pairs are written by one
    /// INSERT ... ON CONFLICT DO UPDATE over all of them, and PostgreSQL refuses a statement whose rows reach the same key twice ("cannot
    /// affect row a second time"). The store logs that and returns, so the forget statement after it never runs. A duplicate whose row is
    /// absent is inserted once and the pair that left the set is forgotten in the same call.
    /// </summary>
    [Fact]
    public async Task UnannouncedPairs_NameTwiceInTheSet_RowAbsent_IsInsertedOnce_AndTheForgetStatementStillRuns()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new PgAlertStateStore(source);
        var prefix = PgAlertStateStore.UnannouncedPairMetricPrefix;

        /* An earlier call left one pair that the next set drops and one that stays. */
        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["gone", "stays"]);
        var before = await WatermarkRowsAsync(source, ct);
        Assert.Equal(new[] { prefix + "gone", prefix + "stays" }, before.Keys.OrderBy(static key => key, StringComparer.Ordinal).ToArray());
        await InstallWatermarkWriteProbeAsync(source, ct);

        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["dup", "stays", "dup"]);

        var after = await WatermarkRowsAsync(source, ct);
        Assert.Equal(new[] { prefix + "dup", prefix + "stays" }, after.Keys.OrderBy(static key => key, StringComparer.Ordinal).ToArray());
        Assert.Contains("|1|-|", after[prefix + "dup"], StringComparison.Ordinal);
        AssertSameVersion(before[prefix + "stays"], after[prefix + "stays"]);
        Assert.Equal(new[] { "INSERT " + prefix + "dup" }, await WatermarkWritesAsync(source, ct));
    }

    /// <summary>The same duplicate with the row stale: both copies pass the stamp filter, so the row is stamped once and the pair that left
    /// the set is forgotten.</summary>
    [Fact]
    public async Task UnannouncedPairs_NameTwiceInTheSet_RowStale_IsStampedOnce_AndTheForgetStatementStillRuns()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new PgAlertStateStore(source);
        var prefix = PgAlertStateStore.UnannouncedPairMetricPrefix;
        var serverId = int.Parse(AlertServerKey, CultureInfo.InvariantCulture);
        var stampSql = $"SELECT updated_at FROM config_edge_trigger_watermarks WHERE server_id = {serverId} AND metric_name = '{prefix}dup'";

        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["dup", "gone"]);
        await AgeAsync(source, "config_edge_trigger_watermarks", $"server_id = {serverId}", PastWidth, ct);
        var stale = await WatermarkRowsAsync(source, ct);
        var staleStamp = (DateTime)(await ReadScalarAsync(source, stampSql, ct))!;
        await InstallWatermarkWriteProbeAsync(source, ct);

        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["dup", "dup"]);

        var after = await WatermarkRowsAsync(source, ct);
        Assert.Equal(new[] { prefix + "dup" }, after.Keys.ToArray());
        AssertNewVersion(stale[prefix + "dup"], after[prefix + "dup"]);
        var refreshedStamp = (DateTime)(await ReadScalarAsync(source, stampSql, ct))!;
        Assert.True(refreshedStamp > staleStamp.AddSeconds(PgAlertStateStore.StampRefreshSeconds),
            $"the stamp moved from {staleStamp:o} to {refreshedStamp:o}, more than the {PgAlertStateStore.StampRefreshSeconds} second width");
        Assert.Equal(new[] { "UPDATE " + prefix + "dup" }, await WatermarkWritesAsync(source, ct));
    }

    /// <summary>
    /// The names are made distinct with <see cref="StringComparer.Ordinal"/>, which keeps them apart the way the key does: the primary key is
    /// <c>(server_id, metric_name)</c> over a <c>text</c> column with no collation of its own, so the database's deterministic collation
    /// compares byte for byte and two names that differ only in case are two rows. A repeat of one of them is still one write.
    /// </summary>
    [Fact]
    public async Task UnannouncedPairs_RepeatedNameCollapses_ButNamesThatDifferOnlyInCaseStayTwoRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new PgAlertStateStore(source);
        var prefix = PgAlertStateStore.UnannouncedPairMetricPrefix;
        await InstallWatermarkWriteProbeAsync(source, ct);

        await store.ReplaceUnannouncedPairsAsync(AlertServerKey, ["Case_Pair", "case_pair", "Case_Pair"]);

        var rows = await WatermarkRowsAsync(source, ct);
        Assert.Equal(new[] { prefix + "Case_Pair", prefix + "case_pair" }, rows.Keys.OrderBy(static key => key, StringComparer.Ordinal).ToArray());
        Assert.Equal(new[] { "INSERT " + prefix + "Case_Pair", "INSERT " + prefix + "case_pair" }, await WatermarkWritesAsync(source, ct));
    }

    /* ---------------- query_stats summary and procedure totals ---------------- */

    private static Task PlantQueryStatsAsync(NpgsqlDataSource source, CancellationToken ct, string database, long elapsed) =>
        ExecAsync(source,
            @"INSERT INTO collect.query_stats
                  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                   query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
                   delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
                   min_dop, max_dop, sample_interval_seconds)
              VALUES ($1, $2, $3, 'summary', $4, $5, '0xP', '0xS', '0xL', 'SELECT 1', decode('00', 'hex'), 10, $6, $6, 100, 0, 0, 1, $6, 1, $6, 1, 1, 1200)",
            ct, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = CollectionIdGenerator.Next() }, Stamp(BaseTime), Int(SummaryServerId),
            Text(database), Text(Guid.NewGuid().ToString("N")), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = elapsed });

    private static Task PlantProcedureStatsAsync(NpgsqlDataSource source, CancellationToken ct, string database, long elapsed) =>
        ExecAsync(source,
            @"INSERT INTO collect.procedure_stats
                  (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                   delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
              VALUES ($1, $2, $3, 'totals', $4, 'dbo', $5, $5, 1, $6, 5, 1200)",
            ct, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = CollectionIdGenerator.Next() }, Stamp(BaseTime), Int(SummaryServerId),
            Text(database), Text(Guid.NewGuid().ToString("N")), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = elapsed });

    private static async Task<int> InTransactionAsync(NpgsqlDataSource source, Func<NpgsqlConnection, NpgsqlTransaction, Task<int>> work, CancellationToken ct)
    {
        await using var connection = await source.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var result = await work(connection, transaction);
        await transaction.CommitAsync(ct);
        return result;
    }

    [Fact]
    public async Task QueryStatsSummary_ReattemptWritesNothing_LateBatchWritesOnlyTheChangedDatabase()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        const string rowsSql =
            "SELECT COALESCE(database_name, '<null>'), xmin::text || '|' || n::text || '|' || sum_elapsed::text FROM collect.query_stats_collection WHERE server_id = $1 ORDER BY 1";
        Task<int> UpsertAsync() => InTransactionAsync(source, (connection, transaction) =>
            QueryStatsCollectionSummary.UpsertBatchAsync(connection, transaction, SummaryServerId, BaseTime, 3, 30, null, ct), ct);

        await PlantQueryStatsAsync(source, ct, "DbA", 100);
        await PlantQueryStatsAsync(source, ct, "DbA", 200);
        await PlantQueryStatsAsync(source, ct, "DbB", 400);

        Assert.Equal(2, await UpsertAsync());
        var first = await SnapshotAsync(source, rowsSql, ct, SummaryServerId);
        Assert.Contains("|2|300", first["DbA"], StringComparison.Ordinal);

        /* A re-attempt recomputes the same values and writes no row. */
        Assert.Equal(0, await UpsertAsync());
        Assert.Equal(first, await SnapshotAsync(source, rowsSql, ct, SummaryServerId));

        /* The control: the statement as it was rewrites both. */
        await ExecAsync(source, DevQueryStatsSummarySql, ct, Int(SummaryServerId), Stamp(BaseTime));
        var afterDev = await SnapshotAsync(source, rowsSql, ct, SummaryServerId);
        AssertNewVersion(first["DbA"], afterDev["DbA"]);
        AssertNewVersion(first["DbB"], afterDev["DbB"]);

        /* A late batch that adds a row to one database writes that database only. */
        await PlantQueryStatsAsync(source, ct, "DbA", 50);
        Assert.Equal(1, await UpsertAsync());
        var late = await SnapshotAsync(source, rowsSql, ct, SummaryServerId);
        AssertNewVersion(afterDev["DbA"], late["DbA"]);
        Assert.Contains("|3|350", late["DbA"], StringComparison.Ordinal);
        AssertSameVersion(afterDev["DbB"], late["DbB"]);
    }

    [Fact]
    public async Task ProcedureTotals_ReattemptWritesNothing_LateBatchWritesOnlyTheChangedDatabase()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live bookkeeping test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        const string rowsSql =
            "SELECT COALESCE(database_name, '<null>'), xmin::text || '|' || row_count::text || '|' || total_elapsed_time::text FROM collect.procedure_stats_totals WHERE server_id = $1 ORDER BY 1";
        Task<int> UpsertAsync() => InTransactionAsync(source, (connection, transaction) =>
            ProcedureStatsTotalsWriter.UpsertBatchAsync(connection, transaction, SummaryServerId, BaseTime, 3, 30, null, ct), ct);

        await PlantProcedureStatsAsync(source, ct, "DbA", 100);
        await PlantProcedureStatsAsync(source, ct, "DbA", 200);
        await PlantProcedureStatsAsync(source, ct, "DbB", 400);

        Assert.Equal(2, await UpsertAsync());
        var first = await SnapshotAsync(source, rowsSql, ct, SummaryServerId);
        Assert.Contains("|2|300", first["DbA"], StringComparison.Ordinal);

        Assert.Equal(0, await UpsertAsync());
        Assert.Equal(first, await SnapshotAsync(source, rowsSql, ct, SummaryServerId));

        await ExecAsync(source, DevProcedureTotalsSql, ct, Int(SummaryServerId), Stamp(BaseTime));
        var afterDev = await SnapshotAsync(source, rowsSql, ct, SummaryServerId);
        AssertNewVersion(first["DbA"], afterDev["DbA"]);
        AssertNewVersion(first["DbB"], afterDev["DbB"]);

        await PlantProcedureStatsAsync(source, ct, "DbA", 50);
        Assert.Equal(1, await UpsertAsync());
        var late = await SnapshotAsync(source, rowsSql, ct, SummaryServerId);
        AssertNewVersion(afterDev["DbA"], late["DbA"]);
        Assert.Contains("|3|350", late["DbA"], StringComparison.Ordinal);
        AssertSameVersion(afterDev["DbB"], late["DbB"]);
    }

    private static async Task<object?> ReadScalarAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        return await command.ExecuteScalarAsync(ct);
    }
}
