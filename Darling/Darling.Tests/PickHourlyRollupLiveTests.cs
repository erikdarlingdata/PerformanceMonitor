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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes a continuous aggregate. */
/// <summary>
/// #11213, rung V357: the high-impact sample lookup reads the pick rollup (<see cref="PickHourlyRollup"/>) for the span's whole hours below its ceiling.
/// <see cref="DarlingFinOpsHighImpactReader.HighImpactSampleLookupSql"/> (the raw statement) is the oracle. Over one seed, seeded through the real
/// table with the rollup refreshed by <c>refresh_continuous_aggregate</c>, the rollup statement returns the oracle's rows, including full ties on
/// (execution count, time, creation time) for the text pick and on (execution count, time) for the plan pick, an inline plan and a span that starts
/// mid-hour. A rollup that does not cover the span, or a store without it, runs the raw statement.
/// </summary>
public sealed class PickHourlyRollupLiveTests
{
    private const int ServerId = -1121304;
    private const string ServerName = "a11213-pick-rollup";
    private const int OtherServerId = -1148301;
    private const string OtherServerName = "a11483-pick-rollup-other";
    private const string View = PickHourlyRollup.View;

    private static readonly DateTime Now = At(12, 10, 20);
    private static readonly DateTime RollupFrom = At(5, 0, 0);
    private static readonly DateTime Ceiling = At(12, 9, 0);

    private static DateTime At(int day, int hour, int minute) => new(2026, 1, day, hour, minute, 0, DateTimeKind.Unspecified);

    private static byte[] D(string payload) => PayloadDimensions.Digest(payload);

    private sealed record Picked(string Hash, string? Sample, string? Full, string? Plan, string? PlanGzHex);

    /// <summary>The rollup refreshed to the ceiling: both statements answer the same rows, over a window whose span starts mid-hour and over one that starts mid-hour later in the day.</summary>
    [Fact]
    public Task WithTheRollupRefreshed_TheRollupStatementReturnsTheRawStatementsRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, RollupFrom, Ceiling, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            foreach (var cutoff in new[] { Now.AddHours(-168), At(12, 5, 35) })
            {
                var spanStart = DarlingFinOpsHighImpactReader.SpanStart(cutoff, Now);
                var ceiling = await DarlingFinOpsHighImpactReader.ResolvePickRollupCeilingAsync(source, null, spanStart, 60, ct);
                /* TimescaleDB ends the materialization at the last bucket that holds data below the refresh end (12th 06:15 is the last such row), so the ceiling is the hour after it. */
                Assert.Equal(At(12, 7, 0), ceiling);
                Assert.Equal(DarlingFinOpsHighImpactReader.HighImpactSampleLookupSqlForPickRollup, DarlingFinOpsHighImpactReader.SampleLookupSqlFor(ceiling));

                var raw = await RunAsync(source, DarlingFinOpsHighImpactReader.HighImpactSampleLookupSql, cutoff, null, ct);
                var rolled = await RunAsync(source, DarlingFinOpsHighImpactReader.HighImpactSampleLookupSqlForPickRollup, cutoff, ceiling, ct);
                Assert.Equal(raw, rolled);

                if (cutoff < At(12, 0, 0))
                {
                    var byHash = rolled.ToDictionary(r => r.Hash);
                    /* Full ties: the text with the smaller text, the plan with the smaller plan, as the raw statement's last tie key says. */
                    Assert.Equal("aa tie", byHash["0xTIE"].Full);
                    Assert.Equal("<P1/>", byHash["0xTIE"].Plan);
                    /* A dimension digest tie: the smaller text digest, the larger plan digest. */
                    var texts = new[] { "dig text one", "dig text two" };
                    Assert.Equal(texts.OrderBy(t => Convert.ToHexString(D(t)), StringComparer.Ordinal).First(), byHash["0xDIGTIE"].Full);
                    var plans = new[] { "<DP1/>", "<DP2/>" };
                    Assert.Equal(plans.OrderByDescending(t => Convert.ToHexString(D(t)), StringComparer.Ordinal).First(), PlanText(byHash["0xDIGTIE"]));
                    /* The first partial hour is read from raw: the 10:05 row, before the span start, is not the pick. */
                    Assert.Equal("edge after", byHash["0xEDGE"].Full);
                    /* A row at or past the ceiling that is busier than the rollup's best wins, and one that is quieter does not. */
                    Assert.Equal("tail busier", byHash["0xTAIL"].Full);
                    Assert.Equal("interior busier", byHash["0xINTERIOR"].Full);
                    /* A hash with no row in the span falls back to its last hour. */
                    Assert.Equal("old text", byHash["0xOLD"].Full);
                    Assert.Equal("<InlinePlan busy/>", byHash["0xINLINE"].Plan);
                    /* Two inline rows of one instant with different counts: the busier row, not the alphabetically smaller one, and an empty inline row without a digest is no pick at all. */
                    Assert.Equal("zz busy", byHash["0xINLTIE"].Full);
                    Assert.Equal("<PZ busy/>", byHash["0xINLTIE"].Plan);
                    /* Equal counts, different plan creation times: the newer plan creation. */
                    Assert.Equal("zz newer", byHash["0xINLCREATE"].Full);
                }
            }
        });

    /// <summary>The rollup holds the span's interior hours: the raw rows of an interior hour are gone and the rollup statement still answers from the dimension rows its pick names, where the raw statement finds nothing.</summary>
    [Fact]
    public Task TheRollupStatementReadsTheRollupForTheInteriorHours() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, RollupFrom, Ceiling, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE server_id = $1 AND query_hash = '0xDIGONLY'", ServerId);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var cutoff = Now.AddHours(-168);
            var ceiling = await DarlingFinOpsHighImpactReader.ResolvePickRollupCeilingAsync(source, null, DarlingFinOpsHighImpactReader.SpanStart(cutoff, Now), 60, ct);
            Assert.NotNull(ceiling);
            var rolled = await RunAsync(source, DarlingFinOpsHighImpactReader.HighImpactSampleLookupSqlForPickRollup, cutoff, ceiling, ct);
            var onlyRollup = rolled.Single(r => r.Hash == "0xDIGONLY");
            Assert.Equal("digest only text", onlyRollup.Full);
            Assert.Equal("<DigestOnlyPlan/>", PlanText(onlyRollup));

            var raw = await RunAsync(source, DarlingFinOpsHighImpactReader.HighImpactSampleLookupSql, cutoff, null, ct);
            Assert.Null(raw.Single(r => r.Hash == "0xDIGONLY").Full);
        });

    /// <summary>
    /// #11483: a second server's rollup rows share every kept hash and outrank the first server's on every key of the pick (execution count, collection time, plan creation
    /// time), so a read of the rollup that does not stay on its own server returns the other server's picks, which the lookup then cannot find among its own raw rows.
    /// The first server's lookup returns the rows the raw statement returns for it, and none of the other server's text or plans.
    /// </summary>
    [Fact]
    public Task TheRollupStatementReadsOnlyTheServersOwnPicks_WhenAnotherServerSharesTheHashes() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            foreach (var (hash, _) in Hashes)
            {
                await PlantAsync(connection, ct, At(12, 6, 45), hash, 1000, "other server text", null, "<OtherServerPlan/>", null, At(12, 0, 0), OtherServerId, OtherServerName);
            }

            await RefreshAsync(connection, RollupFrom, Ceiling, ct);
            Assert.True(await RollupRowsOfServerAsync(connection, OtherServerId, ct) >= Hashes.Length, "the rollup holds the other server's picks for every kept hash");
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var cutoff = Now.AddHours(-168);
            var ceiling = await DarlingFinOpsHighImpactReader.ResolvePickRollupCeilingAsync(source, null, DarlingFinOpsHighImpactReader.SpanStart(cutoff, Now), 60, ct);
            Assert.Equal(At(12, 7, 0), ceiling);

            var raw = await RunAsync(source, DarlingFinOpsHighImpactReader.HighImpactSampleLookupSql, cutoff, null, ct);
            var rolled = await RunAsync(source, DarlingFinOpsHighImpactReader.HighImpactSampleLookupSqlForPickRollup, cutoff, ceiling, ct);
            Assert.Equal(raw, rolled);
            Assert.DoesNotContain(rolled, r => r.Full == "other server text" || r.Plan == "<OtherServerPlan/>");
            var byHash = rolled.ToDictionary(r => r.Hash);
            Assert.Equal("aa tie", byHash["0xTIE"].Full);
            Assert.Equal("<P1/>", byHash["0xTIE"].Plan);
            Assert.Equal("old text", byHash["0xOLD"].Full);
        });

    /// <summary>A rollup that has not reached the hour after the one holding the span start, or holds nothing, has no ceiling: the raw statement is the one that runs, and it answers.</summary>
    [Fact]
    public Task WithTheRollupNotCoveringTheSpan_TheRawStatementRuns() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = Now.AddHours(-168);
            var spanStart = DarlingFinOpsHighImpactReader.SpanStart(cutoff, Now);

            /* Empty: no materialization yet. */
            Assert.Null(await DarlingFinOpsHighImpactReader.ResolvePickRollupCeilingAsync(source, null, spanStart, 60, ct));

            /* Refreshed up to the hour that holds the span start (11th 10:00): none of the span's whole hours is in the rollup. */
            await RefreshAsync(connection, RollupFrom, At(11, 10, 0), ct);
            var ceiling = await DarlingFinOpsHighImpactReader.ResolvePickRollupCeilingAsync(source, null, spanStart, 60, ct);
            Assert.Null(ceiling);
            Assert.Equal(DarlingFinOpsHighImpactReader.HighImpactSampleLookupSql, DarlingFinOpsHighImpactReader.SampleLookupSqlFor(ceiling));
            var answered = await RunAsync(source, DarlingFinOpsHighImpactReader.SampleLookupSqlFor(ceiling), cutoff, ceiling, ct);
            Assert.Equal("aa tie", answered.Single(r => r.Hash == "0xTIE").Full);

            /* A route that ends before the rollup does caps the ceiling: the hours between are read from raw. */
            await RefreshAsync(connection, RollupFrom, Ceiling, ct);
            var route = new DarlingFinOpsHighImpactReader.HighImpactRoute("collect.query_stats_io_hourly AS f", At(5, 0, 0), At(12, 5, 0));
            Assert.Equal(At(12, 5, 0), await DarlingFinOpsHighImpactReader.ResolvePickRollupCeilingAsync(source, route, spanStart, 60, ct));
            var capped = await RunAsync(source, DarlingFinOpsHighImpactReader.HighImpactSampleLookupSqlForPickRollup, cutoff, At(12, 5, 0), ct);
            Assert.Equal(await RunAsync(source, DarlingFinOpsHighImpactReader.HighImpactSampleLookupSql, cutoff, null, ct), capped);
        });

    /// <summary>A store without the aggregate (no TimescaleDB, or a rung not applied): no ceiling and no error, and the raw statement answers.</summary>
    [Fact]
    public Task WithoutTheAggregate_TheRawStatementRuns_WithNoError() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DROP MATERIALIZED VIEW collect.{View}");
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = Now.AddHours(-168);

            var ceiling = await DarlingFinOpsHighImpactReader.ResolvePickRollupCeilingAsync(source, null, DarlingFinOpsHighImpactReader.SpanStart(cutoff, Now), 60, ct);
            Assert.Null(ceiling);
            var answered = await RunAsync(source, DarlingFinOpsHighImpactReader.SampleLookupSqlFor(ceiling), cutoff, ceiling, ct);
            Assert.Equal("aa tie", answered.Single(r => r.Hash == "0xTIE").Full);
        });

    /// <summary>The ensure sweep gives the aggregate the grant rollup's refresh policy (one day back, one hour end offset and schedule), a 3 day retention and no compression.</summary>
    [Fact]
    public Task TheAggregate_IsMaterializedOnly_WithItsRefreshPolicyAndThreeDayRetention() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            async Task<T> ScalarAsync<T>(string sql)
            {
                await using var command = new NpgsqlCommand(sql, connection);
                return (T)(await command.ExecuteScalarAsync(ct))!;
            }

            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Startup, ct);
            Assert.True(await ScalarAsync<bool>(
                $"SELECT materialized_only FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{View}'"));
            await using (var refresh = new NpgsqlCommand(
                "SELECT schedule_interval::text, config->>'start_offset', config->>'end_offset' FROM timescaledb_information.jobs " +
                $"WHERE hypertable_schema = 'collect' AND hypertable_name = '{View}' AND proc_name = 'policy_refresh_continuous_aggregate'", connection))
            await using (var reader = await refresh.ExecuteReaderAsync(ct))
            {
                Assert.True(await reader.ReadAsync(ct), "the aggregate has its refresh policy");
                Assert.Equal("01:00:00", reader.GetString(0));
                Assert.Equal("1 day", reader.GetString(1));
                Assert.Equal("01:00:00", reader.GetString(2));
            }

            Assert.True(await ScalarAsync<bool>(
                "SELECT (config->>'drop_after')::interval = interval '3 days' FROM timescaledb_information.jobs " +
                $"WHERE hypertable_schema = 'collect' AND hypertable_name = '{View}' AND proc_name = 'policy_retention'"), "retention is 3 days");
            Assert.Equal(0L, await ScalarAsync<long>(
                $"SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = '{View}' AND proc_name = 'policy_compression'"));
        });

    private static string? PlanText(Picked row) => row.Plan ?? (row.PlanGzHex is null ? null : PayloadDimensions.ResolveContent(null, Convert.FromHexString(row.PlanGzHex)));

    private static async Task<Picked[]> RunAsync(NpgsqlDataSource source, string sql, DateTime cutoff, DateTime? pickCeiling, CancellationToken ct)
    {
        var kept = Hashes.Select(h => new HighImpactQuery { QueryHash = h.Hash, LastHourUtc = h.LastHour }).ToList();
        await using var command = source.CreateCommand(sql);
        command.CommandTimeout = 60;
        DarlingFinOpsHighImpactReader.BindSampleLookup(command, ServerId, cutoff, Now, kept, pickCeiling);
        var rows = new List<Picked>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Picked(
                reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3), reader.IsDBNull(4) ? null : Convert.ToHexString(reader.GetFieldValue<byte[]>(4))));
        }

        return rows.ToArray();
    }

    private static readonly (string Hash, DateTime? LastHour)[] Hashes =
    {
        ("0xTIE", At(12, 2, 0)), ("0xDIGTIE", At(12, 3, 0)), ("0xEDGE", At(11, 10, 0)), ("0xTAIL", At(12, 9, 0)), ("0xINTERIOR", At(12, 9, 0)),
        ("0xOLD", At(11, 9, 0)), ("0xINLINE", At(12, 4, 0)), ("0xDIGONLY", At(12, 1, 0)), ("0xNOLAST", null),
        ("0xINLTIE", At(12, 5, 0)), ("0xINLCREATE", At(12, 5, 0)),
    };

    /// <summary>
    /// One seed for every case. The sample span of the 168 hour window starts at 11th 10:20. The rollup is refreshed to 12th 09:00.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var old = At(1, 0, 0);

        /* Full tie in an interior hour: same execution count, collection time and creation time, two inline texts and two inline plans. */
        await PlantAsync(c, ct, At(12, 2, 10), "0xTIE", 7, "zz tie", null, "<P2/>", null, old);
        await PlantAsync(c, ct, At(12, 2, 10), "0xTIE", 7, "aa tie", null, "<P1/>", null, old);
        await PlantAsync(c, ct, At(12, 2, 20), "0xTIE", 3, "quiet tie", null, "<P0/>", null, old);

        /* A tie between two dimension digests, text and plan. */
        await DimAsync(c, ct, "dig text one", "dig text two", "<DP1/>", "<DP2/>", "digest only text", "<DigestOnlyPlan/>");
        await PlantAsync(c, ct, At(12, 3, 10), "0xDIGTIE", 4, null, D("dig text one"), null, D("<DP1/>"), old);
        await PlantAsync(c, ct, At(12, 3, 10), "0xDIGTIE", 4, null, D("dig text two"), null, D("<DP2/>"), old);

        /* The span's first partial hour: the 10:05 row is before the span start and busier, the 10:40 row is the pick. A later quiet row sits in the rollup. */
        await PlantAsync(c, ct, At(11, 10, 5), "0xEDGE", 100, "edge before", null, "<EB/>", null, old);
        await PlantAsync(c, ct, At(11, 10, 40), "0xEDGE", 3, "edge after", null, "<EA/>", null, old);
        await PlantAsync(c, ct, At(11, 15, 0), "0xEDGE", 2, "edge later", null, "<EL/>", null, old);

        /* Past the ceiling: the busier row is at 09:30, the rollup's best is 03:00 and quieter. The reverse for the second hash. */
        await PlantAsync(c, ct, At(12, 3, 0), "0xTAIL", 5, "tail quieter", null, "<TQ/>", null, old);
        await PlantAsync(c, ct, At(12, 9, 30), "0xTAIL", 9, "tail busier", null, "<TB/>", null, old);
        await PlantAsync(c, ct, At(12, 3, 0), "0xINTERIOR", 20, "interior busier", null, "<IB/>", null, old);
        await PlantAsync(c, ct, At(12, 9, 30), "0xINTERIOR", 2, "tail quiet", null, "<IQ/>", null, old);

        /* No row in the span: the last-hour fallback. */
        await PlantAsync(c, ct, At(11, 9, 30), "0xOLD", 6, "old text", null, "<Old/>", null, old);

        /* An inline plan, with a NULL creation time on the quieter row. */
        await PlantAsync(c, ct, At(12, 4, 10), "0xINLINE", 30, "inline text", null, "<InlinePlan busy/>", null, old);
        await PlantAsync(c, ct, At(12, 4, 40), "0xINLINE", 5, "inline quiet", null, "<InlinePlan quiet/>", null, null);

        /* #11213: inline rows of one instant. The busy row is not the alphabetically smaller one, and the busiest row of all is an empty inline row with no digest, which the raw statement never reads. */
        await PlantAsync(c, ct, At(12, 5, 30), "0xINLTIE", 9, "zz busy", null, "<PZ busy/>", null, old);
        await PlantAsync(c, ct, At(12, 5, 30), "0xINLTIE", 2, "aa quiet", null, "<PA quiet/>", null, old);
        await PlantAsync(c, ct, At(12, 5, 30), "0xINLTIE", 20, "", null, "", null, old);
        /* Equal counts at one instant, the text of the smaller sort has the older plan creation time. */
        await PlantAsync(c, ct, At(12, 5, 30), "0xINLCREATE", 5, "aa older", null, null, null, old);
        await PlantAsync(c, ct, At(12, 5, 30), "0xINLCREATE", 5, "zz newer", null, null, null, At(2, 0, 0));

        /* A hash whose only rows are digest-only in an interior hour, and a hash with no known last hour. */
        await PlantAsync(c, ct, At(12, 1, 15), "0xDIGONLY", 8, null, D("digest only text"), null, D("<DigestOnlyPlan/>"), old);
        await PlantAsync(c, ct, At(12, 6, 15), "0xNOLAST", 8, "no last hour", null, "<NL/>", null, old);
    }

    private static async Task DimAsync(NpgsqlConnection c, CancellationToken ct, params string[] payloads)
    {
        foreach (var payload in payloads)
        {
            if (payload.StartsWith('<'))
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO query_plan_dim (digest, query_plan_xml, query_plan_gz, last_seen) VALUES ($1, NULL, $2, $3) ON CONFLICT DO NOTHING",
                    D(payload), PayloadDimensions.CompressContent(payload), Now);
            }
            else
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", D(payload), payload, Now);
            }
        }
    }

    private static async Task PlantAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string hash, long exec, string? text, byte[]? textDigest,
        string? plan, byte[]? planDigest, DateTime? creation, int serverId = ServerId, string serverName = ServerName)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name,
                query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
                delta_logical_writes, sample_interval_seconds, last_execution_time, creation_time,
                query_text, query_text_digest, query_plan_xml, query_plan_digest)
              VALUES ($1,$2,$3,$4,'Db1',$5,$6,10,10,1,0,60,$2,$7,$8,$9,$10,$11)",
            CollectionIdGenerator.Next(), at, serverId, serverName, hash, exec, (object?)creation ?? DBNull.Value,
            (object?)text ?? DBNull.Value, (object?)textDigest ?? DBNull.Value, (object?)plan ?? DBNull.Value, (object?)planDigest ?? DBNull.Value);
    }

    private static async Task<long> RollupRowsOfServerAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT count(*) FROM collect.{View} WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(serverId);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{View}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Mints a scratch TimescaleDB store with the continuous aggregates and this class's server registered, and runs the body on it.</summary>
    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11213 pick rollup read tests.");
        var ct = TestContext.Current.CancellationToken;

        /* #1776 own-store: this class mints its own database, so its rows and its rollup are its own. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11213 pick rollup read tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }
}
