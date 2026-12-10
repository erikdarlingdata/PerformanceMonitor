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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints a scratch database, because it materializes a continuous aggregate. */
/// <summary>
/// #10095: which stored row gives a kept hash its sample text and plan. The settings the rule depends on, and the pairs this class covers:
/// the route (hourly, which measures each hash's last hour, or raw, which does not), the hash (a text in the sample span, rows in the span
/// with no text, no row in the span), and the payload form (inline, a dimension text, a dimension plan as text and as gzip).
/// </summary>
public sealed class FinOpsHighImpactSampleRuleLiveTests
{
    private const int ServerId = -1009502;
    private const string ServerName = "a10095-high-impact-sample";
    private const string IoView = TimescaleSupport.QueryStatsIoHourlyView;

    private static readonly DateTime Now = At(12, 10, 20);
    private static readonly DateTime RollupFrom = At(5, 0, 0);
    private static readonly DateTime RollupCeiling = At(12, 9, 0);

    private enum PlanForm { None, Inline, DimensionText, DimensionGzip }

    private static DateTime At(int day, int hour, int minute) => new(2026, 1, day, hour, minute, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// The sample span is the window's newest 24 hours. A hash with a text there shows its busiest row's text in the span, not the busiest
    /// row of the whole window, and the same for the plan. A hash with no row there shows its newest row's. On the hourly route that row is
    /// looked for in the hash's last hour of the window alone. The raw route does not measure that hour and looks back to the window's start.
    /// </summary>
    [Fact]
    public async Task TheSample_IsTheBusiestRowInTheSpan_AndTheNewestRowOutsideIt()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10095 high-impact sample rule test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10095 high-impact sample rule test needs TimescaleDB.");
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
            /* 0xSPAN: the busiest row of the window is before the span. In the span its busiest row holds a dimension text and a gzip dimension plan. */
            await PlantAsync(connection, ct, At(9, 6, 0), "0xSPAN", 500, "window busiest text", false, "<ShowPlanXML s=\"window-busiest\"/>", PlanForm.Inline);
            await PlantAsync(connection, ct, At(11, 20, 0), "0xSPAN", 50, "span busiest text", true, "<ShowPlanXML s=\"span-busiest\"/>", PlanForm.DimensionGzip);
            await PlantAsync(connection, ct, At(12, 3, 0), "0xSPAN", 5, "span quiet text", false, "<ShowPlanXML s=\"span-quiet\"/>", PlanForm.Inline);

            /* 0xOUT has no row in the span: its newest row holds a dimension text and a dimension plan in text form. */
            await PlantAsync(connection, ct, At(9, 5, 0), "0xOUT", 900, "out busiest text", false, "<ShowPlanXML s=\"out-busiest\"/>", PlanForm.Inline);
            await PlantAsync(connection, ct, At(10, 7, 0), "0xOUT", 2, "out newest text", true, "<ShowPlanXML s=\"out-newest\"/>", PlanForm.DimensionText);

            /* 0xOUTMIX has no row in the span. Its last hour holds a text and no plan, an earlier hour holds a plan. */
            await PlantAsync(connection, ct, At(9, 8, 0), "0xOUTMIX", 3, "mix old text", false, "<ShowPlanXML s=\"mix-old\"/>", PlanForm.Inline);
            await PlantAsync(connection, ct, At(10, 9, 30), "0xOUTMIX", 1, "mix newest text", false, null, PlanForm.None);

            /* 0xBARE runs in the span with no text and no plan. Its row before the span holds both. */
            await PlantAsync(connection, ct, At(9, 9, 0), "0xBARE", 4, "bare old text", false, "<ShowPlanXML s=\"bare-old\"/>", PlanForm.Inline);
            await PlantAsync(connection, ct, At(12, 5, 0), "0xBARE", 6, null, false, null, PlanForm.None);

            await using (var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{IoView}'::regclass, $1::timestamp, $2::timestamp)", connection))
            {
                refresh.Parameters.AddWithValue(RollupFrom);
                refresh.Parameters.AddWithValue(RollupCeiling);
                await refresh.ExecuteNonQueryAsync(ct);
            }

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = At(8, 10, 20);
            var view = TimescaleSupport.QueryStatsIoHourlyView;
            var coverage = new RollupCoverage(
                new Dictionary<string, DateTime>(StringComparer.Ordinal) { [view] = RollupFrom },
                new Dictionary<string, DateTime>(StringComparer.Ordinal),
                RollupAvailability.All,
                new Dictionary<string, DateTime>(StringComparer.Ordinal) { [view] = RollupCeiling });
            var route = DarlingFinOpsHighImpactReader.ResolveRoute(RollupAvailability.All, coverage, cutoff);
            Assert.NotNull(route);

            var hourly = (await DarlingFinOpsHighImpactReader.ReadWithRouteAsync(source, ServerId, cutoff, Now, route, 60, ct, topN: 50)).ToDictionary(r => r.QueryHash);
            var raw = (await DarlingFinOpsHighImpactReader.ReadWithRouteAsync(source, ServerId, cutoff, Now, null, 60, ct, topN: 50)).ToDictionary(r => r.QueryHash);

            foreach (var (name, rows) in new[] { ("hourly route", hourly), ("raw route", raw) })
            {
                Assert.True(rows["0xSPAN"].FullQueryText == "span busiest text",
                    $"{name}: the sample text of 0xSPAN is '{rows["0xSPAN"].FullQueryText}', which is not its busiest row's text in the newest 24 hours");
                Assert.Equal("span busiest text", rows["0xSPAN"].SampleQueryText);
                Assert.Equal("<ShowPlanXML s=\"span-busiest\"/>", rows["0xSPAN"].QueryPlanXml);
                Assert.True(rows["0xOUT"].FullQueryText == "out newest text",
                    $"{name}: the sample text of 0xOUT is '{rows["0xOUT"].FullQueryText}', which is not its newest row's text");
                Assert.Equal("<ShowPlanXML s=\"out-newest\"/>", rows["0xOUT"].QueryPlanXml);
                Assert.Equal("mix newest text", rows["0xOUTMIX"].FullQueryText);
            }

            /* The hourly route reads the hash's last hour alone. The raw route has no last hour and reads back to the window's start. */
            Assert.Null(hourly["0xOUTMIX"].QueryPlanXml);
            Assert.Equal("<ShowPlanXML s=\"mix-old\"/>", raw["0xOUTMIX"].QueryPlanXml);
            Assert.Equal("", hourly["0xBARE"].FullQueryText);
            Assert.Null(hourly["0xBARE"].QueryPlanXml);
            Assert.Equal("bare old text", raw["0xBARE"].FullQueryText);
            Assert.Equal("<ShowPlanXML s=\"bare-old\"/>", raw["0xBARE"].QueryPlanXml);

            /* A window no longer than the span: the span is the window, so the pick is the busiest row of the whole window on both routes. */
            var dayCutoff = At(11, 10, 20);
            var dayRoute = DarlingFinOpsHighImpactReader.ResolveRoute(RollupAvailability.All, coverage, dayCutoff);
            foreach (var chosen in new[] { dayRoute, null })
            {
                var day = (await DarlingFinOpsHighImpactReader.ReadWithRouteAsync(source, ServerId, dayCutoff, Now, chosen, 60, ct, topN: 50)).ToDictionary(r => r.QueryHash);
                Assert.Equal(new[] { "0xBARE", "0xSPAN" }, day.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());
                Assert.Equal("span busiest text", day["0xSPAN"].FullQueryText);
                Assert.Equal("<ShowPlanXML s=\"span-busiest\"/>", day["0xSPAN"].QueryPlanXml);
                Assert.Equal("", day["0xBARE"].FullQueryText);
            }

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

    private static async Task PlantAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string hash, long exec,
        string? text, bool textInDimension, string? plan, PlanForm planForm)
    {
        byte[]? textDigest = null;
        if (text is not null && textInDimension)
        {
            textDigest = PayloadDimensions.Digest(text);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", textDigest, text, at);
        }

        byte[]? planDigest = null;
        if (plan is not null && (planForm == PlanForm.DimensionText || planForm == PlanForm.DimensionGzip))
        {
            planDigest = PayloadDimensions.Digest(plan!);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO query_plan_dim (digest, query_plan_xml, query_plan_gz, last_seen) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
                planDigest,
                planForm == PlanForm.DimensionText ? (object)plan! : DBNull.Value,
                planForm == PlanForm.DimensionGzip ? (object)PayloadDimensions.CompressContent(plan!) : DBNull.Value,
                at);
        }

        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name,
                query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
                delta_logical_writes, max_grant_kb, sample_interval_seconds, last_execution_time,
                query_text, query_text_digest, query_plan_xml, query_plan_digest)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, "Db1", hash, exec, exec * 1_000, exec * 1_500, exec, 1L, 64L, 60, at,
            text is not null && !textInDimension ? (object)text : DBNull.Value,
            (object?)textDigest ?? DBNull.Value,
            plan is not null && planForm == PlanForm.Inline ? (object)plan : DBNull.Value,
            (object?)planDigest ?? DBNull.Value);
    }
}
