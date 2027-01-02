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
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common.Investigations;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// The deadlock, blocking and regression evidence sections (#6002, #5632 Phase C C6) on a live store: one fact per behaviour the
/// issue pins, plus a metric that joins after the other sections froze and the report XML's fit under the section cap.
/// </summary>
public sealed class InvestigationEvidenceFamiliesLiveTests
{
    private const int ServerId = 7_602_001;
    private const string ServerName = "EvFamiliesSrv";
    private const string Db = "SalesDb";

    private static readonly DateTime AlertAt = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-5));

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static DateTime WindowStart => AlertAt - InvestigationEvidenceCapture.BreachLeadIn;

    private static DateTime WindowEnd => AlertAt + InvestigationEvidenceCapture.BreachTail;

    private static InvestigationAlert Alert(string family, string metric, DateTime at) =>
        new(1, ServerId, ServerName, family, metric, at, new[] { ServerId + ":" + metric }, null, 20, 100, LeaseMinutes: 15, ExpiryMinutes: 240);

    [Fact]
    public async Task AClientTimeoutsRequest_FreezesTheTopAppsHostsAndStatements_OfTheAlertWindow()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* #6553: 3 sampled timeouts from WS-ERIK and 1 from APP01 in the window, plus a row OUTSIDE it that must not count. */
            await PlantAttentionAsync(setup.Connection, ct, 1, AlertAt.AddMinutes(-2), "count", 4, null, null, null, null, null);
            await PlantAttentionAsync(setup.Connection, ct, 2, AlertAt.AddMinutes(-2), "sample", 0, Db, "SSMS", "WS-ERIK", "fp-a", "SELECT 'CANARYTEXT' FROM t");
            await PlantAttentionAsync(setup.Connection, ct, 3, AlertAt.AddMinutes(-2), "sample", 0, Db, "SSMS", "WS-ERIK", "fp-a", "SELECT 'CANARYTEXT' FROM t");
            await PlantAttentionAsync(setup.Connection, ct, 4, AlertAt.AddMinutes(-2), "sample", 0, Db, "SSMS", "WS-ERIK", "fp-a", "SELECT 'CANARYTEXT' FROM t");
            await PlantAttentionAsync(setup.Connection, ct, 5, AlertAt.AddMinutes(-2), "sample", 0, Db, "web", "APP01", "fp-b", "SELECT 2");
            await PlantAttentionAsync(setup.Connection, ct, 6, AlertAt.AddHours(-3), "sample", 0, Db, "old-app", "OLD01", "fp-old", "SELECT 3");
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.QueryPerformance, AlertFamily.ClientTimeoutsMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "attention", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var row = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "client_timeouts"));
            Assert.Equal(4, row["count"]!.GetValue<long>());
            var hosts = row["top_hosts"]!.AsArray();
            Assert.Equal(new[] { "WS-ERIK", "APP01" }, hosts.Select(h => h!["client_hostname"]!.GetValue<string>()));
            Assert.Equal(3, hosts[0]!["sampled_events"]!.GetValue<long>());
            Assert.Equal(new[] { "SSMS", "web" }, row["top_client_apps"]!.AsArray().Select(a => a!["client_app_name"]!.GetValue<string>()));
            var statements = row["top_statements"]!.AsArray();
            Assert.Equal(new[] { "fp-a", "fp-b" }, statements.Select(s => s!["statement_fingerprint"]!.GetValue<string>()));
            Assert.Equal("SELECT 'CANARYTEXT' FROM t", statements[0]!["sql_text"]!.GetValue<string>());

            /* #6579 review: the statement text is a statement-class key (sql_text), so metadataOnly masks it; full keeps it. */
            var sources = await new PgInvestigationBriefSourceReader(setup.DataSource, utcNow: () => setup.Clock.Now).ReadAsync(requestId, ct);
            Assert.Contains("CANARYTEXT", InvestigationBriefComposer.Compose(sources!, DarlingInvestigationBriefTools.Tools, McpDataDetail.Full, setup.Clock.Now), StringComparison.Ordinal);
            var masked = InvestigationBriefComposer.Compose(sources!, DarlingInvestigationBriefTools.Tools, McpDataDetail.MetadataOnly, setup.Clock.Now);
            Assert.Contains("client_timeouts", masked, StringComparison.Ordinal);
            Assert.DoesNotContain("CANARYTEXT", masked, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AClientTimeoutsRequest_WithNoTimeoutsInTheWindow_FreezesAnEmptySection()
    {
        await RunAsync(async (setup, ct) =>
        {
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.QueryPerformance, AlertFamily.ClientTimeoutsMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "attention", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "client_timeouts");
            Assert.Equal("ready", section.State);
            Assert.Equal("empty", JsonNode.Parse(section.ContentJson!)!["status"]!.GetValue<string>());
        });
    }

    /// <summary>#6579 review: a top statement longer than the cap is cut at a text-element boundary, never between the halves of a surrogate pair.</summary>
    [Fact]
    public async Task AClientTimeoutsStatement_CutAtTheCap_NeverSplitsASurrogatePair()
    {
        await RunAsync(async (setup, ct) =>
        {
            var text = new string('a', InvestigationEvidenceCapture.ClientTimeoutStatementMaxChars - 1) + "😀 tail";
            await PlantAttentionAsync(setup.Connection, ct, 1, AlertAt.AddMinutes(-2), "sample", 0, Db, "SSMS", "WS-ERIK", "fp-a", text);
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.QueryPerformance, AlertFamily.ClientTimeoutsMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "attention", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var row = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "client_timeouts"));
            var cut = Assert.Single(row["top_statements"]!.AsArray())!["sql_text"]!.GetValue<string>();
            Assert.False(char.IsHighSurrogate(cut[^1]), "the cut left a lone high surrogate");
            Assert.True(cut.Length <= InvestigationEvidenceCapture.ClientTimeoutStatementMaxChars);
        });
    }

    private static Task PlantAttentionAsync(
        NpgsqlConnection connection, CancellationToken ct, long id, DateTime at, string kind, int count,
        string? db, string? app, string? host, string? fingerprint, string? text) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO attention_events
    (attention_event_id, collection_time, server_id, server_name, event_kind, attention_count, database_name, client_app_name, client_hostname, statement_fingerprint, statement_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            id, DarlingMcpTestData.Naive(at), ServerId, ServerName, kind, count, db, app, host, fingerprint, text);

    [Fact]
    public async Task ATemporaryObjectDeadlock_KeepsItsObjectAndIndexNames_AfterTheGraphRowIsGone()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantDeadlockAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), "tempdb.dbo.#t_____________0001", "PK_t");
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, InvestigationEvidenceCapture.DeadlockMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "deadlocks", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            /* The graph row ages out of retention after the capture. */
            await DarlingMcpTestData.ExecAsync(setup.Connection, ct, "DELETE FROM deadlocks WHERE server_id = $1", ServerId);
            setup.Clock.Advance(TimeSpan.FromMinutes(1));
            await setup.Capture.CaptureOnceAsync(ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "deadlocks");
            Assert.Equal("ready", section.State);
            var deadlock = Assert.Single(JsonNode.Parse(section.ContentJson!)!["rows"]!.AsArray())!;
            var keylock = Assert.Single(deadlock["objects"]!.AsArray())!;
            Assert.Equal("tempdb.dbo.#t_____________0001", keylock["object_name"]!.GetValue<string>());
            Assert.Equal("PK_t", keylock["index_name"]!.GetValue<string>());
            Assert.Equal(2, deadlock["parties"]!.AsArray().Count);
        });
    }

    [Fact]
    public async Task TheHeadBlockersStatement_IsTheOneItsFrameOffsetsName_NotTheProcedureCall_AndIsExact()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* The cached statement the frame's handle and offsets name, collected the hour before the window. */
            await PlantCachedStatementAsync(setup.Connection, ct, WindowStart.AddHours(-1), "0x0200AB", 10, 90,
                "UPDATE dbo.Orders SET qty = qty + 1 WHERE id = @id");
            /* A decoy for the SAME handle at other offsets (the procedure header), collected later: a lookup by handle alone
               would take it. */
            await PlantCachedStatementAsync(setup.Connection, ct, WindowStart.AddMinutes(-10), "0x0200AB", 0, 9,
                "CREATE PROCEDURE dbo.UpdateOrders @id int AS");
            var report = BlockedProcessReport(blockingFrame: "<frame line=\"3\" stmtstart=\"10\" stmtend=\"90\" sqlhandle=\"0x0200ab\"/>");
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), report);
            var requestId = await OpenBlockingAndCaptureAsync(setup, ct);

            var evidence = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            var head = Assert.Single(Rows(evidence, "head_blocker"));
            Assert.Equal(62, head["spid"]!.GetValue<int>());
            Assert.Equal("exact", head["statement_source"]!.GetValue<string>());
            Assert.Equal("UPDATE dbo.Orders SET qty = qty + 1 WHERE id = @id", head["statement_text"]!.GetValue<string>());
            Assert.Equal("EXEC dbo.UpdateOrders @id = 1", head["input_buffer"]!.GetValue<string>());

            /* The chain row keeps the whole report, which fits the cap. */
            var chain = Assert.Single(Rows(evidence, "blocking_chains"));
            Assert.Equal(report, chain["report_xml"]!.GetValue<string>());
            Assert.Null(chain["report_xml_truncated"]);
        });
    }

    [Fact]
    public async Task AHeadBlockerWithNoFrame_KeepsItsInputBuffer_MarkedInferred()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* A sleeping blocker: its report has no execution stack, only the input buffer. */
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), BlockedProcessReport(blockingFrame: null));
            var requestId = await OpenBlockingAndCaptureAsync(setup, ct);

            var head = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "head_blocker"));
            Assert.Equal("inferred", head["statement_source"]!.GetValue<string>());
            Assert.Equal("EXEC dbo.UpdateOrders @id = 1", head["statement_text"]!.GetValue<string>());
            Assert.Null(head["sql_handle"]);
        });
    }

    [Fact]
    public async Task ARegressionTargetThatStoppedRunning_IsKept_AndMarkedStopped()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* Both plans last ran before the window: the bad (newest) plan costs ten times the good one per call. */
            await PlantQueryStoreAsync(setup.Connection, ct, 501, 1, 1, cpuUs: 1_000, lastExec: WindowStart.AddHours(-3));
            await PlantQueryStoreAsync(setup.Connection, ct, 501, 2, 2, cpuUs: 10_000, lastExec: WindowStart.AddHours(-2));
            var requestId = await OpenQueryPerformanceAndCaptureAsync(setup, ct);

            var target = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "regression_targets"));
            Assert.Equal(501, target["query_id"]!.GetValue<long>());
            Assert.Equal(1, target["good_plan_id"]!.GetValue<long>());
            Assert.Equal(2, target["bad_plan_id"]!.GetValue<long>());
            Assert.Equal(0, target["window_executions"]!.GetValue<long>());
            Assert.True(target["stopped_running"]!.GetValue<bool>());
        });
    }

    [Fact]
    public async Task ARegressionOfSqlServersOwnCleanup_IsLeftOut_SoTheApplicationQueryLeads()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* #6548: change tracking cleanup regressed 100 times over; the application query 10 times over. */
            await PlantQueryStoreAsync(setup.Connection, ct, 511, 21, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 511, 22, 2, cpuUs: 10_000, lastExec: AlertAt.AddMinutes(-1));
            await PlantQueryStoreAsync(setup.Connection, ct, 512, 23, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 512, 24, 2, cpuUs: 100_000, lastExec: AlertAt.AddMinutes(-1));
            /* #6665: the monitor's own statement regressed 200 times over, stored only in the text table; it is no target either. */
            await PlantQueryStoreAsync(setup.Connection, ct, 513, 25, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 513, 26, 2, cpuUs: 200_000, lastExec: AlertAt.AddMinutes(-1));
            foreach (var (queryId, text) in new[]
            {
                (511L, "SELECT * FROM dbo.Orders"),
                (512L, "(@csn bigint,@batch_size int)delete top(@batch_size) from sys.[change_tracking_1228027148] where sys_change_xdes_id < @csn"),
                (513L, "(@cutoff_time datetime2(7))SELECT /* " + PerformanceMonitor.Collectors.QueryStoreCollector.SelfQueryMarker + " */ qsrs.plan_id"),
            })
            {
                await DarlingMcpTestData.ExecAsync(setup.Connection, ct,
                    "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1, $2, $3, $4, $5)",
                    ServerId, Db, queryId, text, DarlingMcpTestData.Naive(AlertAt));
            }

            var requestId = await OpenQueryPerformanceAndCaptureAsync(setup, ct);

            var target = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "regression_targets"));
            Assert.Equal(511, target["query_id"]!.GetValue<long>());
        });
    }

    /// <summary>#14238: a regression that last ran before an internal statement took its query id stays a target.</summary>
    [Fact]
    public async Task ARegressionWhoseIdLaterWentToAnInternalStatement_StaysATarget()
    {
        await RunAsync(async (setup, ct) =>
        {
            foreach (var (queryId, compiled) in new[] { (531L, AlertAt.AddMinutes(2)), (532L, AlertAt.AddDays(-1)) })
            {
                await PlantQueryStoreAsync(setup.Connection, ct, queryId, queryId * 10, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
                await PlantQueryStoreAsync(setup.Connection, ct, queryId, queryId * 10 + 1, 2, cpuUs: 10_000, lastExec: AlertAt.AddMinutes(-1));
                await DarlingMcpTestData.ExecAsync(setup.Connection, ct,
                    "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen, first_compiled) VALUES ($1, $2, $3, $4, $5, $6)",
                    ServerId, Db, queryId,
                    "(@csn bigint,@batch_size int)delete top(@batch_size) from sys.[change_tracking_1228027148] where sys_change_xdes_id < @csn",
                    DarlingMcpTestData.Naive(AlertAt), DarlingMcpTestData.Naive(compiled));
            }

            var requestId = await OpenQueryPerformanceAndCaptureAsync(setup, ct);

            var target = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "regression_targets"));
            Assert.Equal(531, target["query_id"]!.GetValue<long>());
        });
    }

    /// <summary>
    /// #7730: a statement the monitor sent before #7463 carries no marker. With the key backfill not yet run (V248 reopens it), the
    /// marker-only text test lets it through, so it is still a regression target (not vacuous); once the backfill has stamped the key
    /// table, the key-table test leaves it out and the application query leads.
    /// </summary>
    [Theory]
    [InlineData(false, new long[] { 521, 522 })]
    [InlineData(true, new long[] { 521 })]
    public async Task AnOldUnmarkedStatement_IsATargetUntilTheBackfill_ThenLeftOut(bool backfilled, long[] expectedTargets)
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantQueryStoreAsync(setup.Connection, ct, 521, 31, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 521, 32, 2, cpuUs: 10_000, lastExec: AlertAt.AddMinutes(-1));
            await PlantQueryStoreAsync(setup.Connection, ct, 522, 33, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 522, 34, 2, cpuUs: 200_000, lastExec: AlertAt.AddMinutes(-1));
            foreach (var (queryId, text) in new[]
            {
                (521L, "SELECT * FROM dbo.Orders"),
                (522L, PerformanceMonitor.Collectors.SqlServerOwnStatement.OldTexts[2]),
            })
            {
                await DarlingMcpTestData.ExecAsync(setup.Connection, ct,
                    "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1, $2, $3, $4, $5)",
                    ServerId, Db, queryId, text, DarlingMcpTestData.Naive(AlertAt));
            }

            if (backfilled)
            {
                Assert.NotNull(await PerformanceMonitor.Darling.Storage.QueryStoreSelfKeys.BackfillAsync(setup.Connection, ct));
            }
            else
            {
                Assert.False(await PerformanceMonitor.Darling.Storage.QueryStoreSelfKeys.ReadyAsync(setup.Connection, null, 30, ct));
            }

            var requestId = await OpenQueryPerformanceAndCaptureAsync(setup, ct);

            var targets = Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "regression_targets");
            Assert.Equal(expectedTargets, targets.Select(t => t["query_id"]!.GetValue<long>()).Order().ToArray());
        });
    }

    [Fact]
    public async Task GoodAndBadCompiledValues_BothAppear_AndNeitherSurvivesMetadataOnly()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantQueryStoreAsync(setup.Connection, ct, 502, 3, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 502, 4, 2, cpuUs: 8_000, lastExec: AlertAt.AddMinutes(-1));
            await PlantPlanAsync(setup.Connection, ct, 3, "N'Lisbon'");
            await PlantPlanAsync(setup.Connection, ct, 4, "N'Oslo'");
            var requestId = await OpenQueryPerformanceAndCaptureAsync(setup, ct);

            var target = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "regression_targets"));
            Assert.False(target["stopped_running"]!.GetValue<bool>());
            var good = Assert.Single(target["good_compiled"]!.AsArray())!;
            var bad = Assert.Single(target["bad_compiled"]!.AsArray())!;
            Assert.Equal("@city", good["parameter"]!.GetValue<string>());
            Assert.Equal("N'Lisbon'", good["compiled_value"]!.GetValue<string>());
            Assert.Equal("N'Oslo'", bad["compiled_value"]!.GetValue<string>());

            var sources = await new PgInvestigationBriefSourceReader(setup.DataSource, utcNow: () => setup.Clock.Now).ReadAsync(requestId, ct);
            var full = InvestigationBriefComposer.Compose(sources!, DarlingInvestigationBriefTools.Tools, McpDataDetail.Full, setup.Clock.Now);
            Assert.Contains("Lisbon", full, StringComparison.Ordinal);
            Assert.Contains("Oslo", full, StringComparison.Ordinal);
            var masked = InvestigationBriefComposer.Compose(sources!, DarlingInvestigationBriefTools.Tools, McpDataDetail.MetadataOnly, setup.Clock.Now);
            Assert.Contains("regression_targets", masked, StringComparison.Ordinal);
            Assert.DoesNotContain("Lisbon", masked, StringComparison.Ordinal);
            Assert.DoesNotContain("Oslo", masked, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// #10260: the store keeps one plan behind a plan_id, the newest, so a side whose stored plan names another plan hash than the side's is another plan's. Its compiled
    /// values are left out and the target says it moved. A side whose stored plan names its own hash keeps its values and carries no flag.
    /// </summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task ASideWhoseStoredPlanNamesAnotherHash_HasNoCompiledValues_AndIsMarkedMoved(bool goodMoved, bool badMoved)
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantQueryStoreAsync(setup.Connection, ct, 505, 9, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 505, 10, 2, cpuUs: 8_000, lastExec: AlertAt.AddMinutes(-1));
            /* A side's own hash is the one the stats rows carry ("0xQPH" and the plan_id), named here in lower case. */
            await PlantPlanAsync(setup.Connection, ct, 9, "N'Lisbon'", planHash: goodMoved ? "0xANOTHERPLAN" : "0xqph9");
            await PlantPlanAsync(setup.Connection, ct, 10, "N'Oslo'", planHash: badMoved ? "0xANOTHERPLAN" : "0xqph10");
            var requestId = await OpenQueryPerformanceAndCaptureAsync(setup, ct);

            var target = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "regression_targets"));
            Assert.Equal(9, target["good_plan_id"]!.GetValue<long>());
            Assert.Equal(10, target["bad_plan_id"]!.GetValue<long>());
            Assert.Equal(goodMoved, target["good_plan_hash_moved"]?.GetValue<bool>() == true);
            Assert.Equal(badMoved, target["bad_plan_hash_moved"]?.GetValue<bool>() == true);
            Assert.Equal(goodMoved ? null : "N'Lisbon'", target["good_compiled"]?.AsArray().Single()?["compiled_value"]?.GetValue<string>());
            Assert.Equal(badMoved ? null : "N'Oslo'", target["bad_compiled"]?.AsArray().Single()?["compiled_value"]?.GetValue<string>());
        });
    }

    [Fact]
    public async Task AMetricThatJoinsAfterTheSectionsFroze_GetsItsSectionOnALaterPass_WithNoSecondEvidenceReady()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* Opened on Blocking Detected: its two sections freeze empty (a true negative) and evidence is ready. */
            var requestId = await OpenBlockingAndCaptureAsync(setup, ct);
            var first = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            Assert.DoesNotContain(first, r => r.Section == "deadlocks");
            var chains = Assert.Single(first, r => r.Section == "blocking_chains");
            Assert.Equal("ready", chains.State);
            Assert.Equal("empty", JsonNode.Parse(chains.ContentJson!)!["status"]!.GetValue<string>());
            Assert.Equal(1, await EvidenceReadyRowsAsync(setup.Connection, requestId, ct));

            /* Deadlocks Detected joins the open request two minutes later; its window is built around ITS first alert. */
            var joinedAt = AlertAt.AddMinutes(2);
            await PlantDeadlockAsync(setup.Connection, ct, joinedAt.AddSeconds(-30), "dbo.Orders", "PK_Orders");
            Assert.Equal(requestId, (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, InvestigationEvidenceCapture.DeadlockMetric, joinedAt), ct)).RequestId);
            await PlantRunAsync(setup.Connection, ct, "deadlocks", joinedAt + InvestigationEvidenceCapture.BreachTail + TimeSpan.FromSeconds(5));
            setup.Clock.Advance(TimeSpan.FromMinutes(3));
            await setup.Capture.CaptureOnceAsync(ct);

            var later = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            var deadlocks = Assert.Single(later, r => r.Section == "deadlocks");
            Assert.Equal("ready", deadlocks.State);
            var row = Assert.Single(JsonNode.Parse(deadlocks.ContentJson!)!["rows"]!.AsArray())!;
            Assert.Equal("dbo.Orders", row["objects"]!.AsArray()[0]!["object_name"]!.GetValue<string>());
            Assert.Equal(chains.ContentJson, later.Single(r => r.Section == "blocking_chains").ContentJson);
            Assert.Equal(1, await EvidenceReadyRowsAsync(setup.Connection, requestId, ct));
        });
    }

    [Fact]
    public async Task ReportXml_TakesWhatTheCapLeavesAfterTheChains_CutAndFlaggedAtTheCap_NeverLeftOut()
    {
        await RunAsync(async (setup, ct) =>
        {
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, AlertEngine.BlockingWatermarkMetric, AlertAt), ct)).RequestId!.Value;
            /* Three 14,000-character reports: more than 8,000 each, and 42,000 together, over the 32 KB cap. */
            var reports = Enumerable.Range(0, 3)
                .Select(i => "<r" + i + ">" + string.Concat(Enumerable.Repeat("<n>x</n>", 2_000))[..13_990] + "</r" + i + ">")
                .ToList();
            var rows = reports.Select((_, i) => new JsonObject { ["blocked_spid"] = 60 + i, ["report_xml"] = null }).ToList();

            var fitted = EvidenceSectionFit.FitReportXml(WindowStart, WindowEnd, rows, reports);

            Assert.True(EvidenceSectionFit.StoredBytes(fitted) <= InvestigationToolCore.MaxEvidenceBytes);
            var kept = JsonNode.Parse(fitted)!["rows"]!.AsArray();
            Assert.Equal(3, kept.Count);
            Assert.Equal(reports[0], kept[0]!["report_xml"]!.GetValue<string>());
            Assert.Null(kept[0]!["report_xml_truncated"]);
            Assert.Equal(reports[1], kept[1]!["report_xml"]!.GetValue<string>());
            var cut = kept[2]!["report_xml"]!.GetValue<string>();
            Assert.True(kept[2]!["report_xml_truncated"]!.GetValue<bool>());
            Assert.StartsWith(cut, reports[2], StringComparison.Ordinal);
            Assert.InRange(cut.Length, 1, reports[2].Length - 1);

            /* The store takes what the cap fits. */
            await setup.Requests.RecordEvidenceAsync(requestId, ServerId,
                new[] { new InvestigationEvidenceWrite("blocking_chains", "ready", fitted) }, ct);
            var stored = await new NpgsqlCommand(
                "SELECT octet_length(content::text) FROM config.investigation_evidence WHERE section = 'blocking_chains' AND request_id = '" + requestId + "'",
                setup.Connection).ExecuteScalarAsync(ct);
            Assert.True(Convert.ToInt32(stored, System.Globalization.CultureInfo.InvariantCulture) <= InvestigationToolCore.MaxEvidenceBytes);
        });
    }

    [Fact]
    public async Task ReportXml_PastTheFirstCut_EveryLaterRowKeepsItsFlagInsideTheCap_AndTheStoreTakesTheRow()
    {
        await RunAsync(async (setup, ct) =>
        {
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, AlertEngine.BlockingWatermarkMetric, AlertAt), ct)).RequestId!.Value;
            /* Ten 14,000-character reports: the third is cut, and the seven after it each still carry a flag and an empty
               report, which must fit beside the cut one. */
            var reports = Enumerable.Range(0, InvestigationEvidenceCapture.SectionRows)
                .Select(i => "<r" + i + ">" + string.Concat(Enumerable.Repeat("<n>x</n>", 2_000))[..13_990] + "</r" + i + ">")
                .ToList();
            var rows = reports.Select((_, i) => new JsonObject { ["blocked_spid"] = 60 + i, ["report_xml"] = null }).ToList();

            var fitted = EvidenceSectionFit.FitReportXml(WindowStart, WindowEnd, rows, reports);

            Assert.True(EvidenceSectionFit.StoredBytes(fitted) <= InvestigationToolCore.MaxEvidenceBytes);
            var kept = JsonNode.Parse(fitted)!["rows"]!.AsArray();
            Assert.Equal(reports.Count, kept.Count);
            Assert.Equal(reports[0], kept[0]!["report_xml"]!.GetValue<string>());
            Assert.Equal(reports[1], kept[1]!["report_xml"]!.GetValue<string>());
            Assert.StartsWith(kept[2]!["report_xml"]!.GetValue<string>(), reports[2], StringComparison.Ordinal);
            for (var i = 2; i < kept.Count; i++)
                Assert.True(kept[i]!["report_xml_truncated"]!.GetValue<bool>());
            for (var i = 3; i < kept.Count; i++)
                Assert.Equal("", kept[i]!["report_xml"]!.GetValue<string>());

            /* The store takes the row: its content check would refuse the whole write over the cap. */
            await setup.Requests.RecordEvidenceAsync(requestId, ServerId,
                new[] { new InvestigationEvidenceWrite("blocking_chains", "ready", fitted) }, ct);
            var stored = await new NpgsqlCommand(
                "SELECT octet_length(content::text) FROM config.investigation_evidence WHERE section = 'blocking_chains' AND request_id = '" + requestId + "'",
                setup.Connection).ExecuteScalarAsync(ct);
            Assert.InRange(Convert.ToInt32(stored, System.Globalization.CultureInfo.InvariantCulture), 1, InvestigationToolCore.MaxEvidenceBytes);
        });
    }

    /// <summary>
    /// #8090 item 5: when the cap leaves a report fewer characters than an opening element takes, the report is cut to nothing and
    /// flagged, not to a fragment like <c>&lt;</c> that nothing parses. The room left is measured first: the longest prefix one report
    /// can keep beside a flagged empty second row, less ten characters, fits whole and leaves the second row a few dozen bytes.
    /// </summary>
    [Fact]
    public void ReportXml_WithLessThanAnElementsRoomLeft_IsCutToNothing_NotAFragment()
    {
        var huge = "<r>" + string.Concat(Enumerable.Repeat("<n>x</n>", 5_000)) + "</r>";
        static List<JsonObject> Rows() => new() { new JsonObject { ["blocked_spid"] = 60, ["report_xml"] = null }, new JsonObject { ["blocked_spid"] = 61, ["report_xml"] = null } };

        var probe = JsonNode.Parse(EvidenceSectionFit.FitReportXml(WindowStart, WindowEnd, Rows(), new[] { huge, huge }))!["rows"]!.AsArray();
        var longest = probe[0]!["report_xml"]!.GetValue<string>().Length;
        Assert.InRange(longest, 1_000, huge.Length - 1);
        var first = huge[..(longest - 10)];

        var kept = JsonNode.Parse(EvidenceSectionFit.FitReportXml(WindowStart, WindowEnd, Rows(), new[] { first, huge }))!["rows"]!.AsArray();
        Assert.Equal(2, kept.Count);
        Assert.Equal(first, kept[0]!["report_xml"]!.GetValue<string>());
        Assert.Null(kept[0]!["report_xml_truncated"]);
        Assert.True(kept[1]!["report_xml_truncated"]!.GetValue<bool>());
        Assert.Equal("", kept[1]!["report_xml"]!.GetValue<string>());
    }

    [Fact]
    public async Task AParallelSelfWaitReport_IsLeftOut_SoTheRealHeadStaysTheHead()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* Session 70 is blocked by 55; a newer report has 70 waiting on itself (a parallel query's thread, not blocking). */
            var report = BlockedProcessReport(blockingFrame: null);
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), report, blockedSpid: 70, blockingSpid: 55);
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), report, blockedSpid: 70, blockingSpid: 70);
            var requestId = await OpenBlockingAndCaptureAsync(setup, ct);

            var evidence = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            var chain = Assert.Single(Rows(evidence, "blocking_chains"));
            Assert.Equal(70, chain["blocked_spid"]!.GetValue<int>());
            Assert.Equal(55, chain["blocking_spid"]!.GetValue<int>());
            Assert.Equal(55, chain["head_blocker_spid"]!.GetValue<int>());
            Assert.Equal(55, Assert.Single(Rows(evidence, "head_blocker"))["spid"]!.GetValue<int>());
        });
    }

    /// <summary>#13667: session 60 waits for 50 in both databases, session 50 waits for 70 in d2 only. On Azure SQL Database the head in d1
    /// is 50 and in d2 70. On every other engine a chain can cross databases, so 70 is the one head.</summary>
    [Theory]
    [InlineData(5, "d1|60|50|50,d2|50|70|70,d2|60|50|70", "50|d1|1,70|d2|2")]
    [InlineData(3, "d2|50|70|70,d2|60|50|70", "70|d2|3")]
    public async Task BlockingChains_AreOfTheirOwnDatabase_OnlyOnAzureSqlDatabase(int edition, string expectedChains, string expectedHeads)
    {
        await RunAsync(async (setup, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(setup.Connection, ct, "UPDATE servers SET sql_engine_edition = $2 WHERE server_id = $1", ServerId, edition);
            var report = BlockedProcessReport(blockingFrame: null);
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), report, blockedSpid: 60, blockingSpid: 50, database: "d1");
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), report, blockedSpid: 60, blockingSpid: 50, database: "d2");
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), report, blockedSpid: 50, blockingSpid: 70, database: "d2");
            var requestId = await OpenBlockingAndCaptureAsync(setup, ct);

            var evidence = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            var chains = Rows(evidence, "blocking_chains").Select(c => $"{c["database_name"]}|{c["blocked_spid"]}|{c["blocking_spid"]}|{c["head_blocker_spid"]}");
            Assert.Equal(expectedChains, string.Join(',', chains.Order(StringComparer.Ordinal)));
            var heads = Rows(evidence, "head_blocker").Select(h => $"{h["spid"]}|{h["database_name"]}|{h["reports_in_chain"]}");
            Assert.Equal(expectedHeads, string.Join(',', heads.Order(StringComparer.Ordinal)));
        });
    }

    [Fact]
    public async Task ASessionBlockedByTwoBlockersInOneWindow_GetsOneHead_AndTheSectionsFreeze()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* Session 70 is blocked by 55, then by 61: 55 blocks but no chain resolves to it any more. */
            var report = BlockedProcessReport(blockingFrame: null);
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), report, blockedSpid: 70, blockingSpid: 55);
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), report, blockedSpid: 70, blockingSpid: 61);
            var requestId = await OpenBlockingAndCaptureAsync(setup, ct);

            var evidence = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            var head = Assert.Single(Rows(evidence, "head_blocker"));
            Assert.Equal(61, head["spid"]!.GetValue<int>());
            Assert.Equal(2, head["reports_in_chain"]!.GetValue<int>());
            /* Two pairs with the same blocked session and the same wait: the blocking session breaks the tie. */
            var chains = Rows(evidence, "blocking_chains");
            Assert.Equal(new[] { 55, 61 }, chains.Select(c => c["blocking_spid"]!.GetValue<int>()).ToArray());
            Assert.All(chains, c => Assert.Equal(61, c["head_blocker_spid"]!.GetValue<int>()));
        });
    }

    [Fact]
    public async Task ASectionThatFails_StaysPendingThroughItsGrace_ThenFreezesUnavailable_AndTheOthersStillFreeze()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-1),
                BlockedProcessReport(blockingFrame: "<frame line=\"3\" stmtstart=\"10\" stmtend=\"90\" sqlhandle=\"0x0200ab\"/>"));
            /* The head blocker's statement read fails: the relation it reads is gone. */
            await DarlingMcpTestData.ExecAsync(setup.Connection, ct, "ALTER VIEW v_query_stats RENAME TO v_query_stats_gone");
            var requestId = await OpenBlockingAndCaptureAsync(setup, ct);

            var evidence = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            Assert.Single(Rows(evidence, "blocking_chains"));
            Assert.Equal("pending", Assert.Single(evidence, r => r.Section == "head_blocker").State);

            setup.Clock.Advance(InvestigationEvidenceCapture.PendingGrace + TimeSpan.FromMinutes(1));
            await setup.Capture.CaptureOnceAsync(ct);

            var failed = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "head_blocker");
            Assert.Equal("ready", failed.State);
            var content = JsonNode.Parse(failed.ContentJson!)!;
            Assert.Equal("unavailable", content["status"]!.GetValue<string>());
            Assert.Equal("PostgresException", content["error"]!.GetValue<string>());
            Assert.Empty(content["rows"]!.AsArray());
        });
    }

    [Fact]
    public void ALateJoinedSectionsGrace_EndsBeforeTheCaptureHorizon()
    {
        var opened = AlertAt;
        var margin = InvestigationEvidenceCapture.HorizonMargin;
        var horizon = InvestigationEvidenceCapture.CaptureHorizon;
        /* A metric that joined 5 h 50 m in: its two-hour grace would run past the horizon, where the request is no longer read. */
        var joined = opened + TimeSpan.FromMinutes(350);
        var capped = InvestigationEvidenceCapture.CappedGrace(TimeSpan.FromHours(2), joined, opened);
        Assert.Equal(opened + horizon - margin, joined + capped);
        /* A grace that ends well inside the horizon is untouched, and one that starts past the last pass is over at once. */
        Assert.Equal(InvestigationEvidenceCapture.PendingGrace,
            InvestigationEvidenceCapture.CappedGrace(InvestigationEvidenceCapture.PendingGrace, opened, opened));
        Assert.Equal(TimeSpan.Zero, InvestigationEvidenceCapture.CappedGrace(TimeSpan.FromHours(2), opened + horizon, opened));
    }

    [Fact]
    public async Task ADeadlockOfManyParties_KeepsItsVictimAndObjects_UnderTheCap_AndCountsThePartiesDropped()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* Twenty-five parties, each with a 1,000-character statement: whole, the one deadlock is over the 32 KB cap. */
            var statement = "UPDATE dbo.Orders SET qty = qty + 1 WHERE note = '" + new string('n', 1_100) + "'";
            await PlantDeadlockGraphAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), ManyPartyGraph(25, victim: 25, statement));
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, InvestigationEvidenceCapture.DeadlockMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "deadlocks", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var deadlock = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "deadlocks"));
            var parties = deadlock["parties"]!.AsArray();
            Assert.Equal(InvestigationEvidenceCapture.DeadlockPartiesMax, parties.Count);
            Assert.Equal(25 - InvestigationEvidenceCapture.DeadlockPartiesMax, deadlock["parties_dropped"]!.GetValue<int>());
            Assert.Null(deadlock["graph_withheld"]);
            Assert.True(parties[0]!["is_victim"]!.GetValue<bool>());
            Assert.Equal("process25", parties[0]!["process_id"]!.GetValue<string>());
            Assert.Equal("tempdb.dbo.#t_____________0001", Assert.Single(deadlock["objects"]!.AsArray())!["object_name"]!.GetValue<string>());
        });
    }

    [Fact]
    public async Task ADeadlockStatementTheFilterNames_IsWithheldWhole_NotCutAndKept()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* The statement names a passphrase function past the 1,000-character cut: cut first, its head would be kept. */
            var statement = "UPDATE dbo.Vault SET v = 1 WHERE note = '" + new string('n', 1_100) + "' AND PWDCOMPARE(N'hunter2', h) = 1";
            await PlantDeadlockGraphAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), ManyPartyGraph(2, victim: 1, statement));
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, InvestigationEvidenceCapture.DeadlockMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "deadlocks", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "deadlocks");
            Assert.Equal("ready", section.State);
            Assert.DoesNotContain("dbo.Vault", section.ContentJson!, StringComparison.Ordinal);
            Assert.DoesNotContain("hunter2", section.ContentJson!, StringComparison.Ordinal);
            var row = Assert.Single(JsonNode.Parse(section.ContentJson!)!["rows"]!.AsArray())!;
            Assert.Equal(2, row["parties"]!.AsArray().Count);
            /* A statement withheld inside the graph is not the whole graph withheld (#9873). */
            Assert.Null(row["graph_withheld"]);
        });
    }

    [Fact]
    public async Task ADeadlockGraphTheFilterWithholdsWhole_SaysSo_AndKeepsItsTimeDatabaseAndVictim()
    {
        await RunAsync(async (setup, ct) =>
        {
            /* #9873: the filter's budget is spent before it reads the graph, so it returns the withheld marker for the whole document. */
            var statement = "UPDATE dbo.Orders SET qty = qty + 1 WHERE note = '" + new string('n', 1_100) + "'";
            await PlantDeadlockGraphAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), ManyPartyGraph(25, victim: 25, statement));
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, InvestigationEvidenceCapture.DeadlockMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "deadlocks", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var deadlock = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "deadlocks"));
            Assert.Equal(InvestigationEvidenceWithheld.GraphReason, deadlock["graph_withheld"]!.GetValue<string>());
            Assert.Empty(deadlock["parties"]!.AsArray());
            Assert.Empty(deadlock["objects"]!.AsArray());
            Assert.Null(deadlock["parties_dropped"]);
            Assert.Null(deadlock["is_parallel"]);
            /* The row's own columns are still read. */
            Assert.Equal("tempdb", deadlock["database_name"]!.GetValue<string>());
            Assert.Equal("process1", deadlock["victim_process_id"]!.GetValue<string>());
            Assert.Equal(AlertAt.AddMinutes(-1), DateTime.Parse(deadlock["deadlock_time"]!.GetValue<string>(), CultureInfo.InvariantCulture,
                DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal));
        }, judgeBudget: SpentBudget);
    }

    [Fact]
    public async Task AHeadBlockerWhoseReportTheFilterWithholdsWhole_SaysSo_AndKeepsTheChainsOwnColumns()
    {
        await RunAsync(async (setup, ct) =>
        {
            var report = BlockedProcessReport(blockingFrame: "<frame line=\"3\" stmtstart=\"10\" stmtend=\"90\" sqlhandle=\"0x0200ab\"/>");
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-1), report);
            var requestId = await OpenBlockingAndCaptureAsync(setup, ct);

            var head = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "head_blocker"));
            Assert.Equal(InvestigationEvidenceWithheld.ReportReason, head["report_withheld"]!.GetValue<string>());
            Assert.Equal(62, head["spid"]!.GetValue<int>());
            Assert.Equal("inferred", head["statement_source"]!.GetValue<string>());
            Assert.Null(head["input_buffer"]);
        }, judgeBudget: SpentBudget);
    }

    [Fact]
    public async Task ARegressionPlanTheFilterWithholdsWhole_SaysSo_InsteadOfReadingAsAMissingPlan()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantQueryStoreAsync(setup.Connection, ct, 504, 7, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 504, 8, 2, cpuUs: 8_000, lastExec: AlertAt.AddMinutes(-1));
            await PlantPlanAsync(setup.Connection, ct, 7, "N'Lisbon'");
            await PlantPlanAsync(setup.Connection, ct, 8, "N'Oslo'");
            var requestId = await OpenQueryPerformanceAndCaptureAsync(setup, ct);

            var target = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "regression_targets"));
            Assert.Equal(InvestigationEvidenceWithheld.PlanReason, target["good_plan_withheld"]!.GetValue<string>());
            Assert.Equal(InvestigationEvidenceWithheld.PlanReason, target["bad_plan_withheld"]!.GetValue<string>());
            Assert.Null(target["good_compiled"]);
            Assert.Null(target["bad_compiled"]);
            Assert.Equal(8_000, target["bad_cpu_per_exec_us"]!.GetValue<long>());
        }, judgeBudget: SpentBudget);
    }

    [Fact]
    public void ADeadlockGraphTheFilterWithholdsWhole_GivesARowWithNoPartiesAndTheReason()
    {
        var graph = ManyPartyGraph(25, victim: 25, "UPDATE dbo.Orders SET qty = 1");
        var filtered = SensitiveStatements.Xml(graph, SpentBudget());
        Assert.Equal(SensitiveStatements.PlaceholderText, filtered);

        var row = InvestigationEvidenceCapture.DeadlockRow(AlertAt, "tempdb", "process25", filtered!);

        Assert.Equal(InvestigationEvidenceWithheld.GraphReason, row["graph_withheld"]!.GetValue<string>());
        Assert.Empty(row["parties"]!.AsArray());
        Assert.Empty(row["objects"]!.AsArray());
        Assert.Null(row["parties_dropped"]);
        Assert.Equal("tempdb", row["database_name"]!.GetValue<string>());
        Assert.Equal("process25", row["victim_process_id"]!.GetValue<string>());
    }

    [Fact]
    public void ADeadlockGraphWithOneValueTheFilterCouldNotJudgeInTime_KeepsItsPartiesAndIsNotWithheld()
    {
        /* #9873: a value whose match timed out (the 250 ms per-value limit) counts as named, so only that value is withheld. The
           graph stays a graph, so the row keeps its victim and its parties up to the cap. Here the long statements time out. */
        var graph = ManyPartyGraph(25, victim: 25, "UPDATE dbo.Orders SET qty = 1 WHERE note = '" + new string('n', 1_100) + "'");
        var budget = new SensitiveStatements.JudgeBudget(
            SensitiveStatements.ReadBudget,
            judge: value => value.Length > 1_000 ? SensitiveStatements.Verdict.TimedOut : SensitiveStatements.Verdict.Clean,
            clock: static () => TimeSpan.Zero);
        var filtered = SensitiveStatements.Xml(graph, budget);
        Assert.NotEqual(SensitiveStatements.PlaceholderText, filtered);
        Assert.True(budget.TimedOut > 0);

        var row = InvestigationEvidenceCapture.DeadlockRow(AlertAt, "tempdb", "process25", filtered!);

        Assert.Null(row["graph_withheld"]);
        Assert.Equal(InvestigationEvidenceCapture.DeadlockPartiesMax, row["parties"]!.AsArray().Count);
        Assert.Equal(25 - InvestigationEvidenceCapture.DeadlockPartiesMax, row["parties_dropped"]!.GetValue<int>());
        Assert.Equal("process25", row["parties"]!.AsArray()[0]!["process_id"]!.GetValue<string>());
        Assert.Equal(SensitiveStatements.PlaceholderText, row["parties"]!.AsArray()[0]!["sql_text"]!.GetValue<string>());
    }

    [Fact]
    public void ADeadlockWithNoGraphOrOneThatDoesNotParse_IsNotSaidToBeWithheld()
    {
        Assert.Null(InvestigationEvidenceCapture.DeadlockRow(AlertAt, "tempdb", null, "")["graph_withheld"]);
        Assert.Null(InvestigationEvidenceCapture.DeadlockRow(AlertAt, "tempdb", null, "<deadlock><process-list>")["graph_withheld"]);
    }

    [Fact]
    public async Task ACompiledValueInAStatementTheFilterNames_IsNeverFrozen()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantQueryStoreAsync(setup.Connection, ct, 503, 5, 1, cpuUs: 1_000, lastExec: AlertAt.AddMinutes(-4));
            await PlantQueryStoreAsync(setup.Connection, ct, 503, 6, 2, cpuUs: 8_000, lastExec: AlertAt.AddMinutes(-1));
            const string Statement = "SELECT DECRYPTBYPASSPHRASE(@city, secret_col) FROM dbo.Vault";
            await PlantPlanAsync(setup.Connection, ct, 5, "N'hunter2'", Statement);
            await PlantPlanAsync(setup.Connection, ct, 6, "N'swordfish'", Statement);
            var requestId = await OpenQueryPerformanceAndCaptureAsync(setup, ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "regression_targets");
            var target = Assert.Single(Rows(new[] { section }, "regression_targets"));
            Assert.Null(target["good_compiled"]);
            Assert.Null(target["bad_compiled"]);
            Assert.DoesNotContain("hunter2", section.ContentJson!, StringComparison.Ordinal);
            Assert.DoesNotContain("swordfish", section.ContentJson!, StringComparison.Ordinal);
        });
    }

    /* #6002 review round 2: one slow section must not starve the one after it. query_stats is locked, so top_statements (the first
       High CPU section) runs into its own deadline; active_requests, read after it, is still recorded on the same pass, and the
       slow section freezes unavailable once its grace is over (a TimeoutException, never a collected message). */
    [Fact]
    public async Task ASlowSection_RunsIntoItsOwnDeadline_AndTheNextSectionIsStillRead()
    {
        await RunAsync(async (setup, ct) =>
        {
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert("resources", InvestigationEvidenceCapture.HighCpuMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "query_stats", WindowEnd.AddSeconds(5));
            await PlantRunAsync(setup.Connection, ct, "query_snapshots", WindowEnd.AddSeconds(5));

            await using var locker = await setup.DataSource.OpenConnectionAsync(ct);
            await new NpgsqlCommand("BEGIN", locker).ExecuteNonQueryAsync(ct);
            await new NpgsqlCommand("LOCK TABLE query_stats IN ACCESS EXCLUSIVE MODE", locker).ExecuteNonQueryAsync(ct);
            try
            {
                await setup.Capture.CaptureOnceAsync(ct);
                var first = await setup.Requests.ReadEvidenceAsync(requestId, ct);
                Assert.Equal("pending", Assert.Single(first, r => r.Section == "top_statements").State);
                Assert.Equal("ready", Assert.Single(first, r => r.Section == "active_requests").State);

                setup.Clock.Advance(TimeSpan.FromMinutes(25));
                await setup.Capture.CaptureOnceAsync(ct);
                var later = await setup.Requests.ReadEvidenceAsync(requestId, ct);
                var slow = Assert.Single(later, r => r.Section == "top_statements");
                Assert.Equal("ready", slow.State);
                var content = JsonNode.Parse(slow.ContentJson!)!;
                Assert.Equal("unavailable", content["status"]!.GetValue<string>());
                Assert.Equal("TimeoutException", content["error"]!.GetValue<string>());
                Assert.Empty(content["rows"]!.AsArray());
                Assert.Equal("ready", Assert.Single(later, r => r.Section == "active_requests").State);
            }
            finally
            {
                await new NpgsqlCommand("ROLLBACK", locker).ExecuteNonQueryAsync(CancellationToken.None);
            }
        }, sectionDeadline: TimeSpan.FromSeconds(1));
    }

    /* #6002 review round 2: a section whose grace starts so late that it is capped to nothing has a negative age until its anchor
       passes, so the grace never ends before the request ages out of the candidate query. A request takes a link only within
       half an hour of its open, so the late anchor is planted on the stored link (an alert stamped ahead of the service's clock).
       The pass inside the last HorizonMargin freezes the section. */
    [Fact]
    public async Task ALateLink_InsideTheLastMinutesOfTheHorizon_FreezesNotCollected_InsteadOfStayingPending()
    {
        await RunAsync(async (setup, ct) =>
        {
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, AlertEngine.BlockingWatermarkMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "blocked_process_report", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var joinedAt = AlertAt.AddMinutes(2);
            Assert.Equal(requestId, (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, InvestigationEvidenceCapture.DeadlockMetric, joinedAt), ct)).RequestId);

            /* Five hours fifty-six minutes in, the pass sees the deadlocks link stamped two minutes ahead of its clock. */
            setup.Clock.Advance(TimeSpan.FromHours(5) + TimeSpan.FromMinutes(55));
            await DarlingMcpTestData.ExecAsync(setup.Connection, ct,
                "UPDATE config.investigation_request_alerts SET alert_time = $1 WHERE request_id = $2 AND metric_name = $3",
                DateTime.SpecifyKind(setup.Clock.Now.AddMinutes(2), DateTimeKind.Utc), requestId, InvestigationEvidenceCapture.DeadlockMetric);
            await setup.Capture.CaptureOnceAsync(ct);

            var deadlocks = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "deadlocks");
            Assert.Equal("not_collected", deadlocks.State);
        });
    }

    /* #6002 review round 2: the write-time scrub can swap a short value for the 34-character placeholder where the capture's judge
       let it through, growing content the capture filled to the cap. The section is stored unavailable, the check never fires and the
       other section of the batch commits. */
    [Fact]
    public async Task ContentThatTheWriteScrubGrowsPastTheCap_IsStoredUnavailable_AndTheBatchCommits()
    {
        await RunAsync(async (setup, ct) =>
        {
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, AlertEngine.BlockingWatermarkMetric, AlertAt), ct)).RequestId!.Value;
            Assert.Equal(InvestigationToolCore.MaxEvidenceBytes, InvestigationRequestStore.EvidenceContentCapBytes);
            var rowCount = 1;
            string Content(int rows) => new JsonObject
            {
                ["window_start"] = "2026-01-01T00:00:00Z",
                ["window_end"] = "2026-01-01T00:10:00Z",
                ["rows"] = new JsonArray(Enumerable.Range(0, rows).Select(_ => (JsonNode?)new JsonObject { ["s"] = "pwdencrypt" }).ToArray()),
            }.ToJsonString();
            while (EvidenceSectionFit.StoredBytes(Content(rowCount + 1)) <= InvestigationToolCore.MaxEvidenceBytes)
                rowCount++;
            var content = Content(rowCount);
            Assert.True(EvidenceSectionFit.StoredBytes(content) <= InvestigationToolCore.MaxEvidenceBytes);
            var scrubbed = DerivedStoreScrub.Json(content)!;
            Assert.True(EvidenceSectionFit.StoredBytes(scrubbed) > InvestigationToolCore.MaxEvidenceBytes);

            await setup.Requests.RecordEvidenceAsync(requestId, ServerId, new[]
            {
                new InvestigationEvidenceWrite("blocking_chains", "ready", content),
                new InvestigationEvidenceWrite("head_blocker", "ready", Content(0)),
            }, ct);

            var stored = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            var big = Assert.Single(stored, r => r.Section == "blocking_chains");
            Assert.Equal("ready", big.State);
            var node = JsonNode.Parse(big.ContentJson!)!;
            Assert.Equal("unavailable", node["status"]!.GetValue<string>());
            Assert.Equal("EvidenceTooLarge", node["error"]!.GetValue<string>());
            Assert.Equal("2026-01-01T00:10:00Z", node["window_end"]!.GetValue<string>());
            Assert.Empty(node["rows"]!.AsArray());
            Assert.DoesNotContain("pwdencrypt", big.ContentJson!, StringComparison.Ordinal);
            Assert.Equal("ready", Assert.Single(stored, r => r.Section == "head_blocker").State);
        });
    }

    /* #6002 review round 2: content the write scrub withholds whole comes back null; a ready row is stored unavailable, never null. */
    [Fact]
    public async Task ContentThatTheWriteScrubWithholds_IsStoredUnavailable_NeverAsNullOnAReadyRow()
    {
        await RunAsync(async (setup, ct) =>
        {
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, AlertEngine.BlockingWatermarkMetric, AlertAt), ct)).RequestId!.Value;
            const string unreadable = "{\"window_start\": ";
            Assert.Null(DerivedStoreScrub.Json(unreadable));

            await setup.Requests.RecordEvidenceAsync(requestId, ServerId, new[]
            {
                new InvestigationEvidenceWrite("blocking_chains", "ready", unreadable),
            }, ct);

            var row = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "blocking_chains");
            Assert.Equal("ready", row.State);
            Assert.NotNull(row.ContentJson);
            Assert.Equal("EvidenceWithheld", JsonNode.Parse(row.ContentJson!)!["error"]!.GetValue<string>());
        });
    }

    /* #6002 review round 2: the statement filter is synchronous, so the rows loop stops at cancellation instead of finishing. */
    [Fact]
    public void FilterWork_StopsAtCancellation_BetweenRows()
    {
        var rows = Enumerable.Range(0, 3).Select(i => new JsonObject { ["n"] = i }).ToList();
        Assert.Equal(3, InvestigationEvidenceCapture.ScrubRows(rows, CancellationToken.None).Count);
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Assert.Throws<OperationCanceledException>(() => InvestigationEvidenceCapture.ScrubRows(rows, cancelled.Token));
    }

    private static async Task<Guid> OpenDeadlocksAndCaptureAsync(Setup setup, CancellationToken ct)
    {
        var requestId = (await setup.Requests.OpenOrJoinAsync(
            Alert(InvestigationFamily.Blocking, AlertEngine.DeadlockWatermarkMetric, AlertAt), ct)).RequestId!.Value;
        await PlantRunAsync(setup.Connection, ct, "deadlocks", WindowEnd.AddSeconds(5));
        await setup.Capture.CaptureOnceAsync(ct);
        return requestId;
    }

    private static JsonNode Content(IReadOnlyList<InvestigationEvidenceRow> evidence, string section) =>
        JsonNode.Parse(Assert.Single(evidence, r => r.Section == section).ContentJson!)!;

    private static string WindowStartText(DateTime at) => at.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    [Fact]
    public async Task TheDeadlockSection_HoldsWhatWasCollectedInTheAlertsHour()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantDeadlockAsync(setup.Connection, ct, AlertAt.AddMinutes(-40), "dbo.InTheHour", "ix", AlertAt.AddMinutes(-39));
            await PlantDeadlockAsync(setup.Connection, ct, AlertAt.AddMinutes(-70), "dbo.CollectedLate", "ix", AlertAt.AddMinutes(-5));
            await PlantDeadlockAsync(setup.Connection, ct, AlertAt.AddMinutes(-65), "dbo.BeforeTheHour", "ix", AlertAt.AddMinutes(-64));
            var evidence = await setup.Requests.ReadEvidenceAsync(await OpenDeadlocksAndCaptureAsync(setup, ct), ct);

            Assert.Equal(new[] { "dbo.InTheHour", "dbo.CollectedLate" },
                Rows(evidence, "deadlocks").Select(r => r["objects"]![0]!["object_name"]!.GetValue<string>()).ToArray());
            Assert.Equal(WindowStartText(AlertAt.AddHours(-1)), Content(evidence, "deadlocks")["window_start"]!.GetValue<string>());
        });
    }

    [Fact]
    public async Task TheBlockingSections_HoldWhatWasCollectedInTheAlertsHour()
    {
        await RunAsync(async (setup, ct) =>
        {
            var report = BlockedProcessReport(blockingFrame: null);
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-40), report, 70, 55, collectedAt: AlertAt.AddMinutes(-39));
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-70), report, 71, 56, collectedAt: AlertAt.AddMinutes(-5));
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-65), report, 72, 57, collectedAt: AlertAt.AddMinutes(-64));
            var evidence = await setup.Requests.ReadEvidenceAsync(await OpenBlockingAndCaptureAsync(setup, ct), ct);

            Assert.Equal(new[] { 70, 71 }, Rows(evidence, "blocking_chains").Select(r => r["blocked_spid"]!.GetValue<int>()).ToArray());
            Assert.Equal(new[] { 55, 56 }, Rows(evidence, "head_blocker").Select(r => r["spid"]!.GetValue<int>()).ToArray());
            Assert.Equal(WindowStartText(AlertAt.AddHours(-1)), Content(evidence, "blocking_chains")["window_start"]!.GetValue<string>());
        });
    }

    /// <summary>A report between two of the monitor's own sessions does not alert, so it does not hide the snapshots either.</summary>
    [Fact]
    public async Task TheBlockingSections_ReadTheSnapshots_WhenTheHourHasNoReportThatAlerts()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), BlockedProcessReport(blockingFrame: null), 90, 91,
                clientApp: MonitorApplicationNames.Darling);
            await PlantBlockingSnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-31), 70, 55, 9000);
            await PlantBlockingSnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-30), 70, 55, 69000);
            await PlantBlockingSnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-30), 71, 71, 99000);
            var evidence = await setup.Requests.ReadEvidenceAsync(await OpenBlockingAndCaptureAsync(setup, ct), ct);

            var chain = Assert.Single(Rows(evidence, "blocking_chains"));
            Assert.Equal((70, 55, 55, 69000L), (chain["blocked_spid"]!.GetValue<int>(), chain["blocking_spid"]!.GetValue<int>(),
                chain["head_blocker_spid"]!.GetValue<int>(), chain["wait_time_ms"]!.GetValue<long>()));
            Assert.Equal("dmv_snapshot", chain["source"]!.GetValue<string>());
            var head = Assert.Single(Rows(evidence, "head_blocker"));
            Assert.Equal(55, head["spid"]!.GetValue<int>());
            Assert.Equal("app_login", head["login_name"]!.GetValue<string>());
            Assert.Equal("UPDATE dbo.Orders SET x = 1", head["statement_text"]!.GetValue<string>());
            Assert.Equal("dmv_snapshot", head["source"]!.GetValue<string>());
        });
    }

    /// <summary>The alert counts a snapshot wait beside the reports of other sessions, also when the report comes in after the alert.</summary>
    [Theory]
    [InlineData(-180)]
    [InlineData(30)]
    public async Task TheBlockingSections_HoldASnapshotWait_BesideAReportOfAnotherPair(int reportSecondsAfterAlert)
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddSeconds(reportSecondsAfterAlert), BlockedProcessReport(blockingFrame: null), 70, 55);
            await PlantBlockingSnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 80, 65, 99000);
            var evidence = await setup.Requests.ReadEvidenceAsync(await OpenBlockingAndCaptureAsync(setup, ct), ct);

            Assert.Equal(new[] { (80, 65, 99000L, "dmv_snapshot"), (70, 55, 12000L, "blocked_process_report") },
                Rows(evidence, "blocking_chains").Select(r => (r["blocked_spid"]!.GetValue<int>(), r["head_blocker_spid"]!.GetValue<int>(),
                    r["wait_time_ms"]!.GetValue<long>(), r["source"]!.GetValue<string>())).ToArray());
            Assert.Equal(new[] { (65, "dmv_snapshot"), (55, "blocked_process_report") },
                Rows(evidence, "head_blocker").Select(r => (r["spid"]!.GetValue<int>(), r["source"]!.GetValue<string>())).ToArray());
        });
    }

    /// <summary>A snapshot in the report's minute is the same wait, and one in a later minute is another row of the same pair.</summary>
    [Fact]
    public async Task TheBlockingSections_KeepTheReportOfAPair_WithTheLongestWaitOfBothSources()
    {
        await RunAsync(async (setup, ct) =>
        {
            var minute = AlertAt.AddMinutes(-10).AddSeconds(-AlertAt.Second);
            await PlantBlockedReportAsync(setup.Connection, ct, minute.AddSeconds(10), BlockedProcessReport(blockingFrame: null), 70, 55);
            await PlantBlockingSnapshotAsync(setup.Connection, ct, minute.AddSeconds(40), 70, 55, 99000);
            await PlantBlockingSnapshotAsync(setup.Connection, ct, minute.AddSeconds(100), 70, 55, 69000);
            var evidence = await setup.Requests.ReadEvidenceAsync(await OpenBlockingAndCaptureAsync(setup, ct), ct);

            var chain = Assert.Single(Rows(evidence, "blocking_chains"));
            Assert.Equal((70, 99000L, "blocked_process_report"),
                (chain["blocked_spid"]!.GetValue<int>(), chain["wait_time_ms"]!.GetValue<long>(), chain["source"]!.GetValue<string>()));
            Assert.NotNull(chain["report_xml"]);
            var head = Assert.Single(Rows(evidence, "head_blocker"));
            Assert.Equal((55, 2, 99000L, "blocked_process_report"), (head["spid"]!.GetValue<int>(), head["reports_in_chain"]!.GetValue<int>(),
                head["max_wait_time_ms"]!.GetValue<long>(), head["source"]!.GetValue<string>()));
            Assert.NotNull(head["input_buffer"]);
        });
    }

    /// <summary>Two waits of one pair: the row must not show the report of the short one with the time of the long one.</summary>
    [Fact]
    public async Task TheBlockingSections_KeepALaterLongerWaitOfAPair_ApartFromItsEarlierReport()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-43), BlockedProcessReport(blockingFrame: null), 70, 55);
            await PlantBlockingSnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), 70, 55, 99000);
            var evidence = await setup.Requests.ReadEvidenceAsync(await OpenBlockingAndCaptureAsync(setup, ct), ct);

            var chain = Assert.Single(Rows(evidence, "blocking_chains"));
            Assert.Equal((99000L, "dmv_snapshot"), (chain["wait_time_ms"]!.GetValue<long>(), chain["source"]!.GetValue<string>()));
            Assert.Null(chain["report_xml"]);
        });
    }

    /// <summary>Either blocking collector can open the request, so either one's run is enough once the grace is over.</summary>
    [Theory]
    [InlineData("blocked_process_report", "dmv_blocking_snapshot")]
    [InlineData("dmv_blocking_snapshot", "blocked_process_report")]
    public async Task TheBlockingSections_AreReadyAfterTheGrace_WhenOneCollectorRan_AndNameTheOther(string ran, string notRun)
    {
        await RunAsync(async (setup, ct) =>
        {
            if (ran == "blocked_process_report")
                await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), BlockedProcessReport(blockingFrame: null), 70, 55);
            else
                await PlantBlockingSnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), 70, 55, 99000);
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Blocking, AlertEngine.BlockingWatermarkMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, ran, WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);
            Assert.All(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => Assert.Equal("pending", r.State));

            setup.Clock.Advance(TimeSpan.FromMinutes(30));
            await setup.Capture.CaptureOnceAsync(ct);
            var evidence = await setup.Requests.ReadEvidenceAsync(requestId, ct);
            Assert.Equal(70, Assert.Single(Rows(evidence, "blocking_chains"))["blocked_spid"]!.GetValue<int>());
            Assert.Equal(55, Assert.Single(Rows(evidence, "head_blocker"))["spid"]!.GetValue<int>());
            foreach (var section in new[] { "blocking_chains", "head_blocker" })
                Assert.Equal(notRun, Assert.Single(Content(evidence, section)["collectors_not_run"]!.AsArray())!.GetValue<string>());
        });
    }

    [Fact]
    public async Task TheDeadlockSection_CountsTheDeadlocksItsRowLimitLeavesOut()
    {
        await RunAsync(async (setup, ct) =>
        {
            for (var i = 1; i <= 12; i++)
                await PlantDeadlockAsync(setup.Connection, ct, AlertAt.AddMinutes(-i), "dbo.T" + i, "ix");
            var evidence = await setup.Requests.ReadEvidenceAsync(await OpenDeadlocksAndCaptureAsync(setup, ct), ct);

            Assert.Equal(10, Rows(evidence, "deadlocks").Count);
            Assert.Equal(2, Content(evidence, "deadlocks")["rows_dropped"]?.GetValue<int>());
        });
    }

    [Fact]
    public async Task TheBlockingSections_CountThePairsAndHeadsTheirRowLimitLeavesOut()
    {
        await RunAsync(async (setup, ct) =>
        {
            for (var i = 1; i <= 12; i++)
                await PlantBlockedReportAsync(setup.Connection, ct, AlertAt.AddMinutes(-i), BlockedProcessReport(blockingFrame: null), 100 + i, 200 + i);
            var evidence = await setup.Requests.ReadEvidenceAsync(await OpenBlockingAndCaptureAsync(setup, ct), ct);

            foreach (var section in new[] { "blocking_chains", "head_blocker" })
            {
                Assert.Equal(10, Rows(evidence, section).Count);
                Assert.Equal(2, Content(evidence, section)["rows_dropped"]?.GetValue<int>());
            }
        });
    }

    private static List<JsonNode> Rows(IReadOnlyList<InvestigationEvidenceRow> evidence, string section)
    {
        var row = Assert.Single(evidence, r => r.Section == section);
        Assert.Equal("ready", row.State);
        return JsonNode.Parse(row.ContentJson!)!["rows"]!.AsArray().Select(r => r!).ToList();
    }

    private static async Task<Guid> OpenBlockingAndCaptureAsync(Setup setup, CancellationToken ct)
    {
        var requestId = (await setup.Requests.OpenOrJoinAsync(
            Alert(InvestigationFamily.Blocking, AlertEngine.BlockingWatermarkMetric, AlertAt), ct)).RequestId!.Value;
        await PlantRunAsync(setup.Connection, ct, "blocked_process_report", WindowEnd.AddSeconds(5));
        await PlantRunAsync(setup.Connection, ct, "dmv_blocking_snapshot", WindowEnd.AddSeconds(5));
        await setup.Capture.CaptureOnceAsync(ct);
        return requestId;
    }

    private static async Task<Guid> OpenQueryPerformanceAndCaptureAsync(Setup setup, CancellationToken ct)
    {
        var requestId = (await setup.Requests.OpenOrJoinAsync(
            Alert(InvestigationFamily.QueryPerformance, "Long-Running Query", AlertAt), ct)).RequestId!.Value;
        await PlantRunAsync(setup.Connection, ct, "query_store", WindowEnd.AddSeconds(5));
        await setup.Capture.CaptureOnceAsync(ct);
        return requestId;
    }

    private static string BlockedProcessReport(string? blockingFrame) =>
        "<blocked-process-report monitorLoop=\"7\">"
        + "<blocked-process><process id=\"process1\" spid=\"61\" ecid=\"0\" status=\"suspended\" waitresource=\"KEY: 5:72057594 (a1)\">"
        + "<executionStack><frame line=\"1\" stmtstart=\"0\" stmtend=\"-1\" sqlhandle=\"0x0200cd\"/></executionStack>"
        + "<inputbuf>SELECT * FROM dbo.Orders WHERE id = 1</inputbuf></process></blocked-process>"
        + "<blocking-process><process status=\"" + (blockingFrame is null ? "sleeping" : "suspended") + "\" spid=\"62\" ecid=\"0\">"
        + (blockingFrame is null ? "<executionStack/>" : "<executionStack>" + blockingFrame + "</executionStack>")
        + "<inputbuf>EXEC dbo.UpdateOrders @id = 1</inputbuf></process></blocking-process>"
        + "</blocked-process-report>";

    private static Task PlantBlockedReportAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, string reportXml, int blockedSpid = 61, int blockingSpid = 62, string? database = null,
        DateTime? collectedAt = null, string? clientApp = null) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO blocked_process_reports
    (blocked_report_id, collection_time, server_id, server_name, event_time, wait_time_ms, blocking_spid, blocked_spid,
     blocked_ecid, blocking_ecid, blocking_status, database_name, blocked_sql_text, blocking_sql_text, blocked_process_report_xml,
     blocked_client_app, blocking_client_app)
VALUES ($1, $2, $3, $4, $5, 12000, $8, $9, 0, 0, NULL, $6, 'SELECT * FROM dbo.Orders WHERE id = 1', 'EXEC dbo.UpdateOrders @id = 1', $7, $10, $10)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectedAt ?? at.AddSeconds(5)), ServerId, ServerName, DarlingMcpTestData.Naive(at), database ?? Db, reportXml,
            blockingSpid, blockedSpid, clientApp ?? "App");

    private static Task PlantBlockingSnapshotAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, int blockedSpid, int blockingSpid, int waitMs) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO dmv_blocking_snapshots
    (collection_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms,
     blocking_status, blocking_sql_text, blocking_login_name)
VALUES ($1, $2, $3, $4, $2, $5, $6, $7, $8, 'sleeping', 'UPDATE dbo.Orders SET x = 1', 'app_login')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, Db, blockedSpid, blockingSpid, waitMs);

    private static Task PlantCachedStatementAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, string sqlHandle, int start, int end, string text) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
                         sql_handle, plan_handle, statement_start_offset, statement_end_offset, query_text, delta_execution_count,
                         delta_worker_time, delta_elapsed_time, delta_logical_reads, min_dop, max_dop)
VALUES ($1, $2, $3, $4, $5, '0xQH6002', '0xQPH6002', $6, '0xPLANH', $7, $8, $9, 1, 100, 100, 1, 1, 1)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, Db, sqlHandle, start, end, text);

    private static string DeadlockGraph(string objectName, string indexName) =>
        "<deadlock><victim-list><victimProcess id=\"process1\"/></victim-list><process-list>"
        + "<process id=\"process1\" spid=\"61\" lockMode=\"U\" isolationlevel=\"read committed (2)\" currentdbname=\"tempdb\">"
        + "<executionStack><frame procname=\"adhoc\" line=\"1\">UPDATE t SET x = 1</frame></executionStack><inputbuf>UPDATE t SET x = 1</inputbuf></process>"
        + "<process id=\"process2\" spid=\"62\" lockMode=\"X\" isolationlevel=\"read committed (2)\" currentdbname=\"tempdb\">"
        + "<executionStack><frame procname=\"adhoc\" line=\"1\">DELETE t</frame></executionStack><inputbuf>DELETE t</inputbuf></process>"
        + "</process-list><resource-list>"
        + "<keylock hobtid=\"72057594\" dbid=\"2\" objectname=\"" + objectName + "\" indexname=\"" + indexName + "\" id=\"lock1\" mode=\"X\" associatedObjectId=\"72057594\">"
        + "<owner-list><owner id=\"process2\" mode=\"X\"/></owner-list><waiter-list><waiter id=\"process1\" mode=\"U\" requestType=\"wait\"/></waiter-list></keylock>"
        + "</resource-list></deadlock>";

    /// <summary>A deadlock of <paramref name="parties"/> processes on one temporary-table key lock, each running
    /// <paramref name="statement"/>; <c>process{victim}</c> is the victim.</summary>
    private static string ManyPartyGraph(int parties, int victim, string statement)
    {
        var text = System.Security.SecurityElement.Escape(statement);
        var processes = string.Concat(Enumerable.Range(1, parties).Select(i =>
            "<process id=\"process" + i + "\" spid=\"" + (60 + i) + "\" lockMode=\"U\" isolationlevel=\"read committed (2)\" currentdbname=\"tempdb\">"
            + "<executionStack><frame procname=\"adhoc\" line=\"1\">" + text + "</frame></executionStack><inputbuf>" + text + "</inputbuf></process>"));
        return "<deadlock><victim-list><victimProcess id=\"process" + victim + "\"/></victim-list><process-list>" + processes
            + "</process-list><resource-list>"
            + "<keylock hobtid=\"72057594\" dbid=\"2\" objectname=\"tempdb.dbo.#t_____________0001\" indexname=\"PK_t\" id=\"lock1\" mode=\"X\" associatedObjectId=\"72057594\">"
            + "<owner-list><owner id=\"process1\" mode=\"X\"/></owner-list><waiter-list><waiter id=\"process2\" mode=\"U\" requestType=\"wait\"/></waiter-list></keylock>"
            + "</resource-list></deadlock>";
    }

    private static Task PlantDeadlockGraphAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, string graph) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, database_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1, $2, $3, $4, 'tempdb', $5, 'process1', NULL, $6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at.AddSeconds(5)), ServerId, ServerName, DarlingMcpTestData.Naive(at), graph);

    private static Task PlantDeadlockAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, string objectName, string indexName, DateTime? collectedAt = null) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, database_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1, $2, $3, $4, 'tempdb', $5, 'process1', 'UPDATE t SET x = 1', $6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectedAt ?? at.AddSeconds(5)), ServerId, ServerName, DarlingMcpTestData.Naive(at),
            DeadlockGraph(objectName, indexName));

    private static Task PlantQueryStoreAsync(
        NpgsqlConnection connection, CancellationToken ct, long queryId, long planId, long intervalId, long cpuUs, DateTime lastExec) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time, last_execution_time, query_hash, query_plan_hash,
     execution_count, avg_cpu_time_us, avg_duration_us, is_forced_plan, force_failure_count, avg_rowcount)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Regular', NULL, $8, $9, $9, $10, '0xQH' || $6::text, '0xQPH' || $7::text, 50, $11, $11, false, 0, 1)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(lastExec.AddMinutes(1)), ServerId, ServerName, Db, queryId, planId, intervalId,
            DarlingMcpTestData.Naive(lastExec.AddMinutes(-30)), DarlingMcpTestData.Naive(lastExec), cpuUs);

    /// <summary>
    /// A stored Query Store plan whose one parameter, <c>@city</c>, was compiled for <paramref name="compiledValue"/>. With <paramref name="planHash"/> the statement names
    /// that <c>QueryPlanHash</c>, as a plan from SQL Server does.
    /// </summary>
    private static async Task PlantPlanAsync(
        NpgsqlConnection connection, CancellationToken ct, long planId, string compiledValue,
        string statement = "SELECT * FROM dbo.Customers WHERE city = @city", string? planHash = null)
    {
        var plan = "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\"><BatchSequence><Batch><Statements>"
            + "<StmtSimple StatementText=\"" + System.Security.SecurityElement.Escape(statement) + "\" StatementId=\"1\" StatementType=\"SELECT\""
            + (planHash is null ? "" : " QueryPlanHash=\"" + System.Security.SecurityElement.Escape(planHash) + "\"") + ">"
            + "<QueryPlan CachedPlanSize=\"16\"><ParameterList><ColumnReference Column=\"@city\" ParameterDataType=\"nvarchar(40)\" ParameterCompiledValue=\""
            + System.Security.SecurityElement.Escape(compiledValue) + "\"/></ParameterList>"
            + "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";
        var digest = PayloadDimensions.Digest(plan);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            digest, plan, DarlingMcpTestData.Naive(AlertAt));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, $2, $3, $4, $5, $6)",
            ServerId, Db, planId, digest, "0xQPH" + planId, DarlingMcpTestData.Naive(AlertAt));
    }

    private static async Task PlantTempDbStatAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at,
        double reservedMb, double unallocatedMb, double logTotalMb, double logUsedMb, double logUsedPct,
        string? logReuseWait, string? holdupReason, int? holderSpid, string? holderLogin, string? holderProgram,
        DateTime? holderBegin, long? holderLogBytesUsed) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.tempdb_stats
                  (collection_id, collection_time, server_id, server_name,
                   user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
                   total_reserved_mb, unallocated_mb, max_size_mb,
                   log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason,
                   holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName,
            reservedMb * 0.5, reservedMb * 0.3, reservedMb * 0.2, reservedMb, unallocatedMb, 8192.0,
            logTotalMb, logUsedMb, logUsedPct, logReuseWait, holdupReason,
            holderSpid, holderLogin, holderProgram, holderBegin is null ? null : DarlingMcpTestData.Naive(holderBegin.Value), holderLogBytesUsed);

    private static async Task PlantTempDbQuerySnapshotAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, int spid,
        string login, string host, string program, double tempdbCurrentMb, double tranLogUsedMb, string queryText) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.query_snapshots
                  (collection_id, collection_time, server_id, server_name, session_id, request_id,
                   database_name, login_name, host_name, program_name, status, wait_type,
                   total_elapsed_time_ms, tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
                   tran_start_time, open_transaction_count, query_text)
              VALUES ($1,$2,$3,$4,$5,0,$6,$7,$8,$9,'running','WRITELOG',12000,$10,$10,$11,$12,1,$13)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, spid,
            Db, login, host, program, tempdbCurrentMb, tranLogUsedMb, DarlingMcpTestData.Naive(at.AddMinutes(-8)), queryText);

    [Theory]
    [InlineData(AlertEngine.TempDbSpacePersistenceMetric)]
    [InlineData(AlertEngine.TempDbLogSpacePersistenceMetric)]
    [InlineData(AlertEngine.TempDbGrowthFitPersistenceMetric)]
    public async Task ATempDbAlertRequest_FreezesTimelineLogHoldersAndActiveQueries_WithinBudget(string metric)
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantTempDbStatAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), 4096, 1024, 1024, 870, 85.0,
                "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 72, "etl_writer", "BulkLoader", AlertAt.AddMinutes(-10), 650_000_000);
            /* #9247 noise row: NOTHING with no holder — stays in timeline, never in log_holders. */
            await PlantTempDbStatAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 512, 4096, 128, 96, 75.0,
                "NOTHING", "NOTHING", null, null, null, null, null);
            await PlantTempDbQuerySnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 72,
                "etl_writer", "etl-batch-host", "BulkLoader", 1800.0, 620.0, "INSERT INTO #stage SELECT 'CANARYTEMPDB' FROM dbo.Orders");
            /* W1: a user-DB writer with large tran_log_used_mb but zero tempdb usage must not qualify for active_queries. */
            await PlantTempDbQuerySnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 88,
                "app_writer", "app-worker", "OrderService", 0.0, 5000.0, "UPDATE dbo.Orders SET Status = 1");

            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Resources, metric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "tempdb_stats", WindowEnd.AddSeconds(5));
            await PlantRunAsync(setup.Connection, ct, "query_snapshots", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var row = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "tempdb"));
            Assert.Equal(2, row["timeline"]!.AsArray().Count);
            var holder = Assert.Single(row["log_holders"]!.AsArray());
            Assert.Equal(72, holder!["session_id"]!.GetValue<long>());
            Assert.Equal("etl_writer", holder["login_name"]!.GetValue<string>());
            var active = Assert.Single(row["active_queries"]!.AsArray());
            Assert.Equal(72, active!["session_id"]!.GetValue<long>());
            Assert.Contains("CANARYTEMPDB", active["sql_text"]!.GetValue<string>(), StringComparison.Ordinal);
            Assert.Null(active["tran_start_time"]);
            Assert.DoesNotContain("Z", active["tran_start_time_server_local"]!.GetValue<string>(), StringComparison.Ordinal);

            /* metadataOnly masks sql_text, login_name, and host_name. */
            var sources = await new PgInvestigationBriefSourceReader(setup.DataSource, utcNow: () => setup.Clock.Now).ReadAsync(requestId, ct);
            var masked = InvestigationBriefComposer.Compose(sources!, DarlingInvestigationBriefTools.Tools, McpDataDetail.MetadataOnly, setup.Clock.Now);
            Assert.Contains("tempdb", masked, StringComparison.Ordinal);
            Assert.DoesNotContain("CANARYTEMPDB", masked, StringComparison.Ordinal);
            Assert.DoesNotContain("etl_writer", masked, StringComparison.Ordinal);
            Assert.DoesNotContain("etl-batch-host", masked, StringComparison.Ordinal);
        });
    }

    /// <summary>#13661: one session id in two databases of an Azure SQL Database server is two of the tempdb users listed.</summary>
    [Fact]
    public async Task ATempDbRequest_OneSessionIdInTwoAzureDatabases_ListsBoth()
    {
        await RunAsync(async (setup, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(setup.Connection, ct, "UPDATE servers SET sql_engine_edition = 5 WHERE server_id = $1", ServerId);
            await PlantTempDbQuerySnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 72, "etl", "host", "BulkLoader", 1800.0, 620.0, "SELECT 1");
            await DarlingMcpTestData.ExecAsync(setup.Connection, ct, "UPDATE collect.query_snapshots SET database_name = 'Other' WHERE server_id = $1", ServerId);
            await PlantTempDbQuerySnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 72, "etl", "host", "BulkLoader", 900.0, 620.0, "SELECT 1");
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Resources, AlertEngine.TempDbSpacePersistenceMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "tempdb_stats", WindowEnd.AddSeconds(5));
            await PlantRunAsync(setup.Connection, ct, "query_snapshots", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var row = Assert.Single(Rows(await setup.Requests.ReadEvidenceAsync(requestId, ct), "tempdb"));
            Assert.Equal(new[] { "Other", Db }, row["active_queries"]!.AsArray().Select(q => q!["database_name"]!.GetValue<string>()));
        });
    }

    private static List<JsonObject> TempDbTimelineRows(int count, int padding) => Enumerable.Range(0, count).Select(i => new JsonObject
    {
        ["collection_time"] = AlertAt.AddMinutes(-i).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
        ["total_reserved_mb"] = 1024 + i,
        ["log_used_percent"] = 85.0,
        ["log_reuse_wait_desc"] = new string('t', padding),
    }).ToList();

    private static List<JsonObject> TempDbHolderRows() =>
        new() { new JsonObject { ["session_id"] = 72, ["login_name"] = "etl_writer", ["samples"] = 4 } };

    private static List<JsonObject> TempDbQueryRows(int count, int textChars) => Enumerable.Range(0, count).Select(i => new JsonObject
    {
        ["session_id"] = 100 + i,
        ["sql_text"] = new string('x', textChars),
    }).ToList();

    /// <summary>#10367: the section as the store holds it, the row run through the same <c>Fit</c> a capture ends in, parsed. An
    /// assert on the row <c>FitTempDbRow</c> returns would pass whether the row survived the fit or was dropped whole.</summary>
    private static (JsonObject Row, string Stored) StoredTempDbSection(JsonObject fitted)
    {
        var stored = EvidenceSectionFit.Fit(WindowStart, WindowEnd, new List<JsonObject> { fitted });
        Assert.True(EvidenceSectionFit.StoredBytes(stored) <= EvidenceSectionFit.MaxSectionBytes);
        var content = JsonNode.Parse(stored)!.AsObject();
        Assert.Null(content["rows_dropped"]);
        Assert.Null(content["status"]);
        return (Assert.Single(content["rows"]!.AsArray())!.AsObject(), stored);
    }

    /// <summary>#10367: only <c>active_queries</c> has to shrink. The queries come off the tail and say how many went, the
    /// timeline and the log holders stay whole, and the count's own bytes count against the cap: the sweep walks the query size
    /// through one whole trim step, so the cut lands on both sides of the point where the count field tips the row over.</summary>
    [Fact]
    public void TempDbEvidence_WhenOnlyActiveQueriesMustShrink_KeepsTheRowAndCountsTheCut()
    {
        var timeline = TempDbTimelineRows(20, 0);
        var holders = TempDbHolderRows();
        for (var textChars = 3600; textChars < 4000; textChars++)
        {
            var fitted = EvidenceSectionFit.FitTempDbRow(
                WindowStart, WindowEnd, timeline, holders, TempDbQueryRows(10, textChars));
            var (row, _) = StoredTempDbSection(fitted);

            var kept = row["active_queries"]!.AsArray().Count;
            Assert.InRange(kept, 1, 9);
            Assert.Equal(10 - kept, row["active_queries_dropped"]!.GetValue<int>());
            Assert.Null(row["timeline_dropped"]);
            Assert.Equal(20, row["timeline"]!.AsArray().Count);
            Assert.Equal(holders[0].ToJsonString(), Assert.Single(row["log_holders"]!.AsArray())!.ToJsonString());
        }
    }

    /// <summary>#10367: timeline rows so large that dropping every active query still leaves the row over the cap. The timeline
    /// comes off its tail too, keeps at least one point, and both cuts are counted.</summary>
    [Fact]
    public void TempDbEvidence_WhenTheTimelineMustShrinkToo_KeepsTheRowAndCountsBothCuts()
    {
        var holders = TempDbHolderRows();
        var fitted = EvidenceSectionFit.FitTempDbRow(
            WindowStart, WindowEnd, TempDbTimelineRows(20, 2000), holders, TempDbQueryRows(10, 500));
        var (row, _) = StoredTempDbSection(fitted);

        Assert.Empty(row["active_queries"]!.AsArray());
        Assert.Equal(10, row["active_queries_dropped"]!.GetValue<int>());
        var kept = row["timeline"]!.AsArray().Count;
        Assert.InRange(kept, 1, 19);
        Assert.Equal(20 - kept, row["timeline_dropped"]!.GetValue<int>());
        Assert.Equal(holders[0].ToJsonString(), Assert.Single(row["log_holders"]!.AsArray())!.ToJsonString());
    }

    /// <summary>#10367: a row that fits and is cut nowhere carries no drop counts.</summary>
    [Fact]
    public void TempDbEvidence_WhenItFits_CarriesNoDropCounts()
    {
        var fitted = EvidenceSectionFit.FitTempDbRow(
            WindowStart, WindowEnd, TempDbTimelineRows(20, 0), TempDbHolderRows(), TempDbQueryRows(10, 500));
        var (row, _) = StoredTempDbSection(fitted);

        Assert.Null(row["active_queries_dropped"]);
        Assert.Null(row["timeline_dropped"]);
        Assert.Equal(10, row["active_queries"]!.AsArray().Count);
        Assert.Equal(20, row["timeline"]!.AsArray().Count);
    }

    /// <summary>#10519: a tempdb section frozen with <c>query_snapshots</c> not run gets <c>collectors_not_run</c> from
    /// <c>Fit</c>, and those bytes count against the cap. <c>FitTempDbRow</c> is told the same list, so a row it fits within the
    /// key's own bytes of the cap loses an entry instead of being dropped whole by <c>Fit</c>. The sweep walks the query size
    /// through one whole trim step, and asserts it reaches rows that fit only without the key.</summary>
    [Fact]
    public void TempDbEvidence_WhenCollectorsNotRunIsAdded_KeepsTheRowOneEntryShorterInsteadOfDroppingIt()
    {
        var notRun = new List<string> { "query_snapshots" };
        var timeline = TempDbTimelineRows(20, 0);
        var holders = TempDbHolderRows();
        var keyBytes = EvidenceSectionFit.StoredBytes(EvidenceSectionFit.Fit(WindowStart, WindowEnd, new List<JsonObject>(), null, notRun))
            - EvidenceSectionFit.StoredBytes(EvidenceSectionFit.Fit(WindowStart, WindowEnd, new List<JsonObject>()));
        var nearCap = 0;
        for (var textChars = 3600; textChars < 4000; textChars++)
        {
            var queries = TempDbQueryRows(10, textChars);
            var withoutKey = EvidenceSectionFit.FitTempDbRow(WindowStart, WindowEnd, timeline, holders, queries);
            var withoutKeyBytes = EvidenceSectionFit.StoredBytes(
                EvidenceSectionFit.Fit(WindowStart, WindowEnd, new List<JsonObject> { withoutKey }));
            if (withoutKeyBytes > EvidenceSectionFit.MaxSectionBytes - keyBytes)
                nearCap++;

            var fitted = EvidenceSectionFit.FitTempDbRow(WindowStart, WindowEnd, timeline, holders, queries, notRun);
            var stored = EvidenceSectionFit.Fit(WindowStart, WindowEnd, new List<JsonObject> { fitted }, null, notRun);
            Assert.True(EvidenceSectionFit.StoredBytes(stored) <= EvidenceSectionFit.MaxSectionBytes);
            var content = JsonNode.Parse(stored)!.AsObject();
            Assert.Single(content["rows"]!.AsArray());
            Assert.Null(content["rows_dropped"]);
            Assert.Equal("query_snapshots", Assert.Single(content["collectors_not_run"]!.AsArray())!.GetValue<string>());
        }

        Assert.True(nearCap > 0, "the sweep never reached a row that fits only without collectors_not_run");
    }

    /// <summary>#10519: the tempdb section reads two collectors' tables, so a <c>tempdb_stats</c> run past the window end does not
    /// freeze it while <c>query_snapshots</c> has not run past it: the last tempdb-heavy queries would be missing for good.</summary>
    [Fact]
    public async Task ATempDbSection_StaysPending_UntilQuerySnapshotsHasAlsoRunPastTheWindowEnd()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantTempDbStatAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), 4096, 1024, 1024, 870, 85.0,
                "NOTHING", "NOTHING", null, null, null, null, null);
            await PlantTempDbQuerySnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 72,
                "etl_writer", "etl-batch-host", "BulkLoader", 1800.0, 620.0, "INSERT INTO #stage SELECT 1");

            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Resources, AlertEngine.TempDbSpacePersistenceMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "tempdb_stats", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            Assert.Equal("pending", Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb").State);

            await PlantRunAsync(setup.Connection, ct, "query_snapshots", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb");
            Assert.Equal("ready", section.State);
            Assert.Single(Rows(new[] { section }, "tempdb")[0]["active_queries"]!.AsArray());
            Assert.Null(JsonNode.Parse(section.ContentJson!)!["collectors_not_run"]);
        });
    }

    /// <summary>#10519: a <c>query_snapshots</c> that never runs (disabled) does not leave the tempdb section pending for good, or
    /// turn it <c>not_collected</c> while <c>tempdb_stats</c> has data: once the grace is over it freezes with what ran.</summary>
    [Fact]
    public async Task ATempDbSection_WithQuerySnapshotsNeverRunning_FreezesWithTheTimeline_OnceItsGraceIsOver()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantTempDbStatAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), 4096, 1024, 1024, 870, 85.0,
                "NOTHING", "NOTHING", null, null, null, null, null);
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Resources, AlertEngine.TempDbSpacePersistenceMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "tempdb_stats", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);
            Assert.Equal("pending", Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb").State);

            setup.Clock.Advance(InvestigationEvidenceCapture.PendingGrace + TimeSpan.FromMinutes(1));
            await setup.Capture.CaptureOnceAsync(ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb");
            Assert.Equal("ready", section.State);
            var row = Assert.Single(Rows(new[] { section }, "tempdb"));
            Assert.Single(row["timeline"]!.AsArray());
            Assert.Empty(row["active_queries"]!.AsArray());
            /* The empty active_queries is for a collector that never ran, not a true "nothing found": the section says so. */
            var notRun = JsonNode.Parse(section.ContentJson!)!["collectors_not_run"]!.AsArray();
            Assert.Equal("query_snapshots", Assert.Single(notRun)!.GetValue<string>());
        });
    }

    /// <summary>#10519: <c>query_snapshots</c> ran past the window end but <c>tempdb_stats</c> never did. The section's own collector
    /// is the missing one, so frozen it would read as an all-clear (an empty timeline, #3553): after the grace it is
    /// <c>not_collected</c>, as it was before the section took a second collector.</summary>
    [Fact]
    public async Task ATempDbSection_WithOnlyQuerySnapshotsRun_IsNotCollected_OnceItsGraceIsOver()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantTempDbQuerySnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 72,
                "etl_writer", "etl-batch-host", "BulkLoader", 1800.0, 620.0, "INSERT INTO #stage SELECT 1");
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Resources, AlertEngine.TempDbSpacePersistenceMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "query_snapshots", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);
            Assert.Equal("pending", Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb").State);

            setup.Clock.Advance(InvestigationEvidenceCapture.PendingGrace + TimeSpan.FromMinutes(1));
            await setup.Capture.CaptureOnceAsync(ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb");
            Assert.Equal("not_collected", section.State);
            Assert.Null(section.ContentJson);
        });
    }

    /// <summary>#10519: the grace of a section on two collectors follows the slower one. <c>query_snapshots</c> every 30 minutes gives
    /// the tempdb section sixty, so with <c>query_snapshots</c> not yet run it is still pending after the base grace, and frozen
    /// only once the longer one is over.</summary>
    [Fact]
    public async Task ATempDbSection_WaitsForTheSlowerCollectorsGrace()
    {
        await RunAsync(async (setup, ct) =>
        {
            await PlantTempDbStatAsync(setup.Connection, ct, AlertAt.AddMinutes(-3), 4096, 1024, 1024, 870, 85.0,
                "NOTHING", "NOTHING", null, null, null, null, null);
            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Resources, AlertEngine.TempDbSpacePersistenceMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "tempdb_stats", WindowEnd.AddSeconds(5));
            Assert.Equal(TimeSpan.FromMinutes(60), setup.Capture.GraceFor("tempdb", ServerId));

            setup.Clock.Advance(InvestigationEvidenceCapture.PendingGrace + TimeSpan.FromMinutes(1));
            await setup.Capture.CaptureOnceAsync(ct);
            Assert.Equal("pending", Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb").State);

            setup.Clock.Advance(TimeSpan.FromMinutes(40));
            await setup.Capture.CaptureOnceAsync(ct);
            Assert.Equal("ready", Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb").State);
        }, intervalMinutes: (collector, _) => collector == "query_snapshots" ? 30 : 5);
    }

    /// <summary>#10367: ten active queries whose host names the statement filter replaces (a long value that names a password)
    /// are over the cap as read and well under it once scrubbed. The capture scrubs before it fits, so every query stays and
    /// nothing is cut. Fitting the unscrubbed row first would drop queries the stored section could have held.</summary>
    [Fact]
    public async Task ATempDbRequest_WithQueriesThatOnlyFitOnceScrubbed_KeepsAllOfThem()
    {
        await RunAsync(async (setup, ct) =>
        {
            var host = "password = 'hunter2' " + new string('h', 4500);
            for (var i = 0; i < 10; i++)
            {
                await PlantTempDbQuerySnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 100 + i,
                    "etl_writer", host, "BulkLoader", 1800.0 - i, 620.0, "INSERT INTO #stage SELECT 1");
            }

            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Resources, AlertEngine.TempDbSpacePersistenceMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "tempdb_stats", WindowEnd.AddSeconds(5));
            await PlantRunAsync(setup.Connection, ct, "query_snapshots", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb");
            Assert.Equal("ready", section.State);
            Assert.True(Encoding.UTF8.GetByteCount(section.ContentJson!) <= EvidenceSectionFit.MaxSectionBytes);
            var content = JsonNode.Parse(section.ContentJson!)!.AsObject();
            Assert.Null(content["rows_dropped"]);
            var row = Assert.Single(content["rows"]!.AsArray())!.AsObject();
            Assert.Null(row["active_queries_dropped"]);
            Assert.Null(row["timeline_dropped"]);
            var active = row["active_queries"]!.AsArray();
            Assert.Equal(10, active.Count);
            Assert.All(active, q => Assert.Equal(SensitiveStatements.PlaceholderText, q!["host_name"]!.GetValue<string>()));
        });
    }

    /// <summary>#10367: six characters, so the statement filter judges it (it skips values under five), and it names a password
    /// setting, so the filter replaces it whole with the 34 character placeholder: a growth of 28 bytes a value.</summary>
    private const string GrowsToPlaceholder = "pwd=xy";

    private static JsonObject MimicTimelineRow(string text) => new()
    {
        ["collection_time"] = "2026-12-03T19:00:00Z",
        ["user_object_reserved_mb"] = 2048.0,
        ["internal_object_reserved_mb"] = 1228.8,
        ["version_store_reserved_mb"] = 819.2,
        ["total_reserved_mb"] = 4096.0,
        ["unallocated_mb"] = 1024.0,
        ["max_size_mb"] = 8192.0,
        ["log_total_mb"] = 1024.0,
        ["log_used_mb"] = 870.0,
        ["log_used_percent"] = 85.0,
        ["log_reuse_wait_desc"] = text,
        ["log_truncation_holdup_reason"] = text,
    };

    private static JsonObject MimicHolderRow(string login, string program) => new()
    {
        ["session_id"] = 72,
        ["login_name"] = login,
        ["program_name"] = program,
        ["begin_time"] = "2026-12-03T18:50:00Z",
        ["first_seen"] = "2026-12-03T19:00:00Z",
        ["last_seen"] = "2026-12-03T19:00:00Z",
        ["samples"] = 1,
        ["max_log_bytes_used"] = 650000000,
        ["max_log_bytes_reserved"] = null,
        ["peak_log_used_percent"] = 85.0,
    };

    private static JsonObject MimicQueryRow(int i) => new()
    {
        ["collection_time"] = "2026-12-03T19:00:00Z",
        ["session_id"] = 100 + i,
        ["database_name"] = Db,
        ["login_name"] = "etl",
        ["host_name"] = "h",
        ["program_name"] = "p",
        ["status"] = "running",
        ["wait_type"] = "WRITELOG",
        ["elapsed_ms"] = 12000,
        ["tempdb_current_mb"] = 1800.0 - i,
        ["tempdb_allocations_mb"] = 1800.0 - i,
        ["tran_log_used_mb"] = 620.0,
        ["tran_start_time_server_local"] = "2026-12-03T18:52:00",
        ["open_transaction_count"] = 1,
        ["sql_text"] = "x",
    };

    /// <summary>The stored bytes of one <c>tempdb</c> row in its section envelope, the same measure the fit takes.</summary>
    private static int TempDbRowBytes(List<JsonObject> timeline, List<JsonObject> holders, List<JsonObject> queries)
    {
        var row = new JsonObject
        {
            ["timeline"] = new JsonArray(timeline.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
            ["log_holders"] = new JsonArray(holders.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
            ["active_queries"] = new JsonArray(queries.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
        };
        return EvidenceSectionFit.StoredBytes(new JsonObject
        {
            ["window_start"] = WindowStart.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
            ["window_end"] = WindowEnd.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
            ["rows"] = new JsonArray(row),
        }.ToJsonString());
    }

    /// <summary>
    /// #10367: the scrub-before-fit lines of the <c>tempdb</c> read, one family at a time. The capture scrubs a section's rows
    /// again before its final fit, so the stored placeholders look the same whether or not the read scrubbed first, and only
    /// the SIZE the fit measured tells the two apart. Here one family (the timeline, or the log holders) holds short values the
    /// filter grows to the placeholder, an unscrubbed holder login pads the row, and the padding puts the raw row
    /// <paramref name="rawOverCap"/> bytes over the section cap (a row over it, and one under it by less than the
    /// growth: 500 against the timeline's 1120, 100 against the holders' 532). The row is then over the cap once scrubbed, and
    /// ten small queries sit in front of the cut.
    /// <para>Scrubbed before the fit, the fit sees the grown row and cuts queries until it fits, so the section is stored with
    /// its row and says how many queries went. A fit that measured the raw row (the scrub deleted from the read, or moved after
    /// the fit) cuts to a row at or under the cap, the scrub then grows it over, a query row is smaller than the growth, so the
    /// final fit drops the row whole: <c>rows_dropped</c> 1 and no row, and this test fails. Deleting the timeline scrub fails
    /// the timeline cases, and deleting the holders scrub fails the holders cases.</para>
    /// <para>The row sizes come from measuring a copy of the rows with the product's own measure, so the padding does not rest on
    /// a hand count.</para>
    /// </summary>
    [Theory]
    [InlineData("timeline", 1500)]
    [InlineData("timeline", -500)]
    [InlineData("holders", 2500)]
    [InlineData("holders", -100)]
    public async Task ATempDbRequest_WhenTheScrubGrowsTheRow_CutsToTheScrubbedSizeAndKeepsTheSection(string grows, int rawOverCap)
    {
        var growsTimeline = grows == "timeline";
        var timelineCount = growsTimeline ? 20 : 10;
        var timelineText = growsTimeline ? GrowsToPlaceholder : "NOTHING";
        var timeline = Enumerable.Range(0, timelineCount).Select(_ => MimicTimelineRow(timelineText)).ToList();
        var queries = Enumerable.Range(0, 10).Select(MimicQueryRow).ToList();
        List<JsonObject> HoldersWith(string firstLogin) => growsTimeline
            ? new List<JsonObject> { MimicHolderRow(firstLogin, "BulkLoader") }
            : Enumerable.Range(0, 10).Select(i => MimicHolderRow(i == 0 ? firstLogin : GrowsToPlaceholder, GrowsToPlaceholder)).ToList();

        var baseline = TempDbRowBytes(timeline, HoldersWith(""), queries);
        var paddingChars = EvidenceSectionFit.MaxSectionBytes + rawOverCap - baseline;
        Assert.True(paddingChars > 0, "the padding must be a positive length");
        var paddedLogin = new string('a', paddingChars);

        await RunAsync(async (setup, ct) =>
        {
            for (var i = 0; i < timelineCount; i++)
            {
                var holds = !growsTimeline || i == 0;
                await PlantTempDbStatAsync(setup.Connection, ct, AlertAt.AddSeconds(-30 * (i + 1)), 4096, 1024, 1024, 870, 85.0,
                    timelineText, timelineText,
                    holds ? 200 + i : null,
                    holds ? (i == 0 ? paddedLogin : GrowsToPlaceholder) : null,
                    holds ? (growsTimeline ? "BulkLoader" : GrowsToPlaceholder) : null,
                    holds ? AlertAt.AddMinutes(-10) : null,
                    holds ? 650_000_000 - i : null);
            }

            for (var i = 0; i < 10; i++)
            {
                await PlantTempDbQuerySnapshotAsync(setup.Connection, ct, AlertAt.AddMinutes(-2), 100 + i,
                    "etl", "h", "p", 1800.0 - i, 620.0, "x");
            }

            var requestId = (await setup.Requests.OpenOrJoinAsync(
                Alert(InvestigationFamily.Resources, AlertEngine.TempDbSpacePersistenceMetric, AlertAt), ct)).RequestId!.Value;
            await PlantRunAsync(setup.Connection, ct, "tempdb_stats", WindowEnd.AddSeconds(5));
            await PlantRunAsync(setup.Connection, ct, "query_snapshots", WindowEnd.AddSeconds(5));
            await setup.Capture.CaptureOnceAsync(ct);

            var section = Assert.Single(await setup.Requests.ReadEvidenceAsync(requestId, ct), r => r.Section == "tempdb");
            Assert.Equal("ready", section.State);
            /* ContentJson is content::text, already printed with PostgreSQL's spaces, so its own byte count is what
               ck_investigation_evidence_content holds to the cap. StoredBytes estimates that text from compact JSON, and run on
               the printed text it would count every space a second time. */
            Assert.True(Encoding.UTF8.GetByteCount(section.ContentJson!) <= EvidenceSectionFit.MaxSectionBytes);
            var content = JsonNode.Parse(section.ContentJson!)!.AsObject();
            Assert.Null(content["rows_dropped"]);
            var row = Assert.Single(content["rows"]!.AsArray())!.AsObject();
            /* The scrubbed row was over the cap, so the fit cut queries to make it fit and said so. */
            Assert.NotNull(row["active_queries_dropped"]);
            if (growsTimeline)
            {
                Assert.All(row["timeline"]!.AsArray(), t =>
                {
                    Assert.Equal(SensitiveStatements.PlaceholderText, t!["log_reuse_wait_desc"]!.GetValue<string>());
                    Assert.Equal(SensitiveStatements.PlaceholderText, t["log_truncation_holdup_reason"]!.GetValue<string>());
                });
                Assert.Equal(paddingChars, Assert.Single(row["log_holders"]!.AsArray())!["login_name"]!.GetValue<string>().Length);
            }
            else
            {
                var holders = row["log_holders"]!.AsArray();
                Assert.Equal(10, holders.Count);
                Assert.All(holders, h => Assert.Equal(SensitiveStatements.PlaceholderText, h!["program_name"]!.GetValue<string>()));
            }
        });
    }

    private static Task PlantRunAsync(NpgsqlConnection connection, CancellationToken ct, string collector, DateTime at) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
              VALUES ($1, $2, $3, $4, $5, 5, 'SUCCESS')",
            CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(at));

    private static async Task<long> EvidenceReadyRowsAsync(NpgsqlConnection connection, Guid requestId, CancellationToken ct) =>
        (long)(await new NpgsqlCommand(
            "SELECT count(*) FROM config.investigation_journal WHERE event = 'evidence_ready' AND request_id = '" + requestId + "'", connection)
            .ExecuteScalarAsync(ct))!;

    private sealed class TestClock
    {
        private DateTime _now = AlertAt.AddMinutes(1);
        public DateTime Now => _now;
        public void Advance(TimeSpan by) => _now += by;
    }

    private sealed record Setup(
        NpgsqlDataSource DataSource, NpgsqlConnection Connection, InvestigationRequestStore Requests,
        InvestigationEvidenceCapture Capture, TestClock Clock);

    /// <summary>A statement-filter budget that is already spent (#9873): the filter withholds every document it is asked to judge
    /// whole, whatever the runner's speed.</summary>
    private static SensitiveStatements.JudgeBudget SpentBudget()
    {
        var budget = new SensitiveStatements.JudgeBudget(TimeSpan.Zero);
        budget.AddElapsed(TimeSpan.FromHours(1));
        Assert.True(budget.Spent);
        return budget;
    }

    /* #9873: the capture's statement filter runs on a budget whose clock never moves unless a test hands in another, so a loaded
       runner cannot spend the 1.5 second read budget and have the filter withhold a graph, report or plan whole under a test
       that asserts what the row keeps. A test of the withheld path hands in a budget that is already spent. */
    private static async Task RunAsync(
        Func<Setup, CancellationToken, Task> body, TimeSpan? sectionDeadline = null, Func<SensitiveStatements.JudgeBudget>? judgeBudget = null,
        Func<string, int, int>? intervalMinutes = null)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the investigation evidence family live tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var clock = new TestClock();
        var requests = new InvestigationRequestStore(dataSource, 30, () => clock.Now);
        var capture = new InvestigationEvidenceCapture(dataSource, requests, NullLogger.Instance, () => clock.Now, intervalMinutes ?? ((_, _) => 5), sectionDeadline, judgeBudget ?? FrozenClockBudget.Create);
        await body(new Setup(dataSource, connection, requests, capture, clock), ct);
    }
}
