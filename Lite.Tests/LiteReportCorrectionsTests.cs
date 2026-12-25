/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Investigations;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// The report corrections on Lite (#10245), the twin of Darling's <c>InvestigationReportCorrectionsLiveTests</c> on a throwaway DuckDB: the
/// agent that submitted a report adds dated, append-only corrections to it after its request is reported, and the report row never changes.
/// A claim_id that is not the report's, a request with no report yet, an unknown request and bad input are refused and store nothing; the
/// 11th correction is refused; retention removes a request's corrections with its report; <c>get_investigation_reports</c>, the brief's
/// earlier reports and the investigations panel show them, oldest first, masked as <c>root_cause</c> is.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class LiteReportCorrectionsTests : IDisposable
{
    private static readonly DateTime T0 = new(2026, 10, 14, 12, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _db;
    private readonly DuckDbInvestigationStore _store;
    private readonly ServerManager _servers;
    private DateTime _now = T0;

    public LiteReportCorrectionsTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteReportCorrectionsTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _db = new DuckDbInitializer(Path.Combine(_tempDir, "lite.duckdb"));
        _db.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _store = new DuckDbInvestigationStore(_db, () => _now, DuckDbInvestigationStoreTests.TestLockBudget);
        _servers = new ServerManager(_tempDir);
    }

    public void Dispose()
    {
        _db.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best effort */ }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static InvestigationAlert Alert(DateTime at, int serverId) =>
        new(1, serverId, "srv-" + serverId.ToString(CultureInfo.InvariantCulture), "blocking", "Blocking", at, Array.Empty<string>(), null,
            MaxPerHour: 50, MaxPerDay: 100, LeaseMinutes: 15, ExpiryMinutes: 240);

    private async Task<(Guid Request, Guid Claim)> ClaimedAsync(int serverId)
    {
        var request = (await _store.OpenOrJoinAsync(Alert(_now, serverId), Ct)).RequestId!.Value;
        var claim = await _store.ClaimAsync(request, "agent-a", Ct);
        return (request, claim.ClaimId!.Value);
    }

    private async Task<(Guid Request, Guid Claim)> ReportedAsync(int serverId, string rootCause = "a long blocking chain")
    {
        var (request, claim) = await ClaimedAsync(serverId);
        Assert.Equal(InvestigationSubmitOutcome.Reported, await _store.SubmitAsync(
            new InvestigationReportSubmission(request, claim, "agent-a", 1, "real", rootCause, true, "summary", "[{\"tool\":\"get_blocking\"}]"), Ct));
        return (request, claim);
    }

    private Task<string> CorrectAsync(Guid request, Guid claim, string text) =>
        McpInvestigationTools.CorrectReportAsync(_store, request.ToString(), claim.ToString(), text, Ct);

    private static string StatusOf(string json) => (string)JsonNode.Parse(json)!["status"]!;

    private string? Scalar(string sql)
    {
        using var connection = _db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var value = command.ExecuteScalar();
        return value is null or DBNull ? null : Convert.ToString(value, CultureInfo.InvariantCulture);
    }

    private string? ReportHash(Guid request) => Scalar($@"
SELECT md5(concat_ws('|', report_id, agent_id, claim_id, submitted_at, verdict, root_cause, root_cause_found, summary, evidence))
FROM investigation_reports WHERE request_id = '{request}'");

    private string? CorrectionCount(Guid request) => Scalar($@"
SELECT count(*) FROM investigation_report_corrections c JOIN investigation_reports r ON r.report_id = c.report_id WHERE r.request_id = '{request}'");

    private static void ExecOn(DuckDbInitializer db, string sql)
    {
        using var connection = db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static string? ScalarOn(DuckDbInitializer db, string sql)
    {
        using var connection = db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToString(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task AStoreAtV90_ComesUpAtV91WithTheCorrectionsTable_AndAStoredCorrectionSurvivesTheNextStart()
    {
        var path = Path.Combine(_tempDir, "old.duckdb");
        using (var old = new DuckDbInitializer(path))
        {
            await old.InitializeAsync();
            ExecOn(old, "DROP TABLE investigation_report_corrections");
            ExecOn(old, "UPDATE schema_version SET version = 90");
        }

        using (var upgraded = new DuckDbInitializer(path))
        {
            await upgraded.InitializeAsync();
            Assert.Equal("0", ScalarOn(upgraded, "SELECT count(*) FROM investigation_report_corrections"));
            Assert.Equal(DuckDbInitializer.CurrentSchemaVersion.ToString(CultureInfo.InvariantCulture), ScalarOn(upgraded, "SELECT max(version) FROM schema_version"));
            ExecOn(upgraded, "INSERT INTO investigation_report_corrections (correction_id, report_id, corrected_at, agent_id, text) VALUES (1, 1, TIMESTAMP '2026-10-14 12:00:00', 'agent-a', 'kept')");
        }

        using var again = new DuckDbInitializer(path);
        await again.InitializeAsync();
        Assert.Equal("kept", ScalarOn(again, "SELECT text FROM investigation_report_corrections"));
    }

    [Fact]
    public async Task TheSubmitterCorrects_AfterTheRequestIsReported_AndTheReportRowIsUnchanged()
    {
        var (request, claim) = await ReportedAsync(1);
        var before = ReportHash(request);
        var stateBefore = Scalar($"SELECT state FROM investigation_requests WHERE request_id = '{request}'");

        _now = T0.AddHours(3);
        var answer = await CorrectAsync(request, claim, "  the chain was the nightly job, not the app  ");

        Assert.Equal("corrected", StatusOf(answer));
        Assert.Equal("1", CorrectionCount(request));
        Assert.Equal("the chain was the nightly job, not the app", Scalar($"SELECT text FROM investigation_report_corrections"));
        Assert.Equal("agent-a", Scalar("SELECT agent_id FROM investigation_report_corrections"));
        Assert.Equal(before, ReportHash(request));
        Assert.Equal(stateBefore, Scalar($"SELECT state FROM investigation_requests WHERE request_id = '{request}'"));
    }

    [Fact]
    public async Task AWrongClaimId_AnOpenRequest_AnUnknownRequest_AndBadInput_AreEachRefused_AndNothingIsStored()
    {
        var (request, claim) = await ReportedAsync(1);
        var (open, openClaim) = await ClaimedAsync(2);

        Assert.Equal("not_yours", StatusOf(await CorrectAsync(request, Guid.NewGuid(), "someone else's words")));
        Assert.Equal("not_yours", StatusOf(await CorrectAsync(request, openClaim, "another request's claim")));
        Assert.Equal("not_reported", StatusOf(await CorrectAsync(open, openClaim, "no report yet")));
        Assert.Equal("not_found", StatusOf(await CorrectAsync(Guid.NewGuid(), claim, "no such request")));
        Assert.Equal("invalid", StatusOf(await McpInvestigationTools.CorrectReportAsync(_store, "not-a-guid", claim.ToString(), "text", Ct)));
        Assert.Equal("invalid", StatusOf(await McpInvestigationTools.CorrectReportAsync(_store, request.ToString(), "not-a-guid", "text", Ct)));
        Assert.Equal("invalid", StatusOf(await CorrectAsync(request, claim, "   ")));
        Assert.Equal("invalid", StatusOf(await CorrectAsync(request, claim, new string('x', InvestigationRules.MaxReportCorrectionChars + 1))));

        Assert.Equal("0", Scalar("SELECT count(*) FROM investigation_report_corrections"));
        /* A refusal journals nothing either, so a wrong claim_id cannot fill the request's journal cap. */
        Assert.Equal("0", Scalar($"SELECT count(*) FROM investigation_journal WHERE request_id = '{request}' AND event = 'refused'"));

        Assert.Equal("corrected", StatusOf(await CorrectAsync(request, claim, new string('y', InvestigationRules.MaxReportCorrectionChars))));
    }

    /// <summary>#10245 review: a request with no report has nothing to correct, and submit may refuse it too, so the answer never sends the agent to submit.</summary>
    [Fact]
    public async Task ARequestWithNoReport_AnswersNotReported_WithoutSendingTheAgentToSubmit()
    {
        var (open, openClaim) = await ClaimedAsync(2);

        var answer = await CorrectAsync(open, openClaim, "nothing to correct");

        Assert.Equal("not_reported", StatusOf(answer));
        Assert.DoesNotContain("submit_investigation_report", answer, StringComparison.Ordinal);
        Assert.Equal("0", CorrectionCount(open));
    }

    [Fact]
    public async Task TheEleventhCorrection_IsRefused_AndTenAreStored()
    {
        var (request, claim) = await ReportedAsync(1);
        for (var i = 1; i <= InvestigationRules.MaxReportCorrections; i++)
        {
            _now = T0.AddMinutes(i);
            Assert.Equal("corrected", StatusOf(await CorrectAsync(request, claim, "correction " + i.ToString(CultureInfo.InvariantCulture))));
        }

        Assert.Equal("corrections_capped", StatusOf(await CorrectAsync(request, claim, "one too many")));
        Assert.Equal("10", CorrectionCount(request));
        Assert.Equal("10", Scalar("SELECT count(DISTINCT correction_id) FROM investigation_report_corrections"));

        /* The cap is per report: another report still takes its own. */
        var (other, otherClaim) = await ReportedAsync(2);
        Assert.Equal("corrected", StatusOf(await CorrectAsync(other, otherClaim, "its own first")));
    }

    [Fact]
    public async Task TwelveParallelCorrections_KeepDistinctIds_AndOnlyTenPassTheCap()
    {
        var (request, claim) = await ReportedAsync(1);
        var answers = await Task.WhenAll(Enumerable.Range(0, 12).Select(i => CorrectAsync(request, claim, "parallel " + i.ToString(CultureInfo.InvariantCulture))));

        Assert.Equal(10, answers.Count(a => StatusOf(a) == "corrected"));
        Assert.Equal(2, answers.Count(a => StatusOf(a) == "corrections_capped"));
        Assert.Equal("10", CorrectionCount(request));
        Assert.Equal("10", Scalar("SELECT count(DISTINCT correction_id) FROM investigation_report_corrections"));
    }

    [Fact]
    public async Task Retention_RemovesARequestsCorrections_WithItsReport_AndLeavesAnotherReportsAlone()
    {
        var (old, oldClaim) = await ReportedAsync(1);
        _now = T0.AddHours(1);
        Assert.Equal("corrected", StatusOf(await CorrectAsync(old, oldClaim, "old one")));
        Assert.Equal("corrected", StatusOf(await CorrectAsync(old, oldClaim, "old two")));

        _now = T0.AddDays(100);
        var (recent, recentClaim) = await ReportedAsync(2);
        Assert.Equal("corrected", StatusOf(await CorrectAsync(recent, recentClaim, "recent one")));

        _now = T0.AddDays(366);
        Assert.Equal(1, await _store.PurgeAsync(Ct));

        Assert.Equal("0", CorrectionCount(old));
        Assert.Equal("0", Scalar($"SELECT count(*) FROM investigation_reports WHERE request_id = '{old}'"));
        /* No correction is left pointing at a report that is gone. */
        Assert.Equal("0", Scalar("SELECT count(*) FROM investigation_report_corrections c WHERE NOT EXISTS (SELECT 1 FROM investigation_reports r WHERE r.report_id = c.report_id)"));
        Assert.Equal("1", CorrectionCount(recent));
    }

    [Fact]
    public async Task GetInvestigationReports_ListsCorrectionsOldestFirst_AnEmptyArrayWhenNone_AndMetadataOnlyWithholdsTheText()
    {
        /* The window read counts back from the real clock, so this fact keeps its requests inside it. */
        var start = DateTime.UtcNow.AddHours(-3);
        _now = start;
        var (corrected, claim) = await ReportedAsync(1, "the newest tag is the release");
        var (untouched, _) = await ReportedAsync(2);
        _now = start.AddMinutes(10);
        await CorrectAsync(corrected, claim, "first correction");
        _now = start.AddMinutes(20);
        await CorrectAsync(corrected, claim, "second correction");

        var full = JsonNode.Parse(await McpInvestigationTools.ReportsAsync(_servers, _store, McpDataDetail.Full, null, null, 24, Ct))!;
        var reports = full["reports"]!.AsArray().ToDictionary(r => (string)r!["request_id"]!, r => r!.AsObject());
        var corrections = reports[corrected.ToString()]["corrections"]!.AsArray();
        Assert.Equal(new[] { "first correction", "second correction" }, corrections.Select(x => (string?)x!["text"]).ToArray());
        Assert.All(corrections, x => Assert.NotNull(x!["corrected_at"]));
        Assert.Equal("the newest tag is the release", (string?)reports[corrected.ToString()]["root_cause"]);
        Assert.Empty(reports[untouched.ToString()]["corrections"]!.AsArray());

        var one = JsonNode.Parse(await McpInvestigationTools.ReportsAsync(_servers, _store, McpDataDetail.Full, null, corrected.ToString(), 24, Ct))!;
        Assert.Equal(2, one["reports"]!.AsArray().Single()!["corrections"]!.AsArray().Count);

        var masked = JsonNode.Parse(await McpInvestigationTools.ReportsAsync(_servers, _store, McpDataDetail.MetadataOnly, null, corrected.ToString(), 24, Ct))!;
        Assert.DoesNotContain("first correction", masked["reports"]!.AsArray().Single()!["corrections"]!.ToJsonString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheBriefsEarlierReports_CarryTheirCorrections_OldestFirst()
    {
        var (earlier, claim) = await ReportedAsync(7);
        _now = T0.AddMinutes(10);
        await CorrectAsync(earlier, claim, "first correction");
        _now = T0.AddMinutes(20);
        await CorrectAsync(earlier, claim, "second correction");

        /* Past the grouping cap, so the same server and family opens its own request, whose brief reads the earlier one. */
        _now = T0.AddHours(6);
        var next = (await _store.OpenOrJoinAsync(Alert(_now, 7), Ct)).RequestId!.Value;
        Assert.NotEqual(earlier, next);
        var otherServer = await ReportedAsync(8);
        await CorrectAsync(otherServer.Request, otherServer.Claim, "another server's correction");

        var sources = await new DuckDbInvestigationBriefSourceReader(_db).ReadAsync(next, Ct);

        var report = Assert.Single(sources!.EarlierReports);
        Assert.Equal(earlier, report.RequestId);
        Assert.Equal(new[] { "first correction", "second correction" }, report.Corrections!.Select(c => c.Text).ToArray());
        Assert.True(report.Corrections![0].CorrectedAtUtc < report.Corrections[1].CorrectedAtUtc);
    }

    [Fact]
    public async Task ThePanel_ShowsEachCorrectionWithItsTime_BesideTheReportItCorrects()
    {
        var (corrected, claim) = await ReportedAsync(1);
        var (untouched, _) = await ReportedAsync(2);
        _now = T0.AddMinutes(10);
        await CorrectAsync(corrected, claim, "first correction");
        _now = T0.AddMinutes(20);
        await CorrectAsync(corrected, claim, "second correction");

        var reader = new InvestigationPanelReader(_store, () => _now);
        var detail = (await reader.ReadDetailAsync(corrected, Ct))!;
        var report = Assert.Single(detail.Reports);

        Assert.True(report.HasCorrections);
        Assert.Equal(
            InvestigationPanelReader.LocalText(T0.AddMinutes(10)) + "\nfirst correction\n\n" + InvestigationPanelReader.LocalText(T0.AddMinutes(20)) + "\nsecond correction",
            report.Corrections);

        Assert.False(Assert.Single((await reader.ReadDetailAsync(untouched, Ct))!.Reports).HasCorrections);
    }
}
