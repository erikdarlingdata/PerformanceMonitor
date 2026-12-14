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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. */

/// <summary>
/// #10245: the agent that submitted a report can add dated, append-only corrections to it after the request closes. The submitter corrects
/// after the request is closed and the report row does not change. Another claim_id, an open request and a second named token are each
/// refused, the 11th correction is refused (also when twelve race), the corrections go with their report, and get_investigation_reports and
/// the next brief show them oldest first.
/// </summary>
public sealed class InvestigationReportCorrectionsLiveTests
{
    private const string Holder = "triage-bot";
    private const string Second = "other-bot";
    private const int ServerId = 7_654_401;

    private const string Evidence =
        "[{\"tool\":\"get_blocking\",\"arguments\":{},\"key_numbers\":\"412 s\",\"basis\":\"verified\"}]";

    private sealed record Ctx(NpgsqlDataSource Source, NpgsqlConnection Connection, InvestigationRequestStore Store, CancellationToken Ct);

    private static async Task RunAsync(Func<Ctx, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the report correction tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "CorrectionSrv", ct);

        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new InvestigationRequestStore(source, 30, () => DateTime.UtcNow);
        var bodySucceeded = false;
        try
        {
            await body(new Ctx(source, connection, store, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Opens a request, claims it as <paramref name="agent"/> and returns both ids. Each call takes a new metric so it opens its own request.</summary>
    private static async Task<(Guid Request, Guid Claim)> ClaimedAsync(Ctx c, string agent, string metric)
    {
        var alert = new InvestigationAlert(1, ServerId, "CorrectionSrv", "blocking", metric, DateTime.UtcNow.AddSeconds(-5),
            new[] { "key-" + metric }, null, 20, 100, LeaseMinutes: 15, ExpiryMinutes: 240);
        var request = (await c.Store.OpenOrJoinAsync(alert, c.Ct)).RequestId!.Value;
        var claim = (await c.Store.ClaimAsync(request, agent, allowReclaim: true, c.Ct)).ClaimId!.Value;
        return (request, claim);
    }

    private static async Task<(Guid Request, Guid Claim)> ReportedAsync(Ctx c, string agent, string metric, string rootCause = "the newest tag is the release")
    {
        var (request, claim) = await ClaimedAsync(c, agent, metric);
        var answer = await DarlingMcpInvestigationTools.SubmitAsync(c.Store, request.ToString(), claim.ToString(), 1, "real", rootCause, Evidence,
            "a summary", null, null, c.Ct, tokenName: agent);
        Assert.Equal("reported", StatusOf(answer));
        return (request, claim);
    }

    private static string StatusOf(string answer) => JsonDocument.Parse(answer).RootElement.GetProperty("status").GetString()!;

    private static Task<string> CorrectAsync(Ctx c, Guid request, Guid claim, string text, string? tokenName = null, IReadOnlySet<string>? named = null) =>
        DarlingMcpInvestigationTools.CorrectReportAsync(c.Store, request.ToString(), claim.ToString(), text, c.Ct, tokenName, named);

    private static async Task<string?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static Task<string?> CorrectionCountAsync(Ctx c, Guid request) =>
        ScalarAsync(c.Connection,
            $"SELECT count(*) FROM config.investigation_report_corrections AS x JOIN config.investigation_reports AS r ON r.report_id = x.report_id WHERE r.request_id = '{request}'", c.Ct);

    private static Task<string?> ReportRowAsync(Ctx c, Guid request) =>
        ScalarAsync(c.Connection, $"SELECT md5(row_to_json(r)::text) FROM config.investigation_reports AS r WHERE r.request_id = '{request}'", c.Ct);

    [Fact]
    public async Task TheSubmitter_CorrectsAfterTheRequestCloses_AndTheReportRowIsUnchanged()
    {
        await RunAsync(async c =>
        {
            var (request, claim) = await ReportedAsync(c, Holder, "Blocking");
            Assert.True(await c.Store.CloseRequestAsync(request, "person:dba", "done", c.Ct));
            Assert.Equal("closed", await ScalarAsync(c.Connection, $"SELECT state FROM config.investigation_requests WHERE request_id = '{request}'", c.Ct));
            var before = await ReportRowAsync(c, request);

            var answer = await CorrectAsync(c, request, claim, "  I read the newest tag, which is not a release tag. The fix is not in the current release.  ", Holder);

            Assert.Equal("corrected", StatusOf(answer));
            Assert.Equal(before, await ReportRowAsync(c, request));
            Assert.Equal("closed", await ScalarAsync(c.Connection, $"SELECT state FROM config.investigation_requests WHERE request_id = '{request}'", c.Ct));
            Assert.Equal("1", await CorrectionCountAsync(c, request));
            Assert.Equal(Holder, await ScalarAsync(c.Connection, "SELECT agent_id FROM config.investigation_report_corrections", c.Ct));

            Assert.Equal("corrected", StatusOf(await CorrectAsync(c, request, claim, "Second thought: the release is 3.14.0.", Holder)));
            Assert.Equal(before, await ReportRowAsync(c, request));
        });
    }

    [Fact]
    public async Task TheReportRead_ListsTheCorrectionsOldestFirst_AndAnEmptyArrayWhenThereAreNone()
    {
        await RunAsync(async c =>
        {
            var (corrected, claim) = await ReportedAsync(c, Holder, "Blocking");
            var (untouched, _) = await ReportedAsync(c, Holder, "Blocking two");
            await CorrectAsync(c, corrected, claim, "first correction", Holder);
            await CorrectAsync(c, corrected, claim, "second correction", Holder);

            var read = JsonNode.Parse(await DarlingMcpInvestigationTools.ReportsAsync(c.Source, McpDataDetail.Full, null, null, 24, c.Ct))!;
            var reports = read["reports"]!.AsArray().ToDictionary(r => (string)r!["request_id"]!, r => r!.AsObject());

            var corrections = reports[corrected.ToString()]["corrections"]!.AsArray();
            Assert.Equal(["first correction", "second correction"], corrections.Select(x => (string?)x!["text"]).ToArray());
            Assert.All(corrections, x => Assert.NotNull(x!["corrected_at"]));
            Assert.Equal("the newest tag is the release", (string?)reports[corrected.ToString()]["root_cause"]);
            Assert.Empty(reports[untouched.ToString()]["corrections"]!.AsArray());

            /* Masked as root_cause is: metadata only withholds the text. */
            var metadataOnly = JsonNode.Parse(await DarlingMcpInvestigationTools.ReportsAsync(c.Source, McpDataDetail.MetadataOnly, null, null, 24, c.Ct))!;
            var masked = metadataOnly["reports"]!.AsArray().Single(r => (string?)r!["request_id"] == corrected.ToString())!["corrections"]!.AsArray();
            Assert.DoesNotContain("first correction", masked.ToJsonString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ADifferentClaimId_AnOpenRequest_AnUnknownRequest_AndBadInput_AreEachRefused_AndNothingIsStored()
    {
        await RunAsync(async c =>
        {
            var (request, claim) = await ReportedAsync(c, Holder, "Blocking");
            var (open, openClaim) = await ClaimedAsync(c, Holder, "Blocking open");

            Assert.Equal("not_yours", StatusOf(await CorrectAsync(c, request, Guid.NewGuid(), "someone else's words", Holder)));
            Assert.Equal("not_yours", StatusOf(await CorrectAsync(c, request, openClaim, "another request's claim", Holder)));
            Assert.Equal("not_reported", StatusOf(await CorrectAsync(c, open, openClaim, "the request is still open", Holder)));
            Assert.Equal("not_found", StatusOf(await CorrectAsync(c, Guid.NewGuid(), claim, "no such request", Holder)));

            Assert.Equal("invalid", StatusOf(await DarlingMcpInvestigationTools.CorrectReportAsync(c.Store, "not-a-guid", claim.ToString(), "x", c.Ct)));
            Assert.Equal("invalid", StatusOf(await DarlingMcpInvestigationTools.CorrectReportAsync(c.Store, request.ToString(), "not-a-guid", "x", c.Ct)));
            Assert.Equal("invalid", StatusOf(await CorrectAsync(c, request, claim, "   ", Holder)));
            Assert.Equal("invalid", StatusOf(await CorrectAsync(c, request, claim, new string('x', InvestigationRules.MaxReportCorrectionChars + 1), Holder)));
            Assert.Equal("corrected", StatusOf(await CorrectAsync(c, request, claim, new string('x', InvestigationRules.MaxReportCorrectionChars), Holder)));

            Assert.Equal("1", await ScalarAsync(c.Connection, "SELECT count(*) FROM config.investigation_report_corrections", c.Ct));
            Assert.Equal("0", await CorrectionCountAsync(c, open));
        });
    }

    /// <summary>#10245 review: a request a person closed before any report has nothing to correct, and submit would refuse it, so the answer never sends the agent to submit.</summary>
    [Fact]
    public async Task ARequestClosedWithNoReport_AnswersNotReported_WithoutSendingTheAgentToSubmit()
    {
        await RunAsync(async c =>
        {
            var (request, claim) = await ClaimedAsync(c, Holder, "Blocking closed");
            Assert.True(await c.Store.CloseRequestAsync(request, "person:dba", "not needed", c.Ct));

            var answer = await CorrectAsync(c, request, claim, "nothing to correct", Holder);

            Assert.Equal("not_reported", StatusOf(answer));
            Assert.DoesNotContain("submit_investigation_report", answer, StringComparison.Ordinal);
            Assert.Equal("0", await CorrectionCountAsync(c, request));
        });
    }

    /// <summary>#10245 review: the legacy token, which has no name, corrects a report whose claim no served named token made.</summary>
    [Fact]
    public async Task TheLegacyToken_CorrectsItsOwnReport_WhileANamedTokenIsServed()
    {
        await RunAsync(async c =>
        {
            var (request, claim) = await ClaimedAsync(c, "legacy-agent", "Blocking legacy");
            var named = new HashSet<string>(StringComparer.Ordinal) { Holder, Second };
            Assert.Equal("reported", StatusOf(await DarlingMcpInvestigationTools.SubmitAsync(c.Store, request.ToString(), claim.ToString(), 1, "real",
                "a cause", Evidence, "a summary", null, null, c.Ct, tokenName: null, namedAgentNames: named)));

            Assert.Equal("corrected", StatusOf(await CorrectAsync(c, request, claim, "the legacy agent's own correction", null, named)));
            Assert.Equal("1", await CorrectionCountAsync(c, request));
        });
    }

    [Fact]
    public async Task ASecondNamedToken_PresentingTheSubmittersClaimId_IsRefused_AndTheSubmitterStillCan()
    {
        await RunAsync(async c =>
        {
            var (request, claim) = await ReportedAsync(c, Holder, "Blocking");
            var named = new HashSet<string>(StringComparer.Ordinal) { Holder, Second };

            Assert.Equal(DarlingMcpInvestigationTools.ClaimNotToken, StatusOf(await CorrectAsync(c, request, claim, "not mine to correct", Second, named)));
            Assert.Equal("0", await CorrectionCountAsync(c, request));

            /* The legacy token is refused a report a served named token made. */
            Assert.Equal(DarlingMcpInvestigationTools.AgentIdIsNamedToken, StatusOf(await CorrectAsync(c, request, claim, "legacy", null, named)));
            Assert.Equal("0", await CorrectionCountAsync(c, request));

            Assert.Equal("corrected", StatusOf(await CorrectAsync(c, request, claim, "mine", Holder, named)));
            Assert.Equal("1", await CorrectionCountAsync(c, request));
        });
    }

    [Fact]
    public async Task The11thCorrection_IsRefused_AlsoWhenTwelveRace()
    {
        await RunAsync(async c =>
        {
            var (request, claim) = await ReportedAsync(c, Holder, "Blocking");
            for (var i = 0; i < InvestigationRules.MaxReportCorrections; i++)
                Assert.Equal("corrected", StatusOf(await CorrectAsync(c, request, claim, "correction " + i.ToString(CultureInfo.InvariantCulture), Holder)));

            Assert.Equal("corrections_capped", StatusOf(await CorrectAsync(c, request, claim, "one too many", Holder)));
            Assert.Equal("10", await CorrectionCountAsync(c, request));

            /* Twelve calls at once on a second report: exactly ten pass, whatever the interleaving. */
            var (raced, racedClaim) = await ReportedAsync(c, Holder, "Blocking raced");
            var answers = await Task.WhenAll(Enumerable.Range(0, 12).Select(i => Task.Run(
                () => CorrectAsync(c, raced, racedClaim, "racing " + i.ToString(CultureInfo.InvariantCulture), Holder), c.Ct)));
            Assert.Equal(10, answers.Count(a => StatusOf(a) == "corrected"));
            Assert.Equal(2, answers.Count(a => StatusOf(a) == "corrections_capped"));
            Assert.Equal("10", await CorrectionCountAsync(c, raced));
        });
    }

    [Fact]
    public async Task TheCorrections_GoWhenTheirReportGoes()
    {
        await RunAsync(async c =>
        {
            var (request, claim) = await ReportedAsync(c, Holder, "Blocking");
            var (kept, keptClaim) = await ReportedAsync(c, Holder, "Blocking kept");
            await CorrectAsync(c, request, claim, "to be removed with the report", Holder);
            await CorrectAsync(c, kept, keptClaim, "stays", Holder);

            await using (var delete = new NpgsqlCommand($"DELETE FROM config.investigation_requests WHERE request_id = '{request}'", c.Connection))
            {
                await delete.ExecuteNonQueryAsync(c.Ct);
            }

            Assert.Equal("1", await ScalarAsync(c.Connection, "SELECT count(*) FROM config.investigation_report_corrections", c.Ct));
            Assert.Equal("stays", await ScalarAsync(c.Connection, "SELECT text FROM config.investigation_report_corrections", c.Ct));
        });
    }

    [Fact]
    public async Task TheNextBrief_CarriesTheCorrectionsBesideTheEarlierReport()
    {
        await RunAsync(async c =>
        {
            var (request, claim) = await ReportedAsync(c, Holder, "Blocking");
            await CorrectAsync(c, request, claim, "first correction", Holder);
            await CorrectAsync(c, request, claim, "second correction", Holder);

            var (next, _) = await ClaimedAsync(c, "next-agent", "Blocking later");
            var sources = await new PgInvestigationBriefSourceReader(c.Source).ReadAsync(next, c.Ct);

            Assert.NotNull(sources);
            var earlier = Assert.Single(sources!.EarlierReports);
            Assert.Equal(request, earlier.RequestId);
            Assert.Equal(["first correction", "second correction"], earlier.Corrections!.Select(x => x.Text).ToArray());

            var brief = JsonNode.Parse(InvestigationBriefComposer.Compose(sources, DarlingInvestigationBriefTools.Tools, McpDataDetail.Full, DateTime.UtcNow))!;
            var shown = brief["earlier_reports"]![0]!["corrections"]!.AsArray();
            Assert.Equal(["first correction", "second correction"], shown.Select(x => (string?)x!["text"]).ToArray());
        });
    }
}
