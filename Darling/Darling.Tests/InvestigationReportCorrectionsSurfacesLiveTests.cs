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
using System.Security.Cryptography;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database and a role with a per-run name, so the class is deliberately NOT
   [Collection("live-postgres")]. */

/// <summary>
/// #10245: the surfaces people read, run as the provisioned login each one connects as (the grants replay from
/// <see cref="DarlingManagedRoles.BuildProvisioningSql"/>, as <see cref="ViewerGrantReplay"/> does). The <c>mcp</c> login adds corrections
/// (the request row lock, the count and the insert) and reads them back, and is refused an UPDATE or a DELETE of one. The <c>web</c> login
/// serves them on the page's report read, the <c>viewer</c> login shows them in the Viewer's detail pane and feedback list, and the export
/// line and the feedback list carry them, so none of them shows only the claim the agent has since corrected.
/// </summary>
public sealed class InvestigationReportCorrectionsSurfacesLiveTests
{
    private const int ServerId = 7_654_402;
    private const string ServerName = "CorrectionSurfaceSrv";
    private const string Agent = "triage-bot";
    private const string FirstCorrection = "the newest tag was a hotfix, not the release";
    private const string SecondCorrection = "the blocker was a backup job: WHERE name = 'zebra-42-literal'";

    private static readonly string RolePassword = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));

    private const string Evidence =
        "[{\"tool\":\"get_blocking\",\"arguments\":{},\"key_numbers\":\"412 s\",\"basis\":\"verified\"}]";

    private sealed record RoleCtx(NpgsqlDataSource Owner, NpgsqlDataSource AsRole, string RoleConnectionString, CancellationToken Ct);

    /// <summary>Mints a scratch store, replays the grants of <paramref name="managedRole"/> onto a fresh login and runs <paramref name="body"/>.</summary>
    private static async Task WithRoleAsync(string managedRole, Func<RoleCtx, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the report correction surface tests.");

        var ct = TestContext.Current.CancellationToken;
        var roleName = "corr_" + managedRole + "_" + Guid.NewGuid().ToString("N")[..8];
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var ownerString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var owner = NpgsqlDataSource.Create(ownerString);
        await using (var connection = new NpgsqlConnection(ownerString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        }

        var bodySucceeded = false;
        try
        {
            await ExecAsync(owner, $"CREATE ROLE {roleName} LOGIN NOSUPERUSER PASSWORD '{RolePassword}'", ct);
            foreach (var statement in ViewerGrantReplay.StatementsFor(roleName, scratch.DatabaseName, managedRole))
                await ExecAsync(owner, statement, ct);

            var roleString = new NpgsqlConnectionStringBuilder(ownerString) { Username = roleName, Password = RolePassword, Pooling = false }.ConnectionString;
            await using var asRole = NpgsqlDataSource.Create(roleString);
            await body(new RoleCtx(owner, asRole, roleString, ct));
            bodySucceeded = true;
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () => ExecAsync(owner, $"DROP OWNED BY {roleName}; DROP ROLE IF EXISTS {roleName};", CancellationToken.None));
        }
    }

    /// <summary>Opens a request on the service's connection, then claims it and submits its report on <paramref name="agentStore"/>'s.</summary>
    private static async Task<(Guid Request, Guid Claim)> ReportedAsync(
        InvestigationRequestStore opener, InvestigationRequestStore agentStore, string metric, CancellationToken ct)
    {
        var alert = new InvestigationAlert(1, ServerId, ServerName, "blocking", metric, DateTime.UtcNow.AddSeconds(-5),
            new[] { "key-" + metric }, null, 20, 100, LeaseMinutes: 15, ExpiryMinutes: 240);
        var request = (await opener.OpenOrJoinAsync(alert, ct)).RequestId!.Value;
        var claim = (await agentStore.ClaimAsync(request, Agent, ct)).ClaimId!.Value;
        var answer = await DarlingMcpInvestigationTools.SubmitAsync(agentStore, request.ToString(), claim.ToString(), 1, "real",
            "the newest tag is the release", Evidence, "a summary", null, null, ct);
        Assert.Equal("reported", JsonNode.Parse(answer)!["status"]!.GetValue<string>());
        return (request, claim);
    }

    private static async Task<string> CorrectAsync(InvestigationRequestStore store, Guid request, Guid claim, string text, CancellationToken ct) =>
        JsonNode.Parse(await DarlingMcpInvestigationTools.CorrectReportAsync(store, request.ToString(), claim.ToString(), text, ct, null, null))!["status"]!.GetValue<string>();

    private static async Task SeedCorrectionsAsync(InvestigationRequestStore store, Guid request, Guid claim, CancellationToken ct)
    {
        Assert.Equal("corrected", await CorrectAsync(store, request, claim, FirstCorrection, ct));
        Assert.Equal("corrected", await CorrectAsync(store, request, claim, SecondCorrection, ct));
    }

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var command = source.CreateCommand("SELECT count(*) FROM config.investigation_report_corrections");
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The provisioned <c>mcp</c> login adds a correction (it locks the request row, counts and inserts), reads them back, and is refused an
    /// UPDATE and a DELETE of one. The first live tests ran as the store owner, so this is the one that proves the grants.</summary>
    [Fact]
    public async Task TheMcpLogin_AddsCorrections_ReadsThemBack_AndCannotUpdateOrDeleteOne()
    {
        await WithRoleAsync("mcp", async c =>
        {
            var ownerStore = new InvestigationRequestStore(c.Owner, 30);
            var mcpStore = new InvestigationRequestStore(c.AsRole, 30);
            var (request, claim) = await ReportedAsync(ownerStore, mcpStore, "Blocking", c.Ct);

            await SeedCorrectionsAsync(mcpStore, request, claim, c.Ct);

            Assert.Equal(2, await CountAsync(c.Owner, c.Ct));
            var read = JsonNode.Parse(await DarlingMcpInvestigationTools.ReportsAsync(c.AsRole, McpDataDetail.Full, null, request.ToString(), 24, c.Ct))!;
            var corrections = read["reports"]![0]!["corrections"]!.AsArray();
            Assert.Equal([FirstCorrection, SecondCorrection], corrections.Select(x => x!["text"]!.GetValue<string>()).ToArray());

            var update = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(c.AsRole, "UPDATE config.investigation_report_corrections SET text = 'rewritten'", c.Ct));
            Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, update.SqlState);
            var delete = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(c.AsRole, "DELETE FROM config.investigation_report_corrections", c.Ct));
            Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, delete.SqlState);
            Assert.Equal(2, await CountAsync(c.Owner, c.Ct));
        });
    }

    /// <summary>The report read the Investigations page makes, served as the <c>web</c> login, carries the corrections oldest first.</summary>
    [Fact]
    public async Task TheWebReportRead_AsTheWebLogin_CarriesTheCorrections()
    {
        await WithRoleAsync("web", async c =>
        {
            var ownerStore = new InvestigationRequestStore(c.Owner, 30);
            var (request, claim) = await ReportedAsync(ownerStore, ownerStore, "Blocking", c.Ct);
            await SeedCorrectionsAsync(ownerStore, request, claim, c.Ct);

            var context = new DefaultHttpContext();
            context.Request.QueryString = new QueryString("?request_id=" + request);
            var body = JsonNode.Parse(await DarlingWebEndpoints.BuildReadDispatch()["get_investigation_reports"](context, c.AsRole, null!))!;

            var corrections = body["reports"]![0]!["corrections"]!.AsArray();
            Assert.Equal([FirstCorrection, SecondCorrection], corrections.Select(x => x!["text"]!.GetValue<string>()).ToArray());
            Assert.All(corrections, x => Assert.NotNull(x!["corrected_at"]));
        });
    }

    /// <summary>The Viewer, as the <c>viewer</c> login, reads the corrections into the detail pane's report and into the feedback list, and the pane's
    /// text shows them under the report. On a store that has no corrections table (a Viewer updated before its service) both reads still answer, with none.</summary>
    [Fact]
    public async Task TheViewerDetailAndFeedbackList_AsTheViewerLogin_ShowTheCorrections_AndSurviveAStoreWithoutThem()
    {
        await WithRoleAsync("viewer", async c =>
        {
            var ownerStore = new InvestigationRequestStore(c.Owner, 30);
            var (request, claim) = await ReportedAsync(ownerStore, ownerStore, "Blocking", c.Ct);
            await SeedCorrectionsAsync(ownerStore, request, claim, c.Ct);
            await new InvestigationFeedbackStore(c.Owner, 30).RecordAsync(new InvestigationFeedbackSubmission(request, "wrong", null, null, "it was a hotfix", "dana"), c.Ct);

            await using var viewer = new ViewerDataService(c.RoleConnectionString);
            var detail = await viewer.GetInvestigationRequestDetailAsync(request, c.Ct);
            var report = Assert.Single(detail.Reports);
            Assert.Equal([FirstCorrection, SecondCorrection], report.Corrections.Select(x => x.Text).ToArray());
            var shown = InvestigationsWindow.FormatReport(report);
            Assert.True(shown.IndexOf("Root cause: the newest tag is the release", StringComparison.Ordinal) < shown.IndexOf(FirstCorrection, StringComparison.Ordinal));
            Assert.True(shown.IndexOf(FirstCorrection, StringComparison.Ordinal) < shown.IndexOf(SecondCorrection, StringComparison.Ordinal));

            var (rows, _) = await viewer.GetInvestigationFeedbackListAsync(7, c.Ct);
            Assert.Equal([FirstCorrection, SecondCorrection], Assert.Single(rows).Corrections!.Select(x => x.Text).ToArray());

            await ExecAsync(c.Owner, "DROP TABLE config.investigation_report_corrections", c.Ct);
            var older = await viewer.GetInvestigationRequestDetailAsync(request, c.Ct);
            Assert.Empty(Assert.Single(older.Reports).Corrections);
            var (olderRows, _) = await viewer.GetInvestigationFeedbackListAsync(7, c.Ct);
            Assert.Empty(Assert.Single(olderRows).Corrections ?? []);
        });
    }

    /// <summary>The web feedback list's body and the export both carry the corrections, so a case handed to an agent's test set never holds only the
    /// wrong claim. The export masks the text as the report's is masked.</summary>
    [Fact]
    public async Task TheFeedbackListBody_AndTheExportLine_CarryTheCorrections_MaskedAsTheReportIs()
    {
        await WithRoleAsync("viewer", async c =>
        {
            var ownerStore = new InvestigationRequestStore(c.Owner, 30);
            var (request, claim) = await ReportedAsync(ownerStore, ownerStore, "Blocking", c.Ct);
            await SeedCorrectionsAsync(ownerStore, request, claim, c.Ct);
            await new InvestigationFeedbackStore(c.Owner, 30).RecordAsync(new InvestigationFeedbackSubmission(request, "wrong", null, null, "it was a hotfix", "dana"), c.Ct);

            var (rows, _) = await new InvestigationFeedbackStore(c.Owner, 30).ListReportedAsync(DateTime.UtcNow.AddDays(-1), null, 50, c.Ct);
            var body = DarlingWebEndpoints.FeedbackListBody(rows, false, [], 24, false);
            Assert.Equal(ServerId, (int?)body["requests"]![0]!["server_id"]);
            var listed = body["requests"]![0]!["corrections"]!.AsArray();
            Assert.Equal([FirstCorrection, SecondCorrection], listed.Select(x => x!["text"]!.GetValue<string>()).ToArray());
            Assert.All(listed, x => Assert.NotNull(x!["corrected_at_utc"]));

            var cases = new List<InvestigationFeedbackCase>();
            await ownerStore.ReadFeedbackCasesAsync(null, null, null, null, 10, x =>
            {
                cases.Add(x);
                return Task.CompletedTask;
            }, c.Ct);
            var exported = Assert.Single(cases);

            var full = JsonNode.Parse(InvestigationFeedbackExport.Line(exported, McpDataDetail.Full, null)!)!;
            Assert.Equal([FirstCorrection, SecondCorrection], full["report"]!["corrections"]!.AsArray().Select(x => x!["text"]!.GetValue<string>()).ToArray());

            var masked = InvestigationFeedbackExport.Line(exported, McpDataDetail.MaskLiterals, null)!;
            Assert.Contains("the blocker was a backup job", masked, StringComparison.Ordinal);
            Assert.DoesNotContain("zebra-42-literal", masked, StringComparison.Ordinal);
        });
    }
}
