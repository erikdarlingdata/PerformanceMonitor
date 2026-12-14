/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http.Features;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres (the shared web harness), so the class is
   deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// The limits of the investigation export (#6236) on a live store: one web export runs at a time and a second answers busy; the
/// read-admission slot is held for the store read and released before the file is sent; the route is heavy from its first call; no
/// work file remains after a send, a withheld statement, a failure or a client that goes away; Ctrl+C on the command line deletes its partial
/// file; and a case a live practice replays is in neither the export nor another case's stored brief while the practice is live.
/// </summary>
public sealed class InvestigationFeedbackExportLimitsLiveTests
{
    private const string Route = DarlingWebEndpoints.InvestigationExportRoute;
    private const string Credential = "pw-Zq93-NotAWord";
    private static readonly DarlingWebSeat AdminSeat = new("pat@example.test", CanEdit: true);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string NewFolder() => Path.Combine(Path.GetTempPath(), "darling-export-limits-" + Guid.NewGuid().ToString("N"));

    private static string[] Left(string folder) => Directory.Exists(folder) ? Directory.GetFiles(folder) : [];

    [Fact]
    public async Task TheRoute_IsHeavyFromItsFirstCall_AndTakesASlotWithNoHistory()
    {
        var admission = new ReadAdmission();
        admission.Configure(1);
        Assert.True(admission.IsHeavy(ReadSurface.Web, Route, ReadWindowBand.None, out _));
        Assert.False(admission.IsHeavy(ReadSurface.Web, "get_wait_stats", ReadWindowBand.None, out _));

        using var ticket = await admission.AdmitAsync(ReadSurface.Web, Route, ReadWindowBand.None, TestContext.Current.CancellationToken);
        Assert.Null(ticket.Refusal);
        Assert.Equal(1, admission.Stats().Running);
    }

    [Fact]
    public async Task ASecondExport_WhileOneRuns_AnswersBusy_TheSlotIsReleasedBeforeTheSend_AndNothingIsLeftBehind()
    {
        var folder = NewFolder();
        var admission = new ReadAdmission();
        admission.Configure(1);
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var runningAtSend = -1;
        var gate = new InvestigationExportGate(folder)
        {
            BeforeSend = async () =>
            {
                runningAtSend = admission.Stats().Running;
                reached.TrySetResult();
                await release.Task;
            },
        };

        await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
        {
            await new InvestigationFeedbackStore(owner, 30).RecordAsync(
                new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

            var first = Send("GET", "/api/investigation-export", null, null);
            await TestWait.UntilAsync(
                () => reached.Task.IsCompleted || first.IsCompleted,
                "the first export to reach its send seam (BeforeSend), where it is held until the test releases it, or to end without reaching it",
                TimeSpan.FromSeconds(30), ct);
            if (!reached.Task.IsCompleted)
            {
                Assert.Fail(first.IsCompletedSuccessfully
                    ? $"The first export answered {first.Result.Status} without reaching its send seam (BeforeSend): {Encoding.UTF8.GetString(first.Result.Raw)}"
                    : $"The first export ended {first.Status} without reaching its send seam (BeforeSend): {first.Exception?.GetBaseException().Message}");
            }

            /* The slot covered the store read only: the first export is now sending, and holds none. */
            Assert.Equal(0, runningAtSend);
            using (var other = await admission.AdmitAsync(ReadSurface.Web, "get_wait_stats", ReadWindowBand.SevenDays, ct))
            {
                Assert.Null(other.Refusal);
                Assert.Equal(1, admission.Stats().Running);
            }

            /* One export at a time: the second answers busy, and creates no file. */
            var filesWhileFirstSends = Left(folder).Length;
            var second = await Send("GET", "/api/investigation-export", null, null);
            Assert.Equal(429, second.Status);
            Assert.Contains("already running", Encoding.UTF8.GetString(second.Raw), StringComparison.Ordinal);
            Assert.Equal(filesWhileFirstSends, Left(folder).Length);

            release.SetResult();
            var served = await first;
            Assert.Equal(200, served.Status);
            Assert.Contains(request.ToString(), Encoding.UTF8.GetString(served.Raw), StringComparison.Ordinal);

            /* The gate is free again once the first is done: the route's finally gives it back. The wait is a bounded check of that, and
               it fails naming the gate if the finally never runs, where a send into a held gate would fail as a bare 429. */
            await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
            gate.BeforeSend = null;
            Assert.Equal(200, (await Send("GET", "/api/investigation-export", null, null)).Status);

            /* On Windows the route deletes the work file before its finally gives the gate back, so a free gate means no file is left
               (off Windows the work file's name is removed when it is created, so the folder is always empty). The wait is the same
               bounded check, ahead of the folder check here and the folder delete below. */
            await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
            Assert.Empty(Left(folder));
        }, gate, admission);

        if (Directory.Exists(folder))
            Directory.Delete(folder, recursive: true);
    }

    [Fact]
    public async Task NoWorkFileRemains_AfterASend_AFailureAClientDisconnect_AndAWithheldStatement()
    {
        var folder = NewFolder();
        var gate = new InvestigationExportGate(folder);
        IHttpRequestLifetimeFeature? lifetime = null;

        await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
        {
            var store = new InvestigationRequestStore(owner, 30, () => DateTime.UtcNow);
            var feedback = new InvestigationFeedbackStore(owner, 30);
            await feedback.RecordAsync(new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

            /* A send. On Windows the route deletes the work file, and then its finally gives the gate back (off Windows the work file's
               name is removed when it is created, so each folder check below finds the folder empty). Each wait below is a bounded
               check of the gate ahead of the folder check, and it fails naming the gate if the gate is never given back. A free gate
               also means the next send is not told busy. */
            Assert.Equal(200, (await Send("GET", "/api/investigation-export", null, null)).Status);
            await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
            Assert.Empty(Left(folder));

            /* A failure after the file exists: the route answers 500. A gate still held answers 429, so the 500 shows the export got past
               the gate, and the flag shows the failure came from the seam the route runs once the work file exists, so the folder check
               below has a file to find gone. */
            var beforeSendRan = false;
            gate.BeforeSend = () =>
            {
                beforeSendRan = true;
                throw new IOException("the connection went bad");
            };
            var failed = await Send("GET", "/api/investigation-export", null, null);
            Assert.Equal(500, failed.Status);
            Assert.True(beforeSendRan);

            /* The failed route has deleted its work file and given the gate back in its finally: the same bounded check, ahead of the
               folder check and of the abort leg's send. */
            await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
            Assert.Empty(Left(folder));

            /* A client that goes away while the file is being sent. The first flag is set where the abort fires, and the second where the
               send ends in the cancellation the abort causes, so an export that answered 403 or 429 without reaching the seam fails the
               leg instead of passing it. */
            var aborted = false;
            var cancelled = false;
            int? answered = null;
            gate.BeforeSend = () =>
            {
                aborted = true;
                lifetime!.Abort();
                return Task.CompletedTask;
            };
            try
            {
                answered = (await Send("GET", "/api/investigation-export", null, null)).Status;
            }
            catch (OperationCanceledException)
            {
                /* The aborted request ends in a cancellation, which is the point. */
                cancelled = true;
            }

            Assert.True(aborted, $"The abort leg: the export never reached its send seam, so no client was aborted (it answered {answered}).");
            Assert.True(cancelled, $"The abort leg: the aborted send was not cancelled (it answered {answered}).");

            /* On Windows the client sees the abort before the server's handler has unwound and closed its delete-on-close handle, so the
               file goes a moment after the client call returns (#6317: slower under the TimescaleDB store). It must still go: wait for
               it, bounded. */
            await TestWait.UntilAsync(
                () => Left(folder).Length == 0,
                "the work file to be deleted after the client went away (the export folder still holds a file)",
                InvestigationFeedbackLiveTests.ExportGateWait, ct);

            Assert.Empty(Left(folder));

            /* This is the one wait the abort needs. The aborted client's call returned before the route unwound, and the route gives the
               gate back only in its finally, so the next export is sent once that finally has run, or it is told 429. */
            await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);

            /* A case with a credential statement: the check withholds the statement and the download is served (a 200) with the case in
               it, the statement replaced by the placeholder in each field that held it, and no work file remains (on Windows). A busy
               429 (the gate still held), a 403 (a seat or a login the export refuses) or a 500 (the statement check refusing the whole
               export) fails the leg at its status, and the message carries the response body. */
            gate.BeforeSend = null;
            var risky = await InvestigationFeedbackExportLiveTests.CaseAsync(
                owner, store, InvestigationFeedbackLiveTests.ServerId, InvestigationFeedbackLiveTests.ServerName, "resources", 2, ct,
                credential: $"CREATE LOGIN exporter WITH PASSWORD = '{Credential}'", dedup: "risky");
            Assert.Equal(
                InvestigationFeedbackOutcome.Recorded,
                (await feedback.RecordAsync(new InvestigationFeedbackSubmission(risky, "wrong", null, null, "note", "dana"), ct)).Outcome);
            var download = await Send("GET", "/api/investigation-export", null, null);
            var body = Encoding.UTF8.GetString(download.Raw);
            Assert.True(
                download.Status == 200,
                $"The withheld-statement leg: the download answered {download.Status}, not 200 (429 is a held gate, 403 a refused seat or login, 500 the statement check's refusal). Body: {body}");
            Assert.DoesNotContain(Credential, body, StringComparison.Ordinal);

            /* The body holds two cases, one per line: the harness case and this one. The placeholder is in this case's line, in each of
               the three fields that held the statement (the root cause, the first evidence item the case writes it into, and the first
               finding's story), and the other case's line carries none. */
            bool IsRisky(string line) => string.Equals((string?)JsonNode.Parse(line)?["request_id"], risky.ToString(), StringComparison.Ordinal);
            var lines = body.Split('\n', StringSplitOptions.RemoveEmptyEntries);
            var riskyLine = JsonNode.Parse(Assert.Single(lines, line => IsRisky(line)))!;
            var otherLine = Assert.Single(lines, line => !IsRisky(line));
            Assert.Contains(SensitiveStatements.PlaceholderText, (string)riskyLine["report"]!["root_cause"]!, StringComparison.Ordinal);
            Assert.Contains(SensitiveStatements.PlaceholderText, riskyLine["report"]!["evidence_unlabelled"]![0]!.ToJsonString(), StringComparison.Ordinal);
            Assert.Contains(SensitiveStatements.PlaceholderText, (string)riskyLine["brief"]!["findings"]![0]!["story"]!, StringComparison.Ordinal);
            Assert.DoesNotContain(SensitiveStatements.PlaceholderText, otherLine, StringComparison.Ordinal);
            await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
            Assert.Empty(Left(folder));
        }, gate, null, http => lifetime = http.Features.Get<IHttpRequestLifetimeFeature>());

        if (Directory.Exists(folder))
            Directory.Delete(folder, recursive: true);
    }

    [Fact]
    public async Task CtrlC_OnTheCliVerb_CancelsTheExport_AndDeletesThePartialFile()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the investigation export live tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var owner = await InvestigationFeedbackLiveTests.MigratedAsync(scratch, ct);
        var store = new InvestigationRequestStore(owner, 30, () => DateTime.UtcNow);
        var request = await InvestigationFeedbackExportLiveTests.CaseAsync(
            owner, store, InvestigationFeedbackLiveTests.ServerId, InvestigationFeedbackLiveTests.ServerName, "blocking", 1, ct);
        await new InvestigationFeedbackStore(owner, 30).RecordAsync(new InvestigationFeedbackSubmission(request, "wrong", null, null, null, "dana"), ct);

        var file = Path.Combine(Path.GetTempPath(), "darling-export-" + Guid.NewGuid().ToString("N") + ".jsonl");
        try
        {
            Assert.True(DarlingCliCommands.TryParseExportInvestigationsArgs([file], out var args, out _));
            using var output = new StringWriter(CultureInfo.InvariantCulture);
            using var error = new StringWriter(CultureInfo.InvariantCulture);

            await using var holder = await owner.OpenConnectionAsync(ct);
            await using var transaction = await holder.BeginTransactionAsync(ct);
            await using (var lockCommand = new NpgsqlCommand("LOCK TABLE config.investigation_feedback IN ACCESS EXCLUSIVE MODE", holder, transaction))
            {
                await lockCommand.ExecuteNonQueryAsync(ct);
            }

            string[] Partials() => Directory.GetFiles(Path.GetDirectoryName(file)!, "." + Path.GetFileName(file) + ".*.partial");

            /* The token the verb is given is never cancelled: only the key press stops it. */
            var export = DarlingCliCommands.ExportInvestigationsAsync(owner, args!, McpDataDetail.Full, output, error, ct);
            await TestWait.UntilAsync(() => Partials().Length > 0, "the export to create its partial file", TimeSpan.FromSeconds(30), ct);

            InvestigationExportCancelKey.Press();
            Assert.Equal(DarlingCliCommands.InvestigationExportCancelledExitCode, await export);
            await transaction.RollbackAsync(ct);

            Assert.False(File.Exists(file));
            Assert.Empty(Partials());
            Assert.Contains("Cancelled", error.ToString(), StringComparison.Ordinal);
        }
        finally
        {
            File.Delete(file);
        }
    }

    private static Action<JsonObject> BriefListing(Guid replayedCase, Guid unrelatedCase) => brief =>
    {
        brief["earlier_reports"] = new JsonArray(
            new JsonObject { ["request_id"] = replayedCase.ToString(), ["verdict"] = "real", ["root_cause"] = "ROOT-OF-THE-REPLAYED-CASE" },
            new JsonObject { ["request_id"] = unrelatedCase.ToString(), ["verdict"] = "real", ["root_cause"] = "ROOT-OF-ANOTHER-CASE" });
        brief["prior_links"] = new JsonArray(
            new JsonObject { ["request_id"] = replayedCase.ToString(), ["kind"] = "jira", ["url"] = "https://tracker.example.invalid/REPLAYED-1" },
            new JsonObject { ["request_id"] = unrelatedCase.ToString(), ["kind"] = "jira", ["url"] = "https://tracker.example.invalid/OTHER-2" });
    };

    [Fact]
    public async Task ACaseALivePracticeReplays_IsInNeitherTheExportNorAnotherCasesStoredBrief_WhileLive_AndIsBackWhenItEnds()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the investigation export live tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var owner = await InvestigationFeedbackLiveTests.MigratedAsync(scratch, ct);
        var store = new InvestigationRequestStore(owner, 30, () => DateTime.UtcNow);
        var feedback = new InvestigationFeedbackStore(owner, 30);
        var unrelated = Guid.NewGuid();

        var replayed = await InvestigationFeedbackExportLiveTests.CaseAsync(
            owner, store, InvestigationFeedbackLiveTests.ServerId, InvestigationFeedbackLiveTests.ServerName, "blocking", 5, ct, dedup: "replayed-case");
        var later = await InvestigationFeedbackExportLiveTests.CaseAsync(
            owner, store, InvestigationFeedbackLiveTests.ServerId, InvestigationFeedbackLiveTests.ServerName, "blocking", 1, ct,
            dedup: "later-case", shapeBrief: BriefListing(replayed, unrelated));
        await feedback.RecordAsync(new InvestigationFeedbackSubmission(replayed, "wrong", null, null, "judged", "dana"), ct);
        await feedback.RecordAsync(new InvestigationFeedbackSubmission(later, "right", null, null, "judged too", "dana"), ct);

        async Task<(string[] Lines, string LaterBrief, string LaterRead)> ReadBothAsync(bool hide)
        {
            using var bytes = new MemoryStream();
            var outcome = await InvestigationFeedbackExport.WriteAsync(store, null, null, null, null, McpDataDetail.Full, null, bytes, ct);
            Assert.False(outcome.Refused);
            var lines = Encoding.UTF8.GetString(bytes.ToArray()).Split('\n', StringSplitOptions.RemoveEmptyEntries);
            var laterLine = lines.SingleOrDefault(l => l.Contains(later.ToString(), StringComparison.Ordinal)) ?? "";
            var read = await DarlingMcpInvestigationTools.ReportsAsync(owner, McpDataDetail.Full, null, later.ToString(), 24, ct, hideLivePracticeAnswers: hide);
            return (lines, laterLine, read);
        }

        /* No practice yet: both cases, and the stored brief of the later case lists the earlier one. */
        var before = await ReadBothAsync(hide: true);
        Assert.Equal(2, before.Lines.Length);
        Assert.Contains("ROOT-OF-THE-REPLAYED-CASE", before.LaterBrief, StringComparison.Ordinal);
        Assert.Contains("ROOT-OF-THE-REPLAYED-CASE", before.LaterRead, StringComparison.Ordinal);

        /* A practice replays the first case. */
        var practice = (await new InvestigationPracticeStore(owner, 30, () => DateTime.UtcNow).OpenAsync(replayed, "person:lee", ct)).RequestId!.Value;
        var live = await ReadBothAsync(hide: true);
        var onlyLater = Assert.Single(live.Lines);
        Assert.Equal(later.ToString(), (string)JsonNode.Parse(onlyLater)!["request_id"]!);
        foreach (var text in new[] { live.LaterBrief, live.LaterRead })
        {
            Assert.DoesNotContain("ROOT-OF-THE-REPLAYED-CASE", text, StringComparison.Ordinal);
            Assert.DoesNotContain("REPLAYED-1", text, StringComparison.Ordinal);
            Assert.DoesNotContain(replayed.ToString(), text, StringComparison.Ordinal);
            /* What the practice does not replay stays. */
            Assert.Contains("ROOT-OF-ANOTHER-CASE", text, StringComparison.Ordinal);
            Assert.Contains("OTHER-2", text, StringComparison.Ordinal);
        }

        /* An operator's read (no hiding) still sees the stored brief as it was. */
        Assert.Contains("ROOT-OF-THE-REPLAYED-CASE", (await ReadBothAsync(hide: false)).LaterRead, StringComparison.Ordinal);

        /* The practice ends (its claims run out): the case is back in the export and in the later case's brief. */
        await using (var end = owner.CreateCommand($"UPDATE config.investigation_requests SET state = 'open', claim_count = 3 WHERE request_id = '{practice}'"))
        {
            await end.ExecuteNonQueryAsync(ct);
        }

        var after = await ReadBothAsync(hide: true);
        Assert.Equal(2, after.Lines.Length);
        Assert.Contains("ROOT-OF-THE-REPLAYED-CASE", after.LaterBrief, StringComparison.Ordinal);
        Assert.Contains("ROOT-OF-THE-REPLAYED-CASE", after.LaterRead, StringComparison.Ordinal);
    }

    [Fact]
    public void TheReplayFilter_LeavesABriefAloneWhenNothingIsReplayed_AndWithholdsOneItCannotRead()
    {
        var brief = new JsonObject { ["earlier_reports"] = new JsonArray(new JsonObject { ["request_id"] = Guid.NewGuid().ToString() }) }.ToJsonString();
        Assert.Same(brief, InvestigationReplayFilter.WithoutReplayed(brief, new System.Collections.Generic.HashSet<Guid>()));
        Assert.Null(InvestigationReplayFilter.WithoutReplayed("not json", new System.Collections.Generic.HashSet<Guid> { Guid.NewGuid() }));
        Assert.Null(InvestigationReplayFilter.WithoutReplayed(null, new System.Collections.Generic.HashSet<Guid> { Guid.NewGuid() }));
    }
}
