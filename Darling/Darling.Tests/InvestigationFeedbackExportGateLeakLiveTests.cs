/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http.Features;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using HttpContext = Microsoft.AspNetCore.Http.HttpContext;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres (the shared web harness), so the class is
   deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// The investigation export's one-export gate (#6236) is given back on every path after it is taken (#10289): a caller that leaves the
/// read-admission queue before its turn, an admission that refuses the export, and a step that fails before the first byte of the body.
/// The answer to a failure before the body is a plain 500 that carries no download header, and no work file is left behind. A held
/// gate answers every later export 429 until the service restarts, so each test sends the next export once the gate is free and
/// expects it served.
/// </summary>
public sealed class InvestigationFeedbackExportGateLeakLiveTests
{
    private const string ExportPath = "/api/investigation-export";
    private static readonly DarlingWebSeat AdminSeat = new("pat@example.test", CanEdit: true);

    /// <summary>The longest a step waits for the export to reach the admission queue or leave it, or for the send of an aborted request to
    /// return. A wait that passes it fails the test naming the step.</summary>
    private static readonly TimeSpan QueueWait = TimeSpan.FromSeconds(15);

    private static string NewFolder() => Path.Combine(Path.GetTempPath(), "darling-export-gate-leak-" + Guid.NewGuid().ToString("N"));

    private static string[] Left(string folder) => Directory.Exists(folder) ? Directory.GetFiles(folder) : [];

    /// <summary>Another heavy read takes the one slot. It runs on a flow of its own, so the nesting marker it sets never reaches a request
    /// the test server runs: each export asks the admission for a slot of its own.</summary>
    private static async Task<ReadAdmissionTicket> HoldTheSlotAsync(ReadAdmission admission, CancellationToken ct)
    {
        var held = await Task.Run(() => admission.AdmitAsync(ReadSurface.Web, "get_wait_stats", ReadWindowBand.SevenDays, ct), ct);
        Assert.Null(held.Refusal);
        Assert.Equal(1, admission.Stats().Running);
        return held;
    }

    /// <summary>Waits, bounded, for the send of a request the test aborted to return. The test server fails that send, and the answer is not
    /// what the test judges: the gate is.</summary>
    private static async Task SendEndedAsync(Task<(int Status, byte[] Raw)> send, CancellationToken ct)
    {
        try
        {
            await send.WaitAsync(QueueWait, ct);
        }
        catch (OperationCanceledException)
        {
            /* The aborted request ends in a cancellation on the client's side, which is the point. */
        }
        catch (IOException)
        {
            /* Or in the test server's own failure of an aborted send. */
        }
        catch (TimeoutException)
        {
            Assert.Fail($"The send of the aborted export did not return within {QueueWait.TotalSeconds:F0} s.");
        }
    }

    /// <summary>The headers of an answer that make a browser save it as a download (the attachment and the export's own details).</summary>
    private static string[] DownloadHeaders(HttpContext answer) =>
        answer.Response.Headers.Keys
            .Where(name => name.Equals("Content-Disposition", StringComparison.OrdinalIgnoreCase)
                || name.StartsWith("X-Export-", StringComparison.OrdinalIgnoreCase))
            .ToArray();

    [Fact]
    public async Task AnExportThatLeavesTheAdmissionQueue_GivesTheGateBack_AndTheNextExportIsServed()
    {
        var folder = NewFolder();
        var gate = new InvestigationExportGate(folder);
        var admission = new ReadAdmission();
        admission.Configure(1);
        var sent = new ConcurrentQueue<HttpContext>();

        try
        {
            await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
            {
                await new InvestigationFeedbackStore(owner, 30).RecordAsync(
                    new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

                using var held = await HoldTheSlotAsync(admission, ct);

                /* The export takes the gate, then waits in the admission queue behind the held slot. */
                var waiting = Send("GET", ExportPath, null, null);
                await TestWait.UntilAsync(() => admission.Stats().Queued == 1, "the export to wait in the read admission queue", QueueWait, ct);
                Assert.True(gate.IsRunning, "an export that waits for admission holds the one-export gate");

                /* Its caller leaves while it is queued. */
                Assert.True(sent.TryPeek(out var waitingRequest), "the harness did not hand over the request it sent");
                waitingRequest!.Features.Get<IHttpRequestLifetimeFeature>()!.Abort();
                await SendEndedAsync(waiting, ct);
                await TestWait.UntilAsync(
                    () => admission.Stats().Queued == 0, "the export whose caller left to leave the read admission queue", QueueWait, ct);

                held.Dispose();
                Assert.Equal(0, admission.Stats().Running);

                /* The gate went back with the export that left, so the next export is served, not told one is already running. */
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                var next = await Send("GET", ExportPath, null, null);
                Assert.NotEqual(429, next.Status);
                Assert.Equal(200, next.Status);
                Assert.Contains(request.ToString(), Encoding.UTF8.GetString(next.Raw), StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
            }, exportGate: gate, readAdmission: admission, onRequest: http => sent.Enqueue(http));
        }
        finally
        {
            if (Directory.Exists(folder))
                Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task AnExportTheAdmissionRefuses_GivesTheGateBack_AndTheNextExportIsServed()
    {
        var folder = NewFolder();
        var gate = new InvestigationExportGate(folder);

        /* A wait cap of zero refuses a heavy read at once while the one slot is taken. */
        var admission = new ReadAdmission(TimeProvider.System, TimeSpan.Zero, null, maxHeavyReads: 1);

        try
        {
            await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
            {
                await new InvestigationFeedbackStore(owner, 30).RecordAsync(
                    new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

                using var held = await HoldTheSlotAsync(admission, ct);

                /* The admission's busy answer, not the gate's: the gate was free when the export arrived. */
                var refused = await Send("GET", ExportPath, null, null);
                var refusedText = Encoding.UTF8.GetString(refused.Raw);
                Assert.Equal(429, refused.Status);
                Assert.Contains("long reads", refusedText, StringComparison.Ordinal);
                Assert.DoesNotContain("already running", refusedText, StringComparison.Ordinal);

                /* The refused export gives the gate back, so the next export is served once the slot is free. */
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                held.Dispose();
                var next = await Send("GET", ExportPath, null, null);
                Assert.NotEqual(429, next.Status);
                Assert.Equal(200, next.Status);
                Assert.Contains(request.ToString(), Encoding.UTF8.GetString(next.Raw), StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
            }, exportGate: gate, readAdmission: admission);
        }
        finally
        {
            if (Directory.Exists(folder))
                Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task AnExportThatFailsBeforeItsBody_AnswersAPlain500WithNoDownloadHeader_AndLeavesNothingBehind()
    {
        var folder = NewFolder();
        var gate = new InvestigationExportGate(folder);
        var sent = new ConcurrentQueue<HttpContext>();
        var withServer = ExportPath + "?server=" + InvestigationFeedbackLiveTests.ServerName.ToLowerInvariant();

        try
        {
            await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
            {
                await new InvestigationFeedbackStore(owner, 30).RecordAsync(
                    new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

                /* A failure after the work file is written and before the first byte (the route's test seam for it). */
                gate.BeforeSend = () => throw new IOException("the connection went bad");
                var failed = await Send("GET", withServer, null, null);
                Assert.True(sent.TryDequeue(out var failedAnswer), "the harness did not hand over the request it sent");
                Assert.Equal(500, failed.Status);
                var carried = DownloadHeaders(failedAnswer!);
                Assert.True(
                    carried.Length == 0,
                    "A 500 answer carries the download headers a browser saves it by (it would be saved as the export): " + string.Join(", ", carried));
                Assert.StartsWith("application/json", failedAnswer!.Response.ContentType, StringComparison.Ordinal);
                Assert.Empty(Left(folder));

                /* The headers are on the answer that is the download. */
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                gate.BeforeSend = null;
                var served = await Send("GET", withServer, null, null);
                Assert.True(sent.TryDequeue(out var servedAnswer), "the harness did not hand over the request it sent");
                Assert.Equal(200, served.Status);
                Assert.Equal("attachment; filename=\"investigation-cases.jsonl\"", servedAnswer!.Response.Headers.ContentDisposition.ToString());
                Assert.Equal("application/x-ndjson; charset=utf-8", servedAnswer!.Response.ContentType);
                Assert.True(servedAnswer!.Response.Headers.ContainsKey("X-Export-Server"), "the download names the server it was filtered to");
                Assert.Contains(request.ToString(), Encoding.UTF8.GetString(served.Raw), StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
            }, exportGate: gate, onRequest: http => sent.Enqueue(http));
        }
        finally
        {
            if (Directory.Exists(folder))
                Directory.Delete(folder, recursive: true);
        }
    }
}
