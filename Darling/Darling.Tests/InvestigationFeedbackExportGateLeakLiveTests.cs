/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Text;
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
using HttpContext = Microsoft.AspNetCore.Http.HttpContext;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres (the shared web harness), so the class is
   deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// The investigation export's one-export gate (#6236) is given back on every path after it is taken (#10289): a caller that leaves the
/// read-admission queue before its turn, an admission that refuses the export, and a step that fails before the first byte of the body.
/// The answer to a failure before the body (a step before the copy, the copy's own first write, or the statement check's refusal) is a
/// plain JSON answer that carries no download header, and no work file is left behind: the files the route opened are closed, on every OS.
/// A body that fails after its first bytes are on the wire cannot take a status, so the route ends the connection and writes nothing more.
/// A held gate answers every later export 429 until the service restarts, so each test sends the next export once the gate is free and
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
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            /* The aborted request ends in a cancellation on the client's side, which is the point. The test's own cancellation is not it. */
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

    /// <summary>The work files the route opened (<see cref="InvestigationExportGate.ScratchOpened"/>) are all closed. Counted from the handles
    /// the route opened, so it holds on every OS: the folder check alone cannot fail where the name is removed as the file is created.</summary>
    private static void AssertWorkFilesClosed(ConcurrentQueue<FileStream> opened)
    {
        Assert.NotEmpty(opened);
        Assert.All(opened, file => Assert.False(file.CanWrite, "an export left its work file open"));
    }

    /// <summary>The request lifetime of the test server, except that it counts the times the route ends the connection.</summary>
    private sealed class AbortCountingLifetime(IHttpRequestLifetimeFeature inner) : IHttpRequestLifetimeFeature
    {
        private int _aborts;

        public int Aborts => Volatile.Read(ref _aborts);

        public CancellationToken RequestAborted
        {
            get => inner.RequestAborted;
            set => inner.RequestAborted = value;
        }

        public void Abort()
        {
            Interlocked.Increment(ref _aborts);
            inner.Abort();
        }
    }

    /// <summary>The response body of the test server, except that its first write puts only the front half of its bytes on the wire and then
    /// fails: the connection went bad after the download had begun. It keeps the bytes that reached the wire and counts the writes asked of it,
    /// the failed one included, so a write after the cut (an error body) shows.</summary>
    private sealed class BodyCutMidwayStream(Stream inner) : Stream
    {
        private readonly ArrayBufferWriter<byte> _onTheWire = new();
        private int _writes;
        private bool _cut;

        public int Writes => Volatile.Read(ref _writes);

        public byte[] OnTheWire()
        {
            lock (_onTheWire)
            {
                return _onTheWire.WrittenSpan.ToArray();
            }
        }

        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush() => inner.Flush();

        public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException("the test server answers asynchronously");

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _writes);
            if (_cut)
            {
                await inner.WriteAsync(buffer, cancellationToken);
                Record(buffer);
                return;
            }

            _cut = true;
            var front = buffer[..Math.Min(buffer.Length, Math.Max(1, buffer.Length / 2))];
            await inner.WriteAsync(front, cancellationToken);
            Record(front);
            throw new IOException("the connection went bad after the download had begun");
        }

        private void Record(ReadOnlyMemory<byte> bytes)
        {
            lock (_onTheWire)
            {
                _onTheWire.Write(bytes.Span);
            }
        }
    }

    /// <summary>The response body of the test server, except that its first write fails with <paramref name="failure"/>: the caller's
    /// connection went bad before the first byte. Every later write goes through.</summary>
    private sealed class FirstWriteFailsStream(Stream inner, Func<Exception> failure) : Stream
    {
        private bool _failed;

        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush() => inner.Flush();

        public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count)
        {
            FailTheFirst();
            inner.Write(buffer, offset, count);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            FailTheFirst();
            return inner.WriteAsync(buffer, offset, count, cancellationToken);
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            FailTheFirst();
            return inner.WriteAsync(buffer, cancellationToken);
        }

        private void FailTheFirst()
        {
            if (_failed)
                return;
            _failed = true;
            throw failure();
        }
    }

    [Fact]
    public async Task AnExportThatLeavesTheAdmissionQueue_GivesTheGateBack_AndTheNextExportIsServed()
    {
        var folder = NewFolder();
        var gate = new InvestigationExportGate(folder);
        var admission = new ReadAdmission();
        admission.Configure(1);
        var sent = new ConcurrentQueue<HttpContext>();
        var opened = new ConcurrentQueue<FileStream>();
        gate.ScratchOpened = file => opened.Enqueue(file);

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
                AssertWorkFilesClosed(opened);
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
        var opened = new ConcurrentQueue<FileStream>();
        gate.ScratchOpened = file => opened.Enqueue(file);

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
                AssertWorkFilesClosed(opened);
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
        var opened = new ConcurrentQueue<FileStream>();
        gate.ScratchOpened = file => opened.Enqueue(file);
        var withServer = ExportPath + "?server=" + InvestigationFeedbackLiveTests.ServerName.ToLowerInvariant();

        try
        {
            await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
            {
                await new InvestigationFeedbackStore(owner, 30).RecordAsync(
                    new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

                /* A failure after the work file is written and before the first byte (the route's test seam for it). The seam notes the
                   download headers the response carries at the moment it fails: none, because the route sets them only once nothing after
                   them can fail before the body starts. The answer's own headers cannot show that, since the failure answer takes off any
                   it finds. */
                string[]? atTheSeam = null;
                gate.BeforeSend = () =>
                {
                    atTheSeam = sent.TryPeek(out var inFlight) ? DownloadHeaders(inFlight) : null;
                    throw new IOException("the connection went bad");
                };
                var failed = await Send("GET", withServer, null, null);
                Assert.True(sent.TryDequeue(out var failedAnswer), "the harness did not hand over the request it sent");
                Assert.Equal(500, failed.Status);
                Assert.NotNull(atTheSeam);
                Assert.True(
                    atTheSeam!.Length == 0,
                    "The response carries the download headers before the body can still fail (a failure after them answers a 500 under a download's name): " + string.Join(", ", atTheSeam));
                var carried = DownloadHeaders(failedAnswer!);
                Assert.True(
                    carried.Length == 0,
                    "A 500 answer carries the download headers a browser saves it by (it would be saved as the export): " + string.Join(", ", carried));
                Assert.StartsWith("application/json", failedAnswer!.Response.ContentType, StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
                AssertWorkFilesClosed(opened);

                /* The headers are on the answer that is the download. */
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
                AssertWorkFilesClosed(opened);
                Assert.Equal(2, opened.Count);
            }, exportGate: gate, onRequest: http => sent.Enqueue(http));
        }
        finally
        {
            if (Directory.Exists(folder))
                Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public Task AnExportWhoseBodyFailsOnItsFirstWrite_AnswersAPlain500WithNoDownloadHeader_AndGivesTheGateBack() =>
        AnExportWhoseFirstWriteFailsAsync(() => new IOException("the connection went bad before the first byte"), 500);

    /* The privilege-refusal arm takes the download back the way the 500 arm does. No step after the headers raises a store refusal today,
       so the first write of the body raises it. */
    [Fact]
    public Task AnExportRefusedForPrivilegeAfterItsHeadersAreSet_AnswersAPlain403WithNoDownloadHeader_AndGivesTheGateBack() =>
        AnExportWhoseFirstWriteFailsAsync(() => new PostgresException("permission denied", "ERROR", "ERROR", "42501"), 403);

    /// <summary>An export whose body's first write fails with <paramref name="failure"/>, after the cases are written and the download headers
    /// are set and before any byte of the body is out, answers <paramref name="status"/> as plain JSON: no download header and no declared
    /// length but the answer's own. The gate comes back, the work file is closed and the next export is served as a download.</summary>
    private static async Task AnExportWhoseFirstWriteFailsAsync(Func<Exception> failure, int status)
    {
        var folder = NewFolder();
        var gate = new InvestigationExportGate(folder);
        var sent = new ConcurrentQueue<HttpContext>();
        var opened = new ConcurrentQueue<FileStream>();
        gate.ScratchOpened = file => opened.Enqueue(file);
        var failTheBody = true;
        var withServer = ExportPath + "?server=" + InvestigationFeedbackLiveTests.ServerName.ToLowerInvariant();

        try
        {
            await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
            {
                await new InvestigationFeedbackStore(owner, 30).RecordAsync(
                    new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

                /* The cases are written and the route sets the download headers, then the first write of the body fails: nothing of the
                   download has reached the caller, so the answer is plain JSON at the status the failure maps to and not a download. */
                var failed = await Send("GET", withServer, null, null);
                Assert.True(sent.TryDequeue(out var failedAnswer), "the harness did not hand over the request it sent");
                Assert.Equal(status, failed.Status);
                var carried = DownloadHeaders(failedAnswer!);
                Assert.True(
                    carried.Length == 0,
                    $"A {status} answer carries the download headers a browser saves it by (it would be saved as the export): " + string.Join(", ", carried));
                var declared = failedAnswer!.Response.ContentLength;
                Assert.True(
                    declared is null || declared == failed.Raw.Length,
                    $"The {status} declares a body of {declared} bytes and carries {failed.Raw.Length}: the length of the file it was going to send is still on it.");
                Assert.StartsWith("application/json", failedAnswer.Response.ContentType, StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
                AssertWorkFilesClosed(opened);

                /* The gate went back, so the next export is served with the headers of a download. */
                failTheBody = false;
                var served = await Send("GET", withServer, null, null);
                Assert.True(sent.TryDequeue(out var servedAnswer), "the harness did not hand over the request it sent");
                Assert.Equal(200, served.Status);
                Assert.Equal("attachment; filename=\"investigation-cases.jsonl\"", servedAnswer!.Response.Headers.ContentDisposition.ToString());
                Assert.Contains(request.ToString(), Encoding.UTF8.GetString(served.Raw), StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
                AssertWorkFilesClosed(opened);
            }, exportGate: gate, onRequest: http =>
            {
                sent.Enqueue(http);
                if (failTheBody)
                    http.Response.Body = new FirstWriteFailsStream(http.Response.Body, failure);
            });
        }
        finally
        {
            if (Directory.Exists(folder))
                Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task AnExportTheStatementCheckRefuses_AnswersTheChecksOwn500WithNoDownloadHeader_AndGivesTheGateBack()
    {
        var folder = NewFolder();
        var gate = new InvestigationExportGate(folder);
        var sent = new ConcurrentQueue<HttpContext>();
        var opened = new ConcurrentQueue<FileStream>();
        gate.ScratchOpened = file => opened.Enqueue(file);
        var withServer = ExportPath + "?server=" + InvestigationFeedbackLiveTests.ServerName.ToLowerInvariant();

        try
        {
            await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
            {
                await new InvestigationFeedbackStore(owner, 30).RecordAsync(
                    new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

                /* The statement check cannot read the case's line (the route's test seam for it), so the whole export is refused after
                   the work file is written: the check's own 500, never a download, and the file goes with the answer. */
                gate.StatementCheck = _ => new DarlingWebStatementSweep.Swept(SensitiveStatements.JsonRefusal, true);
                var refused = await Send("GET", withServer, null, null);
                Assert.True(sent.TryDequeue(out var refusedAnswer), "the harness did not hand over the request it sent");
                Assert.Equal(500, refused.Status);
                Assert.Contains(SensitiveStatements.JsonRefusal, Encoding.UTF8.GetString(refused.Raw), StringComparison.Ordinal);
                Assert.DoesNotContain(request.ToString(), Encoding.UTF8.GetString(refused.Raw), StringComparison.Ordinal);
                var carried = DownloadHeaders(refusedAnswer!);
                Assert.True(
                    carried.Length == 0,
                    "A refused export carries the download headers a browser saves it by: " + string.Join(", ", carried));
                Assert.StartsWith("application/json", refusedAnswer!.Response.ContentType, StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
                AssertWorkFilesClosed(opened);

                /* The refused export gave the gate back, so the next export is served. */
                gate.StatementCheck = null;
                var served = await Send("GET", withServer, null, null);
                Assert.Equal(200, served.Status);
                Assert.Contains(request.ToString(), Encoding.UTF8.GetString(served.Raw), StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
                AssertWorkFilesClosed(opened);
            }, exportGate: gate, onRequest: http => sent.Enqueue(http));
        }
        finally
        {
            if (Directory.Exists(folder))
                Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task AnExportWhoseBodyIsCutAfterItsFirstBytes_EndsTheConnectionWithNoErrorBody_AndGivesTheGateBack()
    {
        var folder = NewFolder();
        var gate = new InvestigationExportGate(folder);
        var sent = new ConcurrentQueue<HttpContext>();
        var opened = new ConcurrentQueue<FileStream>();
        gate.ScratchOpened = file => opened.Enqueue(file);
        var cutTheBody = true;
        AbortCountingLifetime? lifetime = null;
        BodyCutMidwayStream? body = null;
        var withServer = ExportPath + "?server=" + InvestigationFeedbackLiveTests.ServerName.ToLowerInvariant();

        try
        {
            await InvestigationFeedbackLiveTests.WithRawWebRoutesAsync("admin", AdminSeat, McpDataDetail.Full, null, async (owner, request, Send, ct) =>
            {
                await new InvestigationFeedbackStore(owner, 30).RecordAsync(
                    new InvestigationFeedbackSubmission(request, "wrong", null, null, "web note", "dana"), ct);

                /* The front half of the file reaches the wire, and then the connection goes bad. A status cannot follow bytes that are
                   already out, so the route ends the connection and writes nothing more: the caller sees a download that stops short of
                   the length it declared, not one that ends in an error body. The client's read of that cut fails, which is not what the
                   test judges. */
                await SendEndedAsync(Send("GET", withServer, null, null), ct);
                Assert.True(sent.TryDequeue(out var cutAnswer), "the harness did not hand over the request it sent");
                Assert.True(
                    lifetime!.Aborts == 1,
                    $"The route ended the connection {lifetime.Aborts} times after the download was cut: a response that has started takes no status, so it must end the connection once.");
                var onTheWire = body!.OnTheWire();
                Assert.NotEmpty(onTheWire);
                Assert.Equal(200, cutAnswer!.Response.StatusCode);
                var declared = cutAnswer.Response.ContentLength;
                Assert.True(
                    declared > onTheWire.Length,
                    $"The download declares {declared} bytes and {onTheWire.Length} reached the wire: the declared length is not above what was received.");
                Assert.True(
                    body.Writes == 1,
                    $"The body was written {body.Writes} times: a write after the cut is an answer put behind the bytes of a download.");
                Assert.DoesNotContain(DarlingWebFailureLog.GenericMessage, Encoding.UTF8.GetString(onTheWire), StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
                AssertWorkFilesClosed(opened);

                /* The gate went back, so the next export is served whole. */
                cutTheBody = false;
                var served = await Send("GET", withServer, null, null);
                Assert.Equal(200, served.Status);
                Assert.Contains(request.ToString(), Encoding.UTF8.GetString(served.Raw), StringComparison.Ordinal);
                await InvestigationFeedbackLiveTests.ExportGateIsFreeAsync(gate, ct);
                Assert.Empty(Left(folder));
                AssertWorkFilesClosed(opened);
            }, exportGate: gate, onRequest: http =>
            {
                sent.Enqueue(http);
                if (!cutTheBody)
                    return;
                lifetime = new AbortCountingLifetime(http.Features.Get<IHttpRequestLifetimeFeature>()!);
                http.Features.Set<IHttpRequestLifetimeFeature>(lifetime);
                body = new BodyCutMidwayStream(http.Response.Body);
                http.Response.Body = body;
            });
        }
        finally
        {
            if (Directory.Exists(folder))
                Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public void TheClearOfTheDownloadHeaders_TakesEveryHeaderTheDownloadSets_AndKeepsTheRest()
    {
        var response = new Microsoft.AspNetCore.Http.DefaultHttpContext().Response;
        response.ContentType = "application/x-ndjson; charset=utf-8";
        response.Headers.ContentDisposition = "attachment; filename=\"investigation-cases.jsonl\"";
        response.Headers["X-Export-Truncated"] = "2000";
        response.Headers["x-export-held-back"] = "3";
        response.Headers["X-Export-Server"] = "LcFeedbackSrv";
        response.ContentLength = 1234;
        response.Headers["Cache-Control"] = "no-store";
        response.Headers["X-Exports"] = "kept";

        DarlingWebEndpoints.ClearExportDownloadHeaders(response);

        Assert.Null(response.ContentType);
        Assert.Null(response.ContentLength);
        Assert.False(response.Headers.ContainsKey("Content-Disposition"), "the attachment name is still on the response");
        var exportHeaders = response.Headers.Keys.Where(name => name.StartsWith("X-Export-", StringComparison.OrdinalIgnoreCase)).ToArray();
        Assert.True(exportHeaders.Length == 0, "the export's own headers are still on the response: " + string.Join(", ", exportHeaders));
        Assert.Equal("no-store", response.Headers["Cache-Control"].ToString());
        Assert.Equal("kept", response.Headers["X-Exports"].ToString());
    }
}
