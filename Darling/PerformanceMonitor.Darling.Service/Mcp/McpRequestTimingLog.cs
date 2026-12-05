/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// What the timing log notes about one MCP HTTP request while it runs (#10446): the instant the service first saw it, the instant its
/// response started, the MCP method and tool name when the request names them, and whether it reached the MCP step. The queued line is a
/// <see cref="McpTimingLine"/> copied from this at the end of the request, so the writer never reads state a request thread still writes.
/// Nothing from the arguments, the body or a header is held.
/// </summary>
internal sealed class McpRequestTiming
{
    internal McpRequestTiming(DateTime arrivedUtc, long arrivedTimestamp, string connectionId, string route)
    {
        ArrivedUtc = arrivedUtc;
        ArrivedTimestamp = arrivedTimestamp;
        ConnectionId = connectionId;
        Route = route;
    }

    internal DateTime ArrivedUtc { get; }

    internal long ArrivedTimestamp { get; }

    internal string ConnectionId { get; }

    internal string Route { get; }

    /// <summary>The stopwatch instant the response started, or -1 while it has not. Set once, from the thread that starts the response.</summary>
    internal long FirstByteTimestamp = -1;

    internal bool Failed;

    /// <summary>True once the request got past every gate to the step just before the MCP endpoint. A request that did not is a refusal.</summary>
    internal bool Reached;

    internal string? Method;

    internal string? Tool;

    /// <summary>Notes the instant the response starts: the first call wins.</summary>
    internal void MarkFirstByte() => Interlocked.CompareExchange(ref FirstByteTimestamp, Stopwatch.GetTimestamp(), -1);
}

/// <summary>One finished request, copied whole at the end of the request: every value the line needs, so formatting it later reads nothing that can change.
/// <see cref="FirstByteTimestamp"/> is -1 and <see cref="Status"/> is null only for a request the client had abandoned before a response started.</summary>
internal readonly record struct McpTimingLine(
    DateTime ArrivedUtc,
    long ArrivedTimestamp,
    long FirstByteTimestamp,
    long EndTimestamp,
    int? Status,
    bool Aborted,
    string? Method,
    string? Tool,
    string Route,
    string ConnectionId);

/// <summary>
/// The MCP request timing log (#10446): one line per MCP HTTP request in <c>darling-mcp-timing_yyyyMMdd.log</c> (UTC date) in the
/// service's log folder, so that when a client sees a slow first byte an operator can tell whether the service saw the request
/// late, answered it late, or whether the time went outside the service. It exists only while <c>mcp.requestTimingLog</c> is on:
/// with the switch off the host builds no instance and adds no middleware, so a request pays nothing.
///
/// <para>A line is <c>arrived=&lt;UTC ms&gt; first_byte_ms=&lt;offset&gt; end_ms=&lt;offset&gt; status=&lt;code&gt; method=&lt;MCP method&gt;
/// tool=&lt;tool name&gt; route=&lt;path&gt; conn=&lt;connection id&gt;</c>, with <c>aborted=1</c> appended when the client had gone by the end.
/// Both offsets are milliseconds from the instant the first middleware saw the request. A response the pipeline had not started when
/// the request ended goes out as the pipeline returns (the SDK's 202 for a notification is one), so its <c>first_byte_ms</c> equals
/// <c>end_ms</c>. A field that was not seen is <c>-</c>: <c>first_byte_ms</c> and <c>status</c> for a request the client abandoned
/// before a response started, and <c>method</c> and <c>tool</c> for a request the pipeline refused before
/// the body was read, for a body with no <c>Content-Length</c> or one over <see cref="MaxPeekBytes"/>, or for a body that is not a
/// JSON-RPC message. The method and the tool name are the only two values taken from the body, cut to
/// <see cref="MaxTextLength"/> characters with anything outside letters, digits and <c>_ - . / :</c> replaced by <c>?</c>, so a client
/// cannot put a second line or an argument into the file.</para>
///
/// <para>A request that ended 400, 401, 403, 415 or 429 before it reached <see cref="PeekAsync"/> (a Host, address, token or media type
/// refusal) gets no line: a scanner can send tens of thousands of them a day and fill the day's file, blinding the log to the requests
/// that matter. It adds 1 to a counter for its status, and the writer appends <c># refused status=&lt;code&gt; n=&lt;count&gt;</c> for each
/// non-zero counter at most once a minute, on dispose, and before the UTC day rolls over so a count lands in the day it happened.</para>
///
/// <para>Lines are written off the request thread: a request queues its line on a bounded channel and one writer task appends them
/// in batches. A full queue drops the line and counts it (a <c>#</c> line says how many), never blocks the request. A day's file is held
/// to <see cref="MaxFileBytes"/>: past it the request lines are dropped and counted until the next UTC day, but a <c># refused</c> summary line is still
/// written, so the refused counts do not vanish once real traffic fills the file. The service log's daily sweep
/// (<see cref="DarlingFileLoggerProvider.SweepOldFiles(string)"/>) deletes these files with the same retention as the service log,
/// so the folder holds at most <see cref="DarlingFileLoggerProvider.RetentionDays"/> files of <see cref="MaxFileBytes"/> each.</para>
/// </summary>
internal sealed class McpRequestTimingLog : IAsyncDisposable
{
    internal const string FilePrefix = "darling-mcp-timing_";

    /// <summary>The name pattern the service log's sweep uses to find these files.</summary>
    internal const string FilePattern = FilePrefix + "*.log";

    internal const long MaxFileBytes = 4L * 1024 * 1024;

    internal const int QueueCapacity = 1024;

    /// <summary>The largest body read for its method and tool name. A tool call is a few hundred bytes; a larger one is not read.</summary>
    internal const int MaxPeekBytes = 64 * 1024;

    internal const int MaxTextLength = 64;

    /// <summary>How often the writer appends the refused-request counters.</summary>
    internal static readonly TimeSpan SummaryInterval = TimeSpan.FromMinutes(1);

    private const string ItemKey = "darling.mcp.request-timing";

    /// <summary>The statuses a request refused before the MCP step counts under instead of getting its own line (#10446).</summary>
    private static readonly int[] s_refusedStatuses = [400, 401, 403, 415, 429];

    private static readonly UTF8Encoding s_utf8 = new(encoderShouldEmitUTF8Identifier: false);

    private readonly long[] _refused = new long[s_refusedStatuses.Length];
    private string _summaryDay;
    private DateTime _lastSummaryUtc;
    private readonly Channel<McpTimingLine> _channel;
    private readonly string _directory;
    private readonly ILogger? _logger;
    private readonly Func<DateTime> _utcNow;
    private readonly long _maxFileBytes;
    private readonly Task _writer;
    private long _queueDropped;
    private long _queueDroppedTotal;
    private long _sizeDroppedTotal;
    private int _failureReported;
    private string? _fileDay;
    private string _filePath = string.Empty;
    private long _fileBytes;
    private bool _capNoted;

    /// <summary>Starts the writer. <paramref name="logDirectory"/> is the service's log folder, already prepared by
    /// <see cref="DarlingFileLoggerProvider.PrepareLogDirectory(string)"/>. No file is created until the first line is written.</summary>
    internal McpRequestTimingLog(
        string logDirectory, ILogger? logger, Func<DateTime>? utcNow = null, long maxFileBytes = MaxFileBytes, int queueCapacity = QueueCapacity)
    {
        _directory = logDirectory;
        _logger = logger;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _maxFileBytes = maxFileBytes;
        _lastSummaryUtc = _utcNow();
        _summaryDay = DayOf(_lastSummaryUtc);

        /* Wait, not DropWrite: with DropWrite TryWrite answers true for a line it threw away, so a drop could not be counted. TryWrite
           never waits, so a full queue returns false at once and the request goes on. */
        _channel = Channel.CreateBounded<McpTimingLine>(new BoundedChannelOptions(queueCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false,
        });
        _writer = Task.Run(WriteLoopAsync);
    }

    /// <summary>Lines dropped because the queue was full, since the log was built.</summary>
    internal long DroppedForQueue => Interlocked.Read(ref _queueDroppedTotal);

    /// <summary>Lines dropped because the day's file had reached its size cap, since the log was built.</summary>
    internal long DroppedForSize => Interlocked.Read(ref _sizeDroppedTotal);

    /// <summary>
    /// The outermost MCP middleware: stamps the request the moment the service first sees it, notes when its response starts, and queues
    /// its line when it ends, however it ends. A refused request (Host, address, token, media type) is timed too, since the status says why.
    /// </summary>
    internal async Task InvokeAsync(HttpContext context, RequestDelegate next)
    {
        var timestamp = Stopwatch.GetTimestamp();
        var timing = new McpRequestTiming(
            DateTime.UtcNow, timestamp, Clean(context.Connection.Id), Clean(context.Request.Path.Value));
        context.Items[ItemKey] = timing;

        /* #10446: OnStarting runs at the first flush of the response (Kestrel fires it just before the headers go to the output). The
           MCP SDK flushes eagerly before it dispatches the request on the protocol revisions that commit headers first, and writes
           its first event when the first message is ready on the ones that do not, so this is the instant the response starts on either. */
        context.Response.OnStarting(static state =>
        {
            ((McpRequestTiming)state).MarkFirstByte();
            return Task.CompletedTask;
        }, timing);

        try
        {
            await next(context);
        }
        catch
        {
            timing.Failed = true;
            throw;
        }
        finally
        {
            /* #10446: everything the line needs is copied here, on the request's own thread, because the writer formats it later. Kestrel
               fires OnStarting only after the outermost delegate returns, so a response nobody flushed (the SDK's 202 for a notification,
               a session close, a refusal) has not started yet at this point: it goes out as the pipeline returns, which is the end instant.
               A request the client abandoned first has no response to time, so it shows - for both the first byte and the status. */
            var ended = Stopwatch.GetTimestamp();
            var aborted = context.RequestAborted.IsCancellationRequested;
            var started = context.Response.HasStarted;
            var firstByte = Volatile.Read(ref timing.FirstByteTimestamp);
            if (firstByte < 0 && !started && !aborted)
            {
                firstByte = ended;
            }

            int? status = aborted && !started
                ? null
                : timing.Failed && !started ? StatusCodes.Status500InternalServerError : context.Response.StatusCode;

            if (timing.Reached || status is not { } refused || !CountRefused(refused))
            {
                Enqueue(new McpTimingLine(
                    timing.ArrivedUtc, timing.ArrivedTimestamp, firstByte, ended, status, aborted,
                    timing.Method, timing.Tool, timing.Route, timing.ConnectionId));
            }
        }
    }

    /// <summary>Counts a refused request under its status and answers true, or answers false for a status that keeps its own line.</summary>
    private bool CountRefused(int status)
    {
        var slot = Array.IndexOf(s_refusedStatuses, status);
        if (slot < 0)
        {
            return false;
        }

        Interlocked.Increment(ref _refused[slot]);
        return true;
    }

    /// <summary>
    /// Reads the request's MCP method and, for a tool call, the tool name. It sits just before the MCP endpoint, after every gate, so a
    /// request a gate refuses has its body left unread. The body is buffered in memory (so the endpoint reads it from the start) only when
    /// <c>Content-Length</c> names at most <see cref="MaxPeekBytes"/>. Only <c>method</c> and, under <c>tools/call</c>, <c>params.name</c>
    /// are taken from it.
    /// </summary>
    internal async Task PeekAsync(HttpContext context, RequestDelegate next)
    {
        context.Items.TryGetValue(ItemKey, out var item);
        var timing = item as McpRequestTiming;
        if (timing is not null)
        {
            timing.Reached = true;
        }

        if (timing is not null
            && HttpMethods.IsPost(context.Request.Method)
            && context.Request.ContentLength is { } length and > 0 and <= MaxPeekBytes)
        {
            var request = context.Request;
            request.EnableBuffering(MaxPeekBytes, MaxPeekBytes);
            var size = (int)length;
            var rented = ArrayPool<byte>.Shared.Rent(size);
            try
            {
                var read = 0;
                while (read < size)
                {
                    var count = await request.Body.ReadAsync(rented.AsMemory(read, size - read), context.RequestAborted);
                    if (count == 0)
                    {
                        break;
                    }

                    read += count;
                }

                request.Body.Position = 0;
                Scan(rented.AsSpan(0, read), out var method, out var tool);
                timing.Method = method;
                timing.Tool = string.Equals(method, "tools/call", StringComparison.Ordinal) ? tool : null;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }

        await next(context);
    }

    /// <summary>
    /// Finds the top-level <c>method</c> and the <c>name</c> inside the top-level <c>params</c> of a JSON-RPC message, reading no other
    /// value. A body that is not a JSON object, or is malformed, gives null for both. Both come back cleaned (see <see cref="Clean"/>).
    /// </summary>
    internal static void Scan(ReadOnlySpan<byte> json, out string? method, out string? tool)
    {
        method = null;
        tool = null;
        try
        {
            var reader = new Utf8JsonReader(json);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return;
            }

            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                if (reader.ValueTextEquals("method"u8))
                {
                    reader.Read();
                    if (reader.TokenType == JsonTokenType.String)
                    {
                        method = Clean(reader.GetString());
                    }
                    else
                    {
                        reader.Skip();
                    }
                }
                else if (reader.ValueTextEquals("params"u8))
                {
                    reader.Read();
                    if (reader.TokenType != JsonTokenType.StartObject)
                    {
                        reader.Skip();
                        continue;
                    }

                    while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
                    {
                        var isName = reader.ValueTextEquals("name"u8);
                        reader.Read();
                        if (isName && reader.TokenType == JsonTokenType.String)
                        {
                            tool = Clean(reader.GetString());
                        }
                        else
                        {
                            reader.Skip();
                        }
                    }
                }
                else
                {
                    reader.Read();
                    reader.Skip();
                }
            }
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            /* Not a JSON-RPC message, or a string that is not valid UTF-8 (GetString throws InvalidOperationException for it): the line
               shows no method and the request goes on to the endpoint, which refuses it as it always did (#10446). */
            method = null;
            tool = null;
        }
    }

    /// <summary>Text taken from a request, made safe for a one-line file: cut to <see cref="MaxTextLength"/>, anything but a letter, digit
    /// or <c>_ - . / :</c> replaced by <c>?</c>, and <c>-</c> for none.</summary>
    internal static string Clean(string? text)
    {
        if (string.IsNullOrEmpty(text))
        {
            return "-";
        }

        var length = Math.Min(text.Length, MaxTextLength);
        var chars = new char[length];
        for (var i = 0; i < length; i++)
        {
            var c = text[i];
            chars[i] = char.IsAsciiLetterOrDigit(c) || c is '_' or '-' or '.' or '/' or ':' ? c : '?';
        }

        return new string(chars);
    }

    /// <summary>One line for <paramref name="timing"/>, with no line break.</summary>
    internal static string Format(McpTimingLine timing)
    {
        var inv = CultureInfo.InvariantCulture;
        var firstByte = timing.FirstByteTimestamp < 0
            ? "-"
            : OffsetMs(timing.ArrivedTimestamp, timing.FirstByteTimestamp).ToString("0.0", inv);
        var line = new StringBuilder(160)
            .Append("arrived=").Append(timing.ArrivedUtc.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", inv))
            .Append(" first_byte_ms=").Append(firstByte)
            .Append(" end_ms=").Append(OffsetMs(timing.ArrivedTimestamp, timing.EndTimestamp).ToString("0.0", inv))
            .Append(" status=").Append(timing.Status?.ToString(inv) ?? "-")
            .Append(" method=").Append(timing.Method ?? "-")
            .Append(" tool=").Append(timing.Tool ?? "-")
            .Append(" route=").Append(timing.Route)
            .Append(" conn=").Append(timing.ConnectionId);
        if (timing.Aborted)
        {
            line.Append(" aborted=1");
        }

        return line.ToString();
    }

    private static double OffsetMs(long fromTimestamp, long toTimestamp) =>
        Math.Round(Stopwatch.GetElapsedTime(fromTimestamp, toTimestamp).TotalMilliseconds, 1, MidpointRounding.AwayFromZero);

    private void Enqueue(McpTimingLine timing)
    {
        if (!_channel.Writer.TryWrite(timing))
        {
            Interlocked.Increment(ref _queueDropped);
            Interlocked.Increment(ref _queueDroppedTotal);
        }
    }

    /// <summary>Stops taking lines, writes the ones queued, and ends the writer. A start that is stopping or being replaced calls this.</summary>
    public async ValueTask DisposeAsync()
    {
        _channel.Writer.TryComplete();
        try
        {
            await _writer;
        }
        catch
        {
            /* The writer reports its own failure once; a stop never throws for it. */
        }
    }

    private async Task WriteLoopAsync()
    {
        var reader = _channel.Reader;
        var text = new StringBuilder();
        while (true)
        {
            /* The wait ends at the next summary or the next UTC midnight, whichever is first, so the counters are written on time even
               while no line is queued, and a count lands in the day it happened. */
            bool more;
            using (var wake = new CancellationTokenSource(NextWake()))
            {
                try
                {
                    more = await reader.WaitToReadAsync(wake.Token);
                }
                catch (OperationCanceledException)
                {
                    WriteRefusedSummary(final: false);
                    continue;
                }
            }

            if (!more)
            {
                break;
            }

            WriteRefusedSummary(final: false);
            text.Clear();
            var lines = 0;
            while (reader.TryRead(out var timing))
            {
                text.Append(Format(timing)).Append('\n');
                lines++;
            }

            var dropped = Interlocked.Exchange(ref _queueDropped, 0);
            if (dropped > 0)
            {
                text.Append("# dropped=").Append(dropped.ToString(CultureInfo.InvariantCulture)).Append(" reason=queue_full\n");
            }

            if (lines > 0 || dropped > 0)
            {
                Append(text.ToString(), lines, DayOf(_utcNow()));
            }
        }

        WriteRefusedSummary(final: true);
    }

    private static string DayOf(DateTime utc) => utc.ToString("yyyyMMdd", CultureInfo.InvariantCulture);

    private TimeSpan NextWake()
    {
        var now = _utcNow();
        var untilSummary = SummaryInterval - (now - _lastSummaryUtc);
        var untilMidnight = now.Date.AddDays(1) - now;
        var wait = untilSummary < untilMidnight ? untilSummary : untilMidnight;
        return wait < TimeSpan.FromMilliseconds(1) ? TimeSpan.FromMilliseconds(1) : wait;
    }

    /// <summary>
    /// Appends the refused-request counters (#10446) and resets them. A counter taken after the UTC day changed went to the day before it,
    /// so a day that has just ended is written first, into its own file. Otherwise they are written once <see cref="SummaryInterval"/> has
    /// passed since the last write, or when <paramref name="final"/> says the writer is ending.
    /// </summary>
    private void WriteRefusedSummary(bool final)
    {
        var now = _utcNow();
        var day = DayOf(now);
        if (!string.Equals(day, _summaryDay, StringComparison.Ordinal))
        {
            AppendRefused(_summaryDay);
            _summaryDay = day;
            _lastSummaryUtc = now;
        }

        if (final || now - _lastSummaryUtc >= SummaryInterval)
        {
            AppendRefused(day);
            _lastSummaryUtc = now;
        }
    }

    private void AppendRefused(string day)
    {
        StringBuilder? text = null;
        for (var i = 0; i < _refused.Length; i++)
        {
            var count = Interlocked.Exchange(ref _refused[i], 0);
            if (count > 0)
            {
                (text ??= new StringBuilder()).Append("# refused status=").Append(s_refusedStatuses[i].ToString(CultureInfo.InvariantCulture))
                    .Append(" n=").Append(count.ToString(CultureInfo.InvariantCulture)).Append('\n');
            }
        }

        if (text is not null)
        {
            Append(text.ToString(), 0, day);
        }
    }

    private void Append(string text, int lines, string day)
    {
        try
        {
            if (!string.Equals(day, _fileDay, StringComparison.Ordinal))
            {
                _fileDay = day;
                _filePath = Path.Combine(_directory, FilePrefix + day + ".log");
                _fileBytes = File.Exists(_filePath) ? new FileInfo(_filePath).Length : 0;
                _capNoted = false;
            }

            var size = s_utf8.GetByteCount(text);

            /* A refused summary (lines == 0) is written past the cap (#10446): without it the counts vanish for the rest of the day once
               request lines fill the file. It is bounded: at most one line per refused status (5) per SummaryInterval (a minute), plus the
               day-end and dispose flushes, so about 7,200 short lines a day. */
            if (lines > 0 && _fileBytes + size > _maxFileBytes)
            {
                Interlocked.Add(ref _sizeDroppedTotal, lines);
                if (!_capNoted)
                {
                    _capNoted = true;
                    var note = "# stopped: this file reached its size cap; lines are dropped until the next UTC day\n";
                    File.AppendAllText(_filePath, note, s_utf8);
                    _fileBytes += s_utf8.GetByteCount(note);
                }

                return;
            }

            File.AppendAllText(_filePath, text, s_utf8);
            _fileBytes += size;
        }
        catch (Exception ex)
        {
            /* A full disk or a locked file loses this batch and never reaches a request. One warning, so a file that fails every batch does
               not fill the service log. */
            if (Interlocked.Exchange(ref _failureReported, 1) == 0)
            {
                _logger?.LogWarning(ex, "The MCP request timing log could not write {File}: {Message}", _filePath, ex.Message);
            }
        }
    }
}
