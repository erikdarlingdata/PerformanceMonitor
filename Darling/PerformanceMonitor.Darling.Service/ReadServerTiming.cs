/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #11848: the spans of one <c>/api/read/*</c> request, written to the browser as a <c>Server-Timing</c> header so the
/// network panel (and the page's own timing code) can split "the service was slow" from "the wire was slow". The endpoint
/// already measures each span for its latency samples; none of them reached the browser.
/// <para>Metrics, in the order written: <c>admit</c> (the wait for a read slot, present only when the read went through
/// admission), <c>cache</c> (the read-result cache check, <c>desc="hit"</c> or <c>desc="miss"</c>, present only when the
/// route is cacheable), <c>store</c> (the read itself, after admission, present only when this request ran it: a cache hit
/// or a joined read did not), <c>sweep</c> (the statement filter's pass over the body) and <c>total</c> (the whole request,
/// to the moment the response starts). Each is <c>name;dur=&lt;milliseconds, one decimal&gt;</c>. The header carries
/// durations and the hit or miss word and nothing else: no SQL, server name, route or argument.</para>
/// </summary>
internal sealed class ReadServerTiming
{
    private readonly long _startedAt = Stopwatch.GetTimestamp();
    private double? _admitMs;
    private double? _cacheMs;
    private bool _cacheHit;
    private double? _storeMs;
    private double? _sweepMs;

    /// <summary>Starts timing a request and writes the header when <paramref name="response"/> is about to start.</summary>
    public static ReadServerTiming Attach(HttpResponse response)
    {
        var timings = new ReadServerTiming();
        response.OnStarting(static state =>
        {
            var (target, owner) = ((HttpResponse, ReadServerTiming))state;
            target.Headers["Server-Timing"] = owner.Format();
            return Task.CompletedTask;
        }, (response, timings));
        return timings;
    }

    /// <summary>Starts a span. Pass the result to <see cref="Since"/> when it ends.</summary>
    public static long Begin() => Stopwatch.GetTimestamp();

    /// <summary>Milliseconds since <paramref name="start"/> (a <see cref="Begin"/> value).</summary>
    public static double Since(long start) => Stopwatch.GetElapsedTime(start).TotalMilliseconds;

    public void NoteAdmit(double ms) => _admitMs = ms;

    public void NoteCache(double ms, bool hit)
    {
        _cacheMs = ms;
        _cacheHit = hit;
    }

    public void NoteStore(double ms) => _storeMs = ms;

    public void NoteSweep(double ms) => _sweepMs = (_sweepMs ?? 0) + ms;

    /// <summary>The header value, with <c>total</c> read now.</summary>
    public string Format()
    {
        var sb = new StringBuilder();
        Append(sb, "admit", null, _admitMs);
        Append(sb, "cache", _cacheMs is null ? null : _cacheHit ? "hit" : "miss", _cacheMs);
        Append(sb, "store", null, _storeMs);
        Append(sb, "sweep", null, _sweepMs);
        Append(sb, "total", null, Since(_startedAt));
        return sb.ToString();
    }

    private static void Append(StringBuilder sb, string name, string? desc, double? ms)
    {
        if (ms is not { } value)
        {
            return;
        }

        if (sb.Length > 0)
        {
            sb.Append(", ");
        }

        sb.Append(name);
        if (desc is not null)
        {
            sb.Append(";desc=\"").Append(desc).Append('"');
        }

        sb.Append(";dur=").Append(value.ToString("0.0", CultureInfo.InvariantCulture));
    }
}
