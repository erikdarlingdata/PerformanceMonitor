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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10534: the resize section of <c>get_headroom_projection</c>. The live CPU projection and its request, with the query hours
/// <see cref="DarlingPerfCastResizeReader.ReadAsync"/> reads over the projection's window, go through
/// <see cref="DarlingMcpHeadroomResize.BuildRequest"/> (which places each hour on the projection request's CPU count readings, not the
/// read's) to the pure <see cref="ResizeEngine"/>: what the newest CPU count change in the
/// lookback bought, else the capacity gap in cores, a best case. Capacity only, never cost. A quiet projection still gets the section:
/// nothing the adapter reads is removed by a quiet answer.
/// </summary>
internal static class DarlingMcpHeadroomResizeSection
{
    /// <summary>A PostgreSQL target: no SQL Server query CPU is collected, and the engine is not called.</summary>
    internal const string StateNotCollected = "not_collected";

    /// <summary>The resize read threw or ran past its own deadline. The rest of the answer is complete.</summary>
    internal const string StateFailed = "failed";

    /// <summary>The resize read's own deadline in seconds, one bound over every statement the section runs, as the ceilings section's.</summary>
    internal const int ReadSeconds = DarlingMcpHeadroomCeilings.ReadSeconds;

    /// <summary>The most the resize section takes in the reply, in bytes. Two sides or a gap, with the engine's sentence, fit in it, and only
    /// the older CPU count changes grow with the history, so while the section would pass it, older_changes lists one fewer (the oldest)
    /// and the sentence names their count only.</summary>
    internal const int SectionBytes = 4 * 1024;

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", Inv) : null;

    /// <summary>The section as the reply carries it, the engine's answer it was fitted from (null on a state the engine did not answer),
    /// and the multiplier the gap was asked at (null on a measured resize), so the reply can cut it again.</summary>
    internal sealed record ResizeSection(object Node, ResizeResult? Result, double? GapAskedAt);

    /// <summary>Test seam (#11048): runs on a SQL Server target before the query hours read, on the section's own deadline token. Unset in
    /// production.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeQueryHoursRead = new();

    /// <summary>
    /// The section for one live projection. A PostgreSQL target answers <see cref="StateNotCollected"/>, a read that throws or runs past
    /// <paramref name="commandTimeoutSeconds"/> (one deadline over all of the section's statements) answers <see cref="StateFailed"/>, and
    /// only the caller's own cancellation propagates. <paramref name="projectionRequest"/> is the request <paramref name="projection"/> was
    /// run on, the read covers its lookback ending at <paramref name="windowEnd"/>. <paramref name="guardrailTripped"/> is the #10531
    /// guardrail's verdict, which makes the CPU answer low confidence, so it makes the section's low confidence too.
    /// <paramref name="knownEngineKind"/> is the kind the limits read found (#11048), null to read it here.
    /// </summary>
    internal static async Task<ResizeSection> ReadSectionAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays,
        CpuProjectionRequest projectionRequest, CpuProjection projection, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken,
        bool guardrailTripped = false, EngineKindRead? knownEngineKind = null)
    {
        ArgumentNullException.ThrowIfNull(projectionRequest);
        ArgumentNullException.ThrowIfNull(projection);
        var step = await ReadStepAsync(postgres, serverId, serverName, windowEnd, lookbackDays, commandTimeoutSeconds, logger, cancellationToken, knownEngineKind);
        return Complete(step, projectionRequest, projection, commandTimeoutSeconds, serverId, logger, guardrailTripped);
    }

    /// <summary>#11404: the first half of <see cref="ReadSectionAsync"/>, the store read, which needs no projection. Its answer is the
    /// section itself when the engine has no query hours to read or the read failed (<see cref="ResizeStep.Answered"/>), else the read
    /// <see cref="Complete"/> builds the section from once the projection and the guardrail are in.</summary>
    internal sealed record ResizeStep(ResizeSection? Answered, PerfCastResizeRead? Read);

    /// <summary>
    /// The store read of <see cref="ReadSectionAsync"/>, with its own deadline of <paramref name="commandTimeoutSeconds"/> over all of its
    /// statements. A PostgreSQL target answers <see cref="StateNotCollected"/>, a read that throws or runs past the deadline answers
    /// <see cref="StateFailed"/>, and only the caller's own cancellation propagates.
    /// </summary>
    internal static async Task<ResizeStep> ReadStepAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays, int commandTimeoutSeconds,
        ILogger? logger, CancellationToken cancellationToken, EngineKindRead? knownEngineKind = null)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(commandTimeoutSeconds));
        var token = deadline.Token;
        try
        {
            /* #11067: every store read here is waited for only until the section's deadline, even on an open the store has not answered.
               #11048: the engine kind the limits read found is taken as it is, and read here only when that read did not reach it. */
            var engineKind = knownEngineKind is { } known
                ? known.Kind
                : await StoreReadDeadline.WithinAsync<string?>(async t =>
                {
                    await using var command = postgres.CreateCommand(DarlingSqlLimitsReader.EngineKindSql);
                    command.CommandTimeout = commandTimeoutSeconds;
                    command.Parameters.AddWithValue(serverId);
                    var value = await command.ExecuteScalarAsync(t);
                    return value is null or DBNull ? null : (string)value;
                }, token);

            if (TestOnlyBeforeQueryHoursRead.Value is { } hook)
            {
                await hook(token);
            }

            if (MonitoredEngineKind.IsPostgres(engineKind))
            {
                return new(new ResizeSection(Status(StateNotCollected,
                    $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which collects no SQL Server query CPU or executions, so no resize is measured. This is a permanent engine gap, not a collection outage."), null, null), null);
            }

            /* The query hours only: the adapter places each hour on the projection request's CPU count readings, so the section runs no
               count read of its own, and no slow count read can fail it. */
            var read = await StoreReadDeadline.WithinAsync(t => DarlingPerfCastResizeReader.ReadQueryHoursAsync(
                postgres, serverId, DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc), TimeSpan.FromDays(lookbackDays), TimeSpan.FromSeconds(commandTimeoutSeconds), t), token);
            return new(null, read);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return new(Failed(ex, serverId, commandTimeoutSeconds, logger), null);
        }
    }

    /// <summary>The second half of <see cref="ReadSectionAsync"/>: <paramref name="step"/>'s answer, or the section built from its read
    /// (pure, so a failure here is an engine fault, answered <see cref="StateFailed"/> as a failed read is).</summary>
    internal static ResizeSection Complete(
        ResizeStep step, CpuProjectionRequest projectionRequest, CpuProjection projection, int commandTimeoutSeconds, int serverId, ILogger? logger,
        bool guardrailTripped = false)
    {
        ArgumentNullException.ThrowIfNull(step);
        ArgumentNullException.ThrowIfNull(projectionRequest);
        ArgumentNullException.ThrowIfNull(projection);
        if (step.Answered is { } answered)
        {
            return answered;
        }

        try
        {
            return Build(projectionRequest, projection, step.Read!, guardrailTripped: guardrailTripped);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return Failed(ex, serverId, commandTimeoutSeconds, logger);
        }
    }

    private static ResizeSection Failed(Exception ex, int serverId, int commandTimeoutSeconds, ILogger? logger)
    {
        logger?.LogWarning(ex, "get_headroom_projection: the resize read for server {ServerId} failed; the answer goes without its resize section.", serverId);
        var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
        return new(Status(StateFailed, timedOut
            ? string.Create(Inv, $"The resize read timed out after {commandTimeoutSeconds} s, so no resize or cores gap is given. The CPU answer is complete.")
            : $"The resize read failed ({ex.GetType().Name}), so no resize or cores gap is given. The CPU answer is complete."), null, null);
    }

    /// <summary>The section from the live projection, its request and the resize read, pure, cut to <paramref name="maxBytes"/>. A tripped
    /// guardrail makes the engine's answer low confidence, as it makes the CPU answer's. <c>gap_asked_at_multiplier</c> is the multiplier
    /// the request asked, and <c>gap.queries_multiplier</c> the one the gap was sized at, lower when the projection stopped at the highest
    /// load the server has shown.</summary>
    internal static ResizeSection Build(
        CpuProjectionRequest projectionRequest, CpuProjection projection, PerfCastResizeRead read, int maxBytes = SectionBytes, bool guardrailTripped = false)
    {
        var request = DarlingMcpHeadroomResize.BuildRequest(projectionRequest, projection, read);
        if (guardrailTripped)
        {
            request = request with { ProjectionLowConfidence = true };
        }

        var result = ResizeEngine.Compute(request);
        double? askedAt = result.Resize is null
            ? double.IsFinite(projectionRequest.QueriesMultiplier) ? projectionRequest.QueriesMultiplier : 1.0
            : null;
        return new(Fitted(result, askedAt, maxBytes), result, askedAt);
    }

    /// <summary>A section the engine did not answer, in <see cref="Node"/>'s shape: nothing measured or sized.</summary>
    private static object Status(string state, string sentence) => new
    {
        state,
        sentence,
        low_confidence = false,
        gap_asked_at_multiplier = (double?)null,
        resize = (object?)null,
        gap = (object?)null,
        today_gap = (object?)null,
        counted_hours = (int?)null,
        hours_left_out = (object?)null,
    };

    /// <summary><paramref name="result"/>'s node cut to <paramref name="maxBytes"/>: while it passes them, older_changes lists one fewer, the
    /// oldest first, down to none, and once any is left off the sentence names their count only and older_changes_note counts the ones the
    /// cut left off. When no count fits, the smallest node is kept: the note can take more bytes than the few changes it replaces, so a
    /// cut never grows the node. <paramref name="gapAskedAt"/> is the multiplier the gap was asked at, null on a measured resize.</summary>
    internal static object Fitted(ResizeResult result, double? gapAskedAt, int maxBytes)
    {
        ArgumentNullException.ThrowIfNull(result);
        int shown = result.Resize?.OlderChanges.Count ?? 0;
        var node = Node(result, gapAskedAt, shown);
        int bytes = Bytes(node);
        var smallest = node;
        int smallestBytes = bytes;
        while (shown > 0 && bytes > maxBytes)
        {
            shown--;
            node = Node(result, gapAskedAt, shown);
            bytes = Bytes(node);
            if (bytes < smallestBytes)
            {
                (smallest, smallestBytes) = (node, bytes);
            }
        }

        return bytes <= maxBytes ? node : smallest;
    }

    private static int Bytes(object node) => JsonSerializer.SerializeToUtf8Bytes(node, McpHelpers.JsonOptions).Length;

    /// <summary>The engine's answer with the newest <paramref name="olderShown"/> older CPU count changes listed.</summary>
    private static object Node(ResizeResult result, double? gapAskedAt, int olderShown)
    {
        var older = result.Resize?.OlderChanges ?? Array.Empty<CpuCountChange>();
        int leftOff = older.Count - olderShown;
        return new
        {
            state = result.State,
            sentence = leftOff > 0 ? WithoutOlderList(result.Sentence, older) : result.Sentence,
            low_confidence = result.LowConfidence,
            gap_asked_at_multiplier = gapAskedAt,
            resize = result.Resize is not { } r ? null : new
            {
                changed_at_utc = Format(r.ChangedAtUtc),
                before = SideNode(r.Before),
                after = SideNode(r.After),
                older_changes = older.Skip(leftOff).Select(c => new { changed_at_utc = Format(c.ChangedAtUtc), from = c.From, to = c.To }).ToList(),
                older_changes_left_off = leftOff,
                older_changes_note = leftOff <= 0 ? null
                    : olderShown == 0
                        ? string.Create(Inv, $"The reply budget listed none of the {older.Count} older CPU count change{(older.Count == 1 ? "" : "s")}, so older_changes_left_off counts {leftOff} left off the list.")
                        : string.Create(Inv, $"The reply budget listed the newest {olderShown} of the {older.Count} older CPU count changes, so older_changes_left_off counts {leftOff} left off the list."),
            },
            gap = GapNode(result.Gap),
            today_gap = GapNode(result.TodayGap),
            counted_hours = (int?)result.CountedHours,
            hours_left_out = (object?)new
            {
                total = result.HoursLeftOut.Total,
                cpu_not_counted = result.HoursLeftOut.CpuNotCounted,
                no_cpu_count = result.HoursLeftOut.NoCpuCount,
                cpu_count_change = result.HoursLeftOut.CpuCountChange,
                query_crosses_change = result.HoursLeftOut.QueryCrossesChange,
            },
        };
    }

    /// <summary>One side of a CPU count change, its window and load beside every figure: CPU percent is of the side's own box.</summary>
    private static object SideNode(ResizeSide s) => new
    {
        cpu_count = s.CpuCount,
        window_start_utc = Format(s.FirstHourUtc),
        window_end_utc = Format(s.LastHourUtc.AddHours(1)),
        hours = s.Hours,
        executions_per_hour = s.ExecutionsPerHour,
        sqlserver_cpu_p95_percent_of_box = s.P95Percent,
        sqlserver_cpu_mean_percent_of_box = s.MeanPercent,
        query_cpu_seconds_per_hour = s.QueryCpuSecondsPerHour,
        cpu_ms_per_execution = s.CpuMsPerExecution,
        query_hours = s.QueryHours,
        query_collected_minutes = Math.Round(s.QueryMinutes, 2),
        query_cpu_only_hours = s.QueryCpuOnlyHours,
        query_cpu_only_seconds_per_hour = s.QueryCpuOnlySecondsPerHour,
        executions_only_hours = s.ExecutionsOnlyHours,
        executions_only_per_hour = s.ExecutionsOnlyPerHour,
    };

    /// <summary>A sized gap, a best case: CPU rarely scales linearly with cores.</summary>
    private static object? GapNode(CoresGap? gap) => gap is null ? null : new
    {
        queries_multiplier = gap.QueriesMultiplier,
        today_cpu_count = gap.TodayCpuCount,
        projected_peak_percent = gap.ProjectedPeakPercent,
        cores_needed = gap.CoresNeeded,
        gap_cores = gap.GapCores,
        best_case = true,
    };

    /// <summary>The engine's sentence with its list of older CPU count changes replaced by their count, for a node that lists fewer. The
    /// clause is rebuilt from the same changes in the engine's words, so a sentence that does not hold it is kept whole.</summary>
    private static string WithoutOlderList(string sentence, IReadOnlyList<CpuCountChange> older)
    {
        string counts = string.Join(", ", older.Select(c => string.Create(Inv, $"{c.From} to {c.To} by {c.ChangedAtUtc:MM-dd HH:mm} UTC")));
        string plural = older.Count == 1 ? "" : "s";
        string verb = older.Count == 1 ? "is" : "are";
        string listed = string.Create(Inv, $" {older.Count} older CPU count change{plural} ({counts}) {verb} not compared: only the newest is.");
        string bare = string.Create(Inv, $" {older.Count} older CPU count change{plural} {verb} not compared: only the newest is.");
        return sentence.Replace(listed, bare, StringComparison.Ordinal);
    }
}
