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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>What the CPU part of Database Resources leaves out (#13381): one short line, and the whole text for its tooltip.</summary>
public sealed record DatabaseResourcesNote(string Text, string Detail)
{
    public static DatabaseResourcesNote From(DarlingFinOpsDatabaseResourcesReader.CpuEdges edges, TimeDisplayMode mode, ServerClock clock)
    {
        ArgumentNullException.ThrowIfNull(edges);
        string At(DateTime utc)
        {
            var naive = DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);
            return ViewerTimeHelper.ConvertToDisplay(naive, mode, clock).ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture)
                + " " + ViewerTimeHelper.GetTimezoneLabel(mode, clock, naive);
        }

        var grain = edges.Daily ? "daily" : "hourly";
        var start = edges.StartDroppedFromUtc is null ? null : $"start at {At(edges.ServedStartUtc)}";
        var end = edges.MaterializedToUtc is DateTime to ? $"end at {At(to)}" : null;
        var parts = new List<string>();
        if (start is not null || end is not null)
        {
            parts.Add("CPU, reads and writes " + (start is null ? end : end is null ? start : start + " and " + end) + ".");
        }

        if (edges.EndUnknown)
        {
            parts.Add("The newest hours of CPU, reads and writes can be missing.");
        }

        var text = string.Join(" ", parts);

        var detail = new List<string>();
        if (edges.StartDroppedFromUtc is DateTime from)
        {
            detail.Add($"CPU, reads, writes and executions from {At(from)} to {At(edges.ServedStartUtc)} are not included.");
        }

        if (edges.MaterializedToUtc is DateTime built)
        {
            detail.Add($"They come from the {grain} summary, which is built only to {At(built)}. Pick a shorter range to include the newest data.");
        }

        if (edges.EndUnknown)
        {
            detail.Add(edges.MaterializedToUtc is null
                ? $"How far the {grain} summary is built is not known, so the newest hours can be missing."
                : "For part of the figures it is not known how far the summary is built, so more of the newest hours can be missing.");
        }

        detail.Add("The I/O columns run up to now.");
        return new DatabaseResourcesNote(text, string.Join(" ", detail));
    }
}
