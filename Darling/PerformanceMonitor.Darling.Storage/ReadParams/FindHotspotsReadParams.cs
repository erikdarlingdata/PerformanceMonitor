/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The Custom Views parameters of <c>find_hotspots</c> (#10353). The Service's own file holds its handler and catalog entry.</summary>
internal sealed class FindHotspotsReadParams : IReadParamsRegistration
{
    public string Read => "find_hotspots";

    public IReadOnlyList<ReadPanelParam> Params { get; } = new ReadPanelParam[]
    {
        new("area", true),
        new("server", false),
        new("hours", false),
        new("as_of", false),
        new("bucket_minutes", false),
        new("top", false),
        new("focus", false),
        new("pad_minutes", false),
        new("data_pressure_free_pct", false),
        new("log_pressure_free_pct", false),
        new("auto_analyze_single", false),
    };
}
