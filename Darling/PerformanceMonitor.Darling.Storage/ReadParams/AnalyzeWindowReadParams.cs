/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The Custom Views parameters of <c>analyze_window</c> (#10353). The Service's own file holds its handler and catalog entry.</summary>
internal sealed class AnalyzeWindowReadParams : IReadParamsRegistration
{
    public string Read => "analyze_window";

    public IReadOnlyList<ReadPanelParam> Params { get; } = new ReadPanelParam[]
    {
        new("area", true),
        new("start_utc", true),
        new("end_utc", true),
        new("server", false),
        new("session_id", false),
        new("focus", false),
        new("bucket_minutes", false),
        new("top", false),
    };
}
