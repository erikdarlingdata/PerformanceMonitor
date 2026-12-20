/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The Custom Views parameters of <c>compare_pg_plans</c> (#12275). The Service's own file for the tool holds its handler and
/// catalog entry, which declares the same list.</summary>
internal sealed class ComparePgPlansReadParams : IReadParamsRegistration
{
    public string Read => "compare_pg_plans";

    public IReadOnlyList<ReadPanelParam> Params { get; } = new ReadPanelParam[]
    {
        new("server", false), new("query_id", false), new("plan_hash_a", false), new("plan_hash_b", false),
    };
}
