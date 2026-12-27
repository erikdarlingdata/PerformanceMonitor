/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13660: on the PostgreSQL tabs a failed read that only explains the rows is logged, and the note says that part is not known.</summary>
public sealed class ViewerPostgresUnreadNotesTests
{
    private const string UnreachableStore = "Host=127.0.0.1;Port=1;Username=nobody;Database=nothing;Timeout=3;Pooling=false";

    [Fact]
    public async Task AFailedExplainingRead_IsLogged_AndItsNoteSaysNotKnown()
    {
        await using var viewer = new ViewerDataService(UnreachableStore);
        var end = DateTime.UtcNow;
        var start = end.AddHours(-1);
        var warned = new List<string>();
        void Warn(string source, string message) => warned.Add(message);

        var coverage = await ViewerServerTab.ExplainOrAsync<DarlingPgSchemaChangesReader.PgSchemaCoverage?>(
            viewer.GetPgSchemaChangesCoverageAsync(1, start, end)!, null, "coverage", Warn);
        var counts = await ViewerServerTab.ExplainOrAsync<DarlingPgBlockingReader.PgBlockingCaptureCounts?>(
            viewer.GetPgBlockingCaptureCountsAsync(1, start, end)!, null, "counts", Warn);
        var evictions = await ViewerServerTab.ExplainOrAsync<DarlingPgStatementReader.PgEvictionInfo?>(
            viewer.GetPgStatementEvictionsAsync(1, start, end)!, null, "evictions", Warn);

        Assert.Equal(3, warned.Count);
        Assert.Contains("not known", ViewerServerTab.SchemaChangesEmptyText(coverage, "srv").Text, StringComparison.Ordinal);
        Assert.Contains("not known", ViewerServerTab.BlockingCapturesNote(counts, gridsEmpty: true), StringComparison.Ordinal);
        Assert.Contains("unknown", ViewerServerTab.EvictionNote(evictions), StringComparison.Ordinal);
        Assert.NotEqual(PgDisplay.FunctionsEmptyNote(null), PgDisplay.FunctionsSettingUnreadNote);
    }
}
