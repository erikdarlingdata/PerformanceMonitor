/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11994: a pass that faults returns no finding, and analyze_server must not read that as the all-clear. The fault here is an
/// opening read (the engine resolution) that fails because the service's own store connection is gone, while the tool's
/// server lookup still reads a live one. A pass over a window that was observed and fired nothing still answers empty.
/// </summary>
[Collection("live-postgres")]
public sealed class AnalyzeServerFaultedPassLiveTests
{
    /// <summary>Stands in for the SQL Server fact collector over an observed window where nothing fires: no fact at all.</summary>
    private sealed class NoFacts : IFactCollector
    {
        public Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
        {
            var windowMs = (context.TimeRangeEnd - context.TimeRangeStart).TotalMilliseconds;
            context.CollectionFamilyCount = 1;
            context.Coverage = new WindowCoverage { NominalMs = windowMs, ObservedMs = windowMs, SampleCount = 4 };
            return Task.FromResult(new List<Fact>());
        }
    }

    private static DarlingAnalysisService ServiceOver(NpgsqlDataSource source) =>
        new DarlingAnalysisService(source, sqlServerCollectorWrapper: _ => new NoFacts(), sqlServerDetectorWrapper: _ => new NoAnomalies())
            .WithNoStageBudgets();

    [Fact]
    public async Task AFaultedOpeningRead_AnswersAnError_NotTheAllClear()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            /* A data source that has been disposed: the pass's engine resolution cannot open a connection and throws. */
            var gone = NpgsqlDataSource.Create(postgres.ConnectionString);
            await gone.DisposeAsync();
            var service = ServiceOver(gone);

            var reply = await DarlingMcpTools.AnalyzeServer(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);

            Assert.Equal(AnalysisAbandonKind.None, service.EndedEarlyAs);
            using var doc = JsonDocument.Parse(reply);
            Assert.Equal("error", doc.RootElement.GetProperty("status").GetString());
            var message = doc.RootElement.GetProperty("message").GetString()!;
            Assert.Contains("failed part way", message);
            Assert.Contains("does not mean the server is healthy", message);
            Assert.DoesNotContain("within normal ranges", message);
        });
    }

    [Fact]
    public async Task APassOverAnObservedWindowThatFiredNothing_StillAnswersEmpty()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var service = ServiceOver(postgres);

            var reply = await DarlingMcpTools.AnalyzeServer(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);

            Assert.Null(service.EndedEarlyAs);
            using var doc = JsonDocument.Parse(reply);
            Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
        });
    }
}
