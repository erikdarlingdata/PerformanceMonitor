/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13879: a pass that could not read more than half of its fact families ends no stored finding. Its own findings are in the answer
/// and not in the store, where they would replace the batch before it.
/// </summary>
[Collection("live-postgres")]
public sealed class MostlyUnreadPassLiveTests
{
    private const string StandingKey = "FILE_GROWTH";
    private const string FiredKey = "BLOCKING_EVENTS";

    /// <summary>Four families over a window watched to its end, of which some could not be read. One family fires when asked.</summary>
    private sealed class PartlyReadCollector(int unread, bool fires) : IFactCollector
    {
        public Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
        {
            var windowMs = (context.TimeRangeEnd - context.TimeRangeStart).TotalMilliseconds;
            context.CollectionFamilyCount = 4;
            context.Coverage = new WindowCoverage { NominalMs = windowMs, ObservedMs = windowMs, SampleCount = 17, LastSampleTime = context.TimeRangeEnd };
            for (var family = 0; family < unread; family++)
            {
                /* Two failed reads of one family are one family. */
                context.CollectionFailures.Add(new CollectionFailure("unread_" + family, "first", CollectionFailureOutcome.Error, "PostgresException"));
                context.CollectionFailures.Add(new CollectionFailure("unread_" + family, "second", CollectionFailureOutcome.Error, "PostgresException"));
            }

            return Task.FromResult(fires ? new List<Fact> { new() { Source = "blocking", Key = FiredKey, Value = 60 } } : []);
        }
    }

    private static DarlingAnalysisService ServiceOver(Npgsql.NpgsqlDataSource postgres, int unread, bool fires) =>
        new DarlingAnalysisService(postgres, sqlServerCollectorWrapper: _ => new PartlyReadCollector(unread, fires), sqlServerDetectorWrapper: _ => new NoAnomalies())
            .WithNoStageBudgets();

    [Theory]
    [InlineData(3, StandingKey, false)]
    [InlineData(2, FiredKey, true)]
    public async Task AFindingOfAMostlyUnreadPass_IsAnswered_AndLeavesTheStoredBatch(int unread, string storedKey, bool persisted)
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var store = new PgFindingStore(postgres);
            var context = new AnalysisContext
            {
                ServerId = TimeBudgetStore.SqlServerId,
                ServerName = TimeBudgetStore.SqlServerName,
                TimeRangeStart = DateTime.UtcNow.AddHours(-5),
                TimeRangeEnd = DateTime.UtcNow.AddHours(-1),
            };
            var standing = await store.FilterMutedFindingsAsync(
                [new AnalysisStory { Severity = 1.0, Confidence = 1.0, Category = "config", StoryPath = StandingKey, StoryPathHash = "d13879", StoryText = "", RootFactKey = StandingKey }],
                context);
            standing[0].AnalysisTime = DateTime.UtcNow.AddHours(-1);
            await store.InsertFindingsAsync(standing, context);

            var reply = await DarlingMcpTools.AnalyzeServer(ServiceOver(postgres, unread, fires: true), postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);

            using var doc = JsonDocument.Parse(reply);
            Assert.Contains(FiredKey, doc.RootElement.GetProperty("findings").GetRawText());
            Assert.Equal(unread, doc.RootElement.GetProperty("collection_caveats").GetProperty("families_failed").GetInt32());
            Assert.Equal(persisted, doc.RootElement.GetProperty("persisted").GetBoolean());
            Assert.Equal([storedKey], (await store.ReadLatestFindingsAsync(TimeBudgetStore.SqlServerId, ct)).Select(f => f.RootFactKey));
        });
    }

    [Theory]
    [InlineData(3, false)]
    [InlineData(2, true)]
    public async Task AMostlyUnreadPassWithoutAFinding_IsNotAQuietPass(int unread, bool quiet)
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var service = ServiceOver(postgres, unread, fires: false);

            Assert.Empty(await service.AnalyzeAsync(TimeBudgetStore.SqlServerId, TimeBudgetStore.SqlServerName, hoursBack: 4, cancellationToken: ct));

            Assert.Null(service.EndedEarlyAs);
            Assert.Equal(quiet, service.LastQuietPassUtc is not null);
        });
    }
}
