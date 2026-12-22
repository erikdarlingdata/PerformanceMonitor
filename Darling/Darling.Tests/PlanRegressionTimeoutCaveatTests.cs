/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5448: the daily-totals read must not turn a PLAN_REGRESSION timeout into silence. The path a timeout takes is
/// <c>ReportCollectionFailure</c> to <c>AnalysisContext.CollectionFailures</c> (family <c>plan_regression</c>, outcome
/// <c>timeout</c>), then the service's caveat store (<c>collect.analysis_collection_caveats</c>, read by
/// <c>get_collection_health</c>'s <c>stored_caveats</c> and the viewer's grid) and the live tools' own
/// <c>collection_caveats</c> block. This holds the far end of that path for this family without a store (the
/// catch's reporting is run by <c>PlanRegressionBuiltDaysFallbackLiveTests</c>): a timeout recorded under the fact's method
/// name describes and serializes as <c>plan_regression (timeout)</c> and maps to the stored reason <c>timeout</c>.
/// </summary>
public sealed class PlanRegressionTimeoutCaveatTests
{
    [Fact]
    public void ATimeoutRecordedForThePlanRegressionFact_DescribesAndSerializesAsATimeoutOfThatFamily()
    {
        var timeout = new NpgsqlException("Exception while reading from stream", new TimeoutException());
        var context = new AnalysisContext { ServerId = 1, ServerName = "s" };

        context.RecordCollectionFailure(
            CollectionFailure.FamilyOf("CollectPlanRegressionFactsAsync"), "CollectPlanRegressionFactsAsync",
            PgFactCollector.ClassifyOutcome(timeout), timeout);

        var failure = Assert.Single(context.CollectionFailures);
        Assert.Equal("plan_regression", failure.Family);
        Assert.Equal(CollectionFailureOutcome.Timeout, failure.Outcome);

        var state = CollectionCaveatState.From(context);
        Assert.Contains("plan_regression (timeout)", state.Describe(), StringComparison.Ordinal);

        var payload = JsonSerializer.SerializeToElement(
            state.Attach(new { facts = 0 }, new JsonSerializerOptions()));
        var entry = payload.GetProperty("collection_caveats").GetProperty("entries").EnumerateArray().Single();
        Assert.Equal("plan_regression", entry.GetProperty("family").GetString());
        Assert.Equal("timeout", entry.GetProperty("outcome").GetString());

        /* What the pass hands the caveat store, the reason the stored caveat (and get_collection_health) shows. */
        Assert.Equal("timeout", CollectionFailure.Label(failure.Outcome));
    }
}
