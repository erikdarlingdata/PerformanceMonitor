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
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using PiModel = Amazon.PI.Model;

namespace Darling.Tests;

/// <summary>
/// #12055 (V388): Performance Insights' <c>db.sql_tokenized.db_id</c> is requested with each statement and kept as text exactly as returned, so a later read can join
/// it to a <c>pg_stat_statements</c> queryid. The ingestor's rows carry it (a native id and a synthetic <c>pi-</c> id both verbatim, none as null). The rung for
/// V388 is in <c>PgWaitInsightsDbIdLiveTests</c> and the round trip through the live store in <c>PgWaitInsightsLiveTests</c>.
/// </summary>
public sealed class PgWaitInsightsDbIdTests
{
    private static readonly DateTime Start = new(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);

    private static PiModel.DimensionKeyDescription Statement(string id, string? dbId, params double[] load)
    {
        var dimensions = new Dictionary<string, string> { ["db.sql_tokenized.id"] = id, ["db.sql_tokenized.statement"] = "SELECT ?" };
        if (dbId is not null)
        {
            dimensions["db.sql_tokenized.db_id"] = dbId;
        }

        return new PiModel.DimensionKeyDescription { Dimensions = dimensions, Partitions = load.ToList(), Total = load.Sum() };
    }

    [Fact]
    public void TheRequest_AsksForTheDbId_BesideTheIdAndTheText()
    {
        var request = RdsWaitInsightsIngestor.BuildRequest("db-EXAMPLE", Start, Start.AddMinutes(5));

        Assert.Equal(
            new[] { "db.sql_tokenized.id", "db.sql_tokenized.statement", "db.sql_tokenized.db_id" },
            request.GroupBy.Dimensions);
    }

    [Fact]
    public void TheDbId_IsCarriedVerbatim_ASyntheticOneIncluded_AndNullWhenTheAnswerHasNone()
    {
        var response = new PiModel.DescribeDimensionKeysResponse
        {
            PartitionKeys = new List<PiModel.ResponsePartitionKey>
            {
                new() { Dimensions = new Dictionary<string, string> { ["db.wait_event.name"] = "CPU", ["db.wait_event.type"] = "CPU" } },
            },
            Keys = new List<PiModel.DimensionKeyDescription>
            {
                Statement("N-1", "-4219043572201840561", 1.0),
                Statement("S-1", "pi-2372568224", 1.0),
                Statement("X-1", null, 1.0),
                Statement("E-1", string.Empty, 1.0),
            },
        };

        var rows = RdsWaitInsightsIngestor.BuildRows(response, Start, Start.AddMinutes(5)).ToDictionary(r => r.SqlId, r => r.SqlDbId);

        Assert.Equal("-4219043572201840561", rows["N-1"]);
        Assert.Equal("pi-2372568224", rows["S-1"]);
        Assert.Null(rows["X-1"]);
        Assert.Null(rows["E-1"]);
    }
}
