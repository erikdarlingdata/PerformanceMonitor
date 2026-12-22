/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using static Darling.Tests.RdsCsvlogDiscardSupport;

namespace Darling.Tests;

/// <summary>
/// #12603: the records a csvlog read drops are counted by cause, and each cause raises its own count and the total, never another cause.
/// </summary>
public sealed class RdsCsvlogDiscardCauseTests
{
    private static readonly RdsCsvlogCarry.CsvCarry KnownStart = new(string.Empty, true);

    /* A whole line, newline included, with too few columns to be a record. */
    private const string ShortLine = "2026-09-24 01:54:02.008 UTC,\"nosuchuser\",\"postgres\",83\n";

    /// <summary>A line with too few columns, the cut head of a read that starts inside a record, a carried record past its bound and a portion
    /// ended by RDS's truncation notice each raise only their own count, and the total by one.</summary>
    [Theory]
    [InlineData("shape", 2)]
    [InlineData("head fragment", 1)]
    [InlineData("carry bound", 1)]
    [InlineData("truncation notice", 1)]
    public void EachCauseOfAPortion_RaisesOnlyItsOwnCount_AndTheTotal(string cause, int entries)
    {
        var (carry, text, pending, expected) = cause switch
        {
            "shape" => (KnownStart, Failed(1) + ShortLine + Failed(3), false, new CsvDiscardCounts(ShapeRejected: 1)),
            "head fragment" => (RdsCsvlogCarry.CsvCarry.Empty, RestOf(Failed(1)) + Failed(2), false, new CsvDiscardCounts(HeadFragment: 1)),
            "carry bound" => (
                KnownStart,
                Failed(1) + "2026-09-24 01:54:43.008 UTC,\"" + new string('x', RdsCsvlogCarry.MaxCarryLength + 10),
                true,
                new CsvDiscardCounts(CarryOverBound: 1)),
            "truncation notice" => (
                KnownStart,
                Failed(1) + "2026-09-24 01:54:02.008 UTC,\"nosuchuser\",\"postgres\",83," + RdsCsvlogCarry.RdsTruncationNotice,
                true,
                new CsvDiscardCounts(TruncationNotice: 1)),
            _ => throw new ArgumentOutOfRangeException(nameof(cause), cause, "Unknown cause."),
        };

        var portion = RdsCsvlogCarry.ParseCsvPortion(carry, text, pending);

        Assert.Equal(expected, portion.Discards);
        Assert.Equal(1, portion.RecordsDiscarded);
        Assert.Equal(entries, portion.Entries.Count);
    }

    /// <summary>A file that ends inside a record is dropped when the log rotates. Each csvlog reader counts the drop as its own cause, and the total is that count.</summary>
    [Theory]
    [InlineData("log events")]
    [InlineData("deadlocks")]
    [InlineData("plans")]
    public async Task ARotationDrop_RaisesOnlyItsOwnCount_AndTheTotal(string reader)
    {
        var rest = RestOf(Failed(2));
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(Failed(2)), false, "A-1"),
            (rest[..(rest.Length / 2)], false, "A-2"),
            (Failed(3), false, "B-1"));
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingest = IngestorFor(reader, client, store);

        await ingest();

        client.Files = Listing(FileA, FileB);
        var rotation = await ingest();

        Assert.Equal(new CsvDiscardCounts(RotationDrop: 1), rotation.CsvDiscards);
        Assert.Equal(1, rotation.CsvRecordsDiscarded);
    }

    /// <summary>Each csvlog reader reports a committed read's discards by cause as well as in total.</summary>
    [Theory]
    [InlineData("log events")]
    [InlineData("deadlocks")]
    [InlineData("plans")]
    public async Task EveryReader_ReportsACommittedReadsDiscardsByCause(string reader)
    {
        var client = new ScriptedRds((RestOf(Failed(1)) + Failed(2), false, "A-1"));
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingest = IngestorFor(reader, client, store);

        var outcome = await ingest();

        Assert.Equal(new CsvDiscardCounts(HeadFragment: 1), outcome.CsvDiscards);
        Assert.Equal(1, outcome.CsvRecordsDiscarded);
    }

    /// <summary>A run writes one pair for each cause that fired and none for the others, each under a label the collection log accepts and
    /// none shared with the total.</summary>
    [Fact]
    public void TheRunsMeasurements_HoldOnePairPerCauseThatFired()
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "target-a",
            CollectionTime = new DateTime(2026, 9, 24, 1, 54, 43, DateTimeKind.Utc),
            Deltas = new CollectorDeltaCalculator(),
        };

        DarlingCollectorRunner.MeasureCsvDiscardCauses(
            context, new CsvDiscardCounts(ShapeRejected: 2, TruncationNotice: 1, RotationDrop: 3));

        Assert.Equal(
            new[]
            {
                (DarlingCollectorRunner.CsvDiscardShapeMeasurement, 2L),
                (DarlingCollectorRunner.CsvDiscardTruncationNoticeMeasurement, 1L),
                (DarlingCollectorRunner.CsvDiscardRotationMeasurement, 3L),
            },
            context.Measurements.Select(m => (m.Label, m.Value)).ToArray());

        var labels = new[]
        {
            DarlingCollectorRunner.CsvDiscardShapeMeasurement,
            DarlingCollectorRunner.CsvDiscardHeadFragmentMeasurement,
            DarlingCollectorRunner.CsvDiscardCarryBoundMeasurement,
            DarlingCollectorRunner.CsvDiscardTruncationNoticeMeasurement,
            DarlingCollectorRunner.CsvDiscardRotationMeasurement,
            PgLogEventsCollector.CsvRecordsDiscardedMeasurement,
        };

        Assert.All(labels, label => Assert.True(CollectorMeasurementNote.IsValidLabel(label)));
        Assert.Equal(labels.Length, labels.Distinct(StringComparer.Ordinal).Count());
    }
}
