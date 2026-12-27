/*
 * #12769: the Viewer's connection charts' lines and grid rows.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

public sealed class ViewerPgConnectionStatsTests
{
    private static readonly DateTime End = new(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgConnectionStatsReader.PgConnectionTrendPoint Point(double? rate) => new(End, 9, 2, 6, 1, 0, 0, rate);

    private static DarlingPgConnectionStatsReader.PgConnectionCeiling Ceiling(int ageDays) => new(100, 3, null, End.AddDays(-ageDays));

    [Fact]
    public void Lines_CarryTheCeilingAndTheRate_OnANormalAnswer()
    {
        var points = new[] { Point(1.5) };

        var states = PgDisplay.ConnectionStateLines(points);

        Assert.Equal("Usable ceiling: 97 connections.", PgDisplay.UsableCeilingNote(PgDisplay.UsableCeiling(Ceiling(0), End)));
        Assert.Equal(6, states.Single(l => l.Label == "Idle").Values[0]);
        Assert.Equal(1.5, PgDisplay.ConnectionRateLines(points)[0].Values[0]);
    }

    [Fact]
    public void Lines_HaveNoCeiling_WhenItIsMissingOrStale_AndNoRate_WhenTheServerHasNone()
    {
        var points = new[] { Point(null) };

        Assert.Null(PgDisplay.UsableCeiling(null, End));
        Assert.Null(PgDisplay.UsableCeiling(Ceiling(DarlingPgConnectionStatsReader.CeilingFreshDays + 1), End));
        Assert.Equal("", PgDisplay.UsableCeilingNote(null));
        Assert.Empty(PgDisplay.ConnectionRateLines(points));
    }

    [Fact]
    public void Rows_ShowTheHiddenStateAgeAsADash_AndEndingsOrderByEndings()
    {
        var row = PgDisplay.ConnectionRows(new[]
        {
            new DarlingPgConnectionStatsReader.PgConnectionGroup("(hidden)", 7, 2, 0, null, 12, End),
        }).Single();

        Assert.Equal(PgDisplay.NotApplicableText, row.MaxStateSeconds);
        Assert.Equal(12, row.PeakSort);

        static DarlingPgDatabaseReader.PgDatabaseCounterRow Counters(string? database, long? abandoned) =>
            new(database, null, null, null, null, null, null, null, null, null, null, 40, abandoned, 0, 0);

        var endings = PgDisplay.SessionEndingRows(new[] { Counters("quiet", 0), Counters(null, null), Counters("busy", 3), Counters("old", null) });

        Assert.Equal(["busy", "old", "quiet"], endings.Select(e => e.DatabaseName));
        Assert.Equal(PgDisplay.NotApplicableText, endings.Single(e => e.DatabaseName == "old").Abandoned);

        var uncounted = new DarlingPgDatabaseReader.PgDatabaseCounterRow("old", null, null, null, null, null, null, null, null, null, null, null, null, null, null);
        Assert.Contains("missing", PgDisplay.SessionEndingsNote(PgDisplay.SessionEndingRows([uncounted])), StringComparison.Ordinal);
        Assert.DoesNotContain("missing", PgDisplay.SessionEndingsNote(endings), StringComparison.Ordinal);
    }
}
