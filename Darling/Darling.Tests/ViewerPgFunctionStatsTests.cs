/*
 * #12757: the Viewer's Functions grid rows and its empty note.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

public sealed class ViewerPgFunctionStatsTests
{
    private static DarlingPgFunctionStatsReader.PgFunctionRow Row(string name, string arguments, long calls, double selfMs, bool reset = false) =>
        new("app", 1, "public", name, arguments, "plpgsql", calls, selfMs * 2, selfMs, reset,
            new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc), null);

    [Fact]
    public void Rows_NameEachOverloadByItsArguments_AndShareTheWholeWindowsSelfTime()
    {
        var rows = PgDisplay.FunctionRows(new DarlingPgFunctionStatsReader.PgFunctionPage(
            new[] { Row("total", "integer", 4, 30, reset: true), Row("total", "text", 2, 10) }, ActiveFunctions: 3, ActiveSelfTimeMs: 80));

        Assert.Equal("public.total(integer)", rows[0].Function);
        Assert.Equal("public.total(text)", rows[1].Function);
        Assert.Equal(37.5, rows[0].SelfSharePctSort!.Value, 6);
        Assert.Equal(12.5, rows[1].SelfSharePctSort!.Value, 6);
        Assert.Equal(7.5, rows[0].AvgSelfMsSort!.Value, 6);
        Assert.Equal("counters restarted in window", rows[0].Caveats);
        Assert.Equal("", rows[1].Caveats);
    }

    [Fact]
    public void EmptyNote_TellsTrackFunctionsNoneFromNoCalls()
    {
        var off = PgDisplay.FunctionsEmptyNote("none");
        var quiet = PgDisplay.FunctionsEmptyNote("pl");

        Assert.Contains("PostgreSQL records no function statistics", off);
        Assert.Contains("No function was called in this window", quiet);
        Assert.DoesNotContain("No function was called", off);
    }
}
