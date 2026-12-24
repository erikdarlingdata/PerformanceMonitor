using System;
using System.Globalization;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The line the Duration Trends chart's hover adds for a point (#4989, #4966), shared by both apps. A point draws its bucket's
/// slowest run, so the line says how many runs it is the slowest of and the average run. Lite builds it from
/// <c>ServerTab.CollectorDurationDetail</c> and the Darling viewer from <c>CollectorDurationSeries.DetailsByX</c>.
/// <see cref="ChartHoverHelper"/> prints it as the popup's fourth line.
/// </summary>
internal static class CollectorDurationHoverText
{
    /// <summary>
    /// <c>Slowest of {runs} {run|runs}; average {ms} ms</c> in the current culture: the count with a thousands separator, the
    /// average with a decimal only when it is not a whole number of milliseconds.
    /// </summary>
    internal static string Detail(long runCount, double averageMs)
    {
        static string Ms(double value) => value == Math.Floor(value)
            ? value.ToString("N0", CultureInfo.CurrentCulture)
            : value.ToString("N1", CultureInfo.CurrentCulture);

        return $"Slowest of {runCount.ToString("N0", CultureInfo.CurrentCulture)} {(runCount == 1 ? "run" : "runs")}; average {Ms(averageMs)} ms";
    }
}
