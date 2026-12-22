using System;
using System.Globalization;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// The shared shape for the two metric families that reach a human: optimizer costs and durations. Human-display
/// strings only. Machine-readable output (MCP results, plan XML round-tripping) keeps the raw values.
/// </summary>
public static class MetricFormatter
{
    /// <summary>
    /// Magnitude below which a cost rounds away to nothing at four decimals, and is shown as "&lt;0.0001" instead.
    /// </summary>
    private const double SmallestShownCost = 0.00005;

    /// <summary>
    /// An optimizer cost (operator, subtree, I/O, CPU) with at most four decimal places, trailing zeros stripped, and
    /// thousands separators: 3526.210000 becomes "3,526.21", 0.028900 becomes "0.0289". Exactly zero is "0". A non-zero
    /// cost too small to survive four decimals reads "&lt;0.0001", so a cost that exists never displays as free.
    /// </summary>
    public static string FormatCost(double cost, IFormatProvider? provider = null)
    {
        provider ??= CultureInfo.CurrentCulture;

        if (cost == 0)
            return "0";

        if (Math.Abs(cost) < SmallestShownCost)
            return cost > 0 ? "<0.0001" : ">-0.0001";

        // "#,##0.####" both caps the decimals at four and drops the trailing zeros, and
        // unlike "G"/"R" it can never fall back to scientific notation on a huge cost.
        return cost.ToString("#,##0.####", provider);
    }

    /// <summary>
    /// An estimated row count as the plan viewer prints it on every surface (#8187): one decimal with thousands
    /// separators, so every tooltip and panel reads the same figure for the same estimate.
    /// </summary>
    public static string FormatEstimatedRows(double rows, IFormatProvider? provider = null)
        => rows.ToString("N1", provider ?? CultureInfo.CurrentCulture);

    /// <summary>
    /// An operator's estimated execution count (once, plus once per estimated rebind and rewind) as the plan viewer
    /// prints it (#8380): thousands separators, and one decimal only when the count has one, since rebind and rewind
    /// estimates are fractional. 11.5 reads "11.5", 1,001 reads "1,001".
    /// </summary>
    public static string FormatEstimatedExecutions(double executions, IFormatProvider? provider = null)
        => executions.ToString("#,##0.#", provider ?? CultureInfo.CurrentCulture);

    /// <summary>
    /// The statements grid's duration ladder ("847ms", "3.5s", "20m 35s"), for a duration that can be finer than a millisecond.
    /// </summary>
    /// <remarks>Query Store keeps microseconds, and whole milliseconds would show a 0.4ms average as "0ms".</remarks>
    public static string FormatDuration(double ms, IFormatProvider? provider = null)
    {
        provider ??= CultureInfo.CurrentCulture;

        if (ms > 0 && ms < 1)
            return ms < 0.01 ? "<0.01ms" : ms.ToString("0.##", provider) + "ms";

        return FormatDuration((long)Math.Round(ms), provider);
    }

    public static string FormatDuration(long ms, IFormatProvider? provider = null)
    {
        provider ??= CultureInfo.CurrentCulture;

        if (ms < 1000)
            return ms.ToString("N0", provider) + "ms";

        // From 59,950ms one decimal of a second rounds to "60.0", so those are a minute already.
        if (ms < 59_950)
            return (ms / 1000.0).ToString("F1", provider) + "s";
        ms = Math.Max(ms, 60_000);

        var minutes = (ms / 60_000).ToString("N0", provider);
        var seconds = (ms % 60_000 / 1000).ToString("N0", provider);
        return $"{minutes}m {seconds}s";
    }
}
