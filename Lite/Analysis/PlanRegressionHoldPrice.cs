using System;
using System.Runtime.CompilerServices;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// What a store's compare reads have shown about the price of a hold (#9994): the factor the next compare's first hold scales its
/// price by. The price is the rows the database list returns and a cost for each row (<see cref="DuckDbFactCollector.EstimatedStatement"/>),
/// the same on every host, so a host or a store where the rows cost more than that price would let the first hold run past the
/// writers' park tail with nothing to correct the next call. A hold that ran past its target with a measured time above its price
/// raises the factor to that ratio (never past <see cref="MaxFactor"/>), and a hold that did not overrun moves it back toward 1 by
/// <see cref="FitDecay"/> of what is left. The factor is never below 1: it can only make a first hold smaller. It is kept for the store's
/// initializer, which is one per process in the app, in memory, so a restart starts at 1.
/// </summary>
internal sealed class PlanRegressionHoldPrice
{
    /// <summary>The largest factor: a hold four times its price still leaves the first hold a positive share of its target.</summary>
    internal const double MaxFactor = 4.0;

    /// <summary>The share of the factor's excess over 1 that a hold which did not overrun keeps.</summary>
    internal const double FitDecay = 0.75;

    /// <summary>An excess over 1 below this is 1: the factor settles instead of approaching 1 for ever.</summary>
    private const double Settled = 0.01;

    private static readonly ConditionalWeakTable<DuckDbInitializer, PlanRegressionHoldPrice> s_prices = new();

    private readonly object _gate = new();
    private double _factor = 1.0;

    /// <summary>The price the compare reads of <paramref name="store"/> share.</summary>
    internal static PlanRegressionHoldPrice For(DuckDbInitializer store) => s_prices.GetValue(store, static _ => new PlanRegressionHoldPrice());

    /// <summary>What the next first hold multiplies its price by: 1 or more.</summary>
    internal double Factor
    {
        get
        {
            lock (_gate) return _factor;
        }
    }

    /// <summary>
    /// Notes a hold of a compare's read. <paramref name="priced"/> is the time the price (at factor 1) gave its statement and
    /// <paramref name="took"/> the time the statement took. A hold <paramref name="pastTarget"/> whose statement took longer than that price
    /// raises the factor to the ratio; every other hold moves it back toward 1. Returns the factor after.
    /// </summary>
    internal double Note(TimeSpan priced, TimeSpan took, bool pastTarget)
    {
        var ratio = priced > TimeSpan.Zero && took > TimeSpan.Zero ? took / priced : 1.0;
        lock (_gate)
        {
            if (pastTarget && ratio > 1.0)
            {
                _factor = Math.Max(_factor, Math.Min(MaxFactor, ratio));
            }
            else
            {
                var excess = (_factor - 1.0) * FitDecay;
                _factor = excess < Settled ? 1.0 : 1.0 + excess;
            }

            return _factor;
        }
    }
}
