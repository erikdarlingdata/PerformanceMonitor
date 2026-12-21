using System;
using System.Runtime.CompilerServices;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// What a store's compare reads have shown about the price of a hold (#9994): the factor the next compare's first hold scales
/// its price by. The price is the rows the database list returns times a per-row cost
/// (<see cref="DuckDbFactCollector.EstimatedStatement"/>), the same on every host, so a host where rows cost more would let the
/// first hold run past the writers' park tail with nothing to correct the next call.
///
/// <para>A hold that overran (<see cref="Overran"/>) with a measured time above its price raises the factor when the hold before
/// it overran too, to the smaller of the two ratios and never past <see cref="MaxFactor"/>, because one stalled hold says
/// nothing of what a row costs. A first hold that did not overrun, or took at most its price, moves the factor back toward
/// 1 by <see cref="FitDecay"/> of the excess. The excess also halves for every <see cref="Memory"/> that passes. Only a call's
/// first hold priced from the list teaches the price. Later holds, a first hold with no room for any database, and a first hold
/// sized from the read's stored fit (#11314) only age it. The factor is never below 1. It lives in memory per store
/// initializer, so a restart starts at 1.</para>
/// </summary>
internal sealed class PlanRegressionHoldPrice
{
    /// <summary>The largest factor: a hold four times its price still leaves the first hold a positive share of its target.</summary>
    internal const double MaxFactor = 4.0;

    /// <summary>The share of the factor's excess over 1 that a hold which did not overrun keeps.</summary>
    internal const double FitDecay = 0.75;

    /// <summary>An excess over 1 below this is 1: the factor settles instead of approaching 1 for ever.</summary>
    private const double Settled = 0.01;

    /// <summary>
    /// How long an overrun is remembered: the factor's excess over 1 halves for every span of this length, and an overrun older than
    /// this does not make the next one a second in a row.
    /// </summary>
    internal static readonly TimeSpan Memory = TimeSpan.FromMinutes(10);

    private static readonly ConditionalWeakTable<DuckDbInitializer, PlanRegressionHoldPrice> s_prices = new();

    private readonly TimeProvider _time;
    private readonly object _gate = new();
    private double _factor = 1.0;
    private double _previousOverrun;
    private long _previousOverrunAt;
    private long _agedAt;

    /// <summary>A price that reads its clock from <paramref name="time"/>, the system's when it is null.</summary>
    internal PlanRegressionHoldPrice(TimeProvider? time = null)
    {
        _time = time ?? TimeProvider.System;
        _agedAt = _time.GetTimestamp();
    }

    /// <summary>The price the compare reads of <paramref name="store"/> share.</summary>
    internal static PlanRegressionHoldPrice For(DuckDbInitializer store) => s_prices.GetValue(store, static _ => new PlanRegressionHoldPrice());

    /// <summary>
    /// A test seam: gives <paramref name="store"/> a price at factor 1 that reads its clock from <paramref name="time"/>
    /// (the system's when null), and returns it. Production never calls it.
    /// </summary>
    internal static PlanRegressionHoldPrice ReplaceForTests(DuckDbInitializer store, TimeProvider? time = null)
    {
        var price = new PlanRegressionHoldPrice(time);
        s_prices.AddOrUpdate(store, price);
        return price;
    }

    /// <summary>
    /// Whether a hold that ran for <paramref name="actual"/> overran <paramref name="target"/>: it ended past the target times
    /// <see cref="DuckDbFactCollector.PlanRegressionOneHoldTolerance"/>. A hold between the two is one the estimate allowed.
    /// </summary>
    internal static bool Overran(TimeSpan actual, TimeSpan target) => actual > target * DuckDbFactCollector.PlanRegressionOneHoldTolerance;

    /// <summary>What the next first hold multiplies its price by: 1 or more.</summary>
    internal double Factor
    {
        get
        {
            lock (_gate)
            {
                Age();
                return _factor;
            }
        }
    }

    /// <summary>
    /// Notes a hold of a compare's read. <paramref name="priced"/> is the time the price (at factor 1) gave its statement and
    /// <paramref name="took"/> the time it took. An <paramref name="overran"/> hold whose statement took longer than its price
    /// raises the factor to the smaller of its ratio and the previous overrun's ratio when the hold before it overran too, and
    /// otherwise only becomes that hold. Every other first hold, except one with <paramref name="noRoom"/>, ends the run of
    /// overruns and moves the factor back toward 1. Returns the factor after.
    /// <para>
    /// Only first holds teach the price (<paramref name="firstHold"/>). A later hold is sized from the first hold's measured rate,
    /// so it neither extends nor ends the run and the clock only ages the factor. A later hold whose largest database alone is
    /// past what the rate allows runs past its target, since a hold takes at least one database. <paramref name="noRoom"/> is a
    /// read in batches whose first hold read only the smallest database, so its time says nothing about row cost. A read of one
    /// database is never in batches. A hold that faulted or was cancelled carries no time and is never noted.
    /// </para>
    /// </summary>
    internal double Note(TimeSpan priced, TimeSpan took, bool overran, bool firstHold, bool noRoom = false)
    {
        var ratio = priced > TimeSpan.Zero && took > TimeSpan.Zero ? took / priced : 1.0;
        lock (_gate)
        {
            Age();
            if (!firstHold || noRoom) return _factor;
            if (overran && ratio > 1.0)
            {
                if (_previousOverrun > 1.0)
                {
                    _factor = Math.Max(_factor, Math.Min(MaxFactor, Math.Min(_previousOverrun, ratio)));
                }

                _previousOverrun = ratio;
                _previousOverrunAt = _agedAt;
            }
            else
            {
                _previousOverrun = 0;
                var excess = (_factor - 1.0) * FitDecay;
                _factor = excess < Settled ? 1.0 : 1.0 + excess;
            }

            return _factor;
        }
    }

    /// <summary>Brings the factor and the previous overrun up to the clock, with the gate held.</summary>
    private void Age()
    {
        var now = _time.GetTimestamp();
        var elapsed = _time.GetElapsedTime(_agedAt, now);
        _agedAt = now;
        if (elapsed > TimeSpan.Zero && _factor > 1.0)
        {
            var excess = (_factor - 1.0) * Math.Pow(0.5, elapsed / Memory);
            _factor = excess < Settled ? 1.0 : 1.0 + excess;
        }

        if (_previousOverrun > 0 && _time.GetElapsedTime(_previousOverrunAt, now) > Memory)
        {
            _previousOverrun = 0;
        }
    }
}
