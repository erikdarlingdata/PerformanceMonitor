using System;
using System.Runtime.CompilerServices;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The factor the next compare's first hold scales its price by (#9994). The price is a per-row constant
/// (<see cref="DuckDbFactCollector.EstimatedStatement"/>) on every host, so a slow host could run the first hold past the
/// writers' park tail.
///
/// <para>The factor rises only when an overrun (<see cref="Overran"/>) above price follows another, to the smaller ratio,
/// capped at <see cref="MaxFactor"/>. A first hold that did not overrun, or fit its price, decays it by
/// <see cref="FitDecay"/> toward 1, and it halves every <see cref="Memory"/>. Only a first hold priced from the list
/// teaches it. Later holds, one with no room for any database and one sized from the stored fit (#11314) only age it.
/// Never below 1. In memory per store initializer.</para>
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
    /// Notes a hold of a compare's read (<paramref name="priced"/> at factor 1, <paramref name="took"/> actual) and returns
    /// the new factor. An <paramref name="overran"/> first hold slower than its price raises the factor to the smaller of its
    /// and the previous overrun's ratio if the previous hold also overran, else is only remembered. Any other first hold,
    /// except <paramref name="noRoom"/>, ends the run and decays the factor toward 1.
    /// <para>Later holds (<paramref name="firstHold"/> false) are sized from the first one's rate and only age the factor.
    /// <paramref name="noRoom"/> is a batched read whose first hold read only the smallest database, so its time says nothing
    /// about row cost. Faulted or cancelled holds are never noted.</para>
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
