using System;
using System.Runtime.CompilerServices;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// What a store's compare reads have shown about the price of a hold (#9994): the factor the next compare's first hold scales its
/// price by. The price is the rows the database list returns and a cost for each row (<see cref="DuckDbFactCollector.EstimatedStatement"/>),
/// the same on every host, so a host or a store where the rows cost more than that price would let the first hold run past the
/// writers' park tail with nothing to correct the next call. A hold that overran (<see cref="Overran"/>) with a measured time above its
/// price is noted, and the factor rises only when the hold before it overran too, to the smaller of the two ratios (never past
/// <see cref="MaxFactor"/>): one stalled hold on a busy host says nothing of what a row costs, and a slow host overruns again. Only a
/// call's first hold teaches the price, the one priced from the rows the list returns: the holds after it are sized from its measured
/// rate and only age it, and so does a first hold that had no room for any database and read the smallest alone, and a first hold
/// sized from the read's stored fit, which is planned longer than the price would plan it (#11314). A first hold priced from the list
/// that did not overrun, or that overran but took no longer than its price, ends that run of
/// overruns and moves the factor back toward 1 by <see cref="FitDecay"/> of what is left. The
/// clock moves it too: the excess over 1 halves for every <see cref="Memory"/> that passes, and an overrun older than that is not the
/// hold before the next one. The factor is never below 1: it can only make a first hold smaller. It is kept for the store's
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

    private readonly System.Collections.Generic.HashSet<int> _warmServers = [];

    /// <summary>
    /// Whether no compare keyed read of <paramref name="serverId"/> has ended its first statement hold since this price was made, which
    /// is since the process started: the first read of a server's source files costs more a row than a later one (#11484).
    /// </summary>
    internal bool IsCold(int serverId)
    {
        lock (_gate) return !_warmServers.Contains(serverId);
    }

    /// <summary>Notes that a compare keyed read of <paramref name="serverId"/> ended its first statement hold: its next one is warm.</summary>
    internal void NoteWarm(int serverId)
    {
        lock (_gate) _warmServers.Add(serverId);
    }

    /// <summary>The price the compare reads of <paramref name="store"/> share.</summary>
    internal static PlanRegressionHoldPrice For(DuckDbInitializer store) => s_prices.GetValue(store, static _ => new PlanRegressionHoldPrice());

    /// <summary>
    /// A test seam: gives <paramref name="store"/> a price at factor 1 with no overrun noted that reads its clock from
    /// <paramref name="time"/> (the system's when it is null), and returns it. The compare's reads then note and read this price, so a
    /// test that moves the clock by hand judges the factor to the digit. Production never calls it.
    /// </summary>
    internal static PlanRegressionHoldPrice ReplaceForTests(DuckDbInitializer store, TimeProvider? time = null)
    {
        var price = new PlanRegressionHoldPrice(time);
        s_prices.AddOrUpdate(store, price);
        return price;
    }

    /// <summary>
    /// Whether a hold that ran for <paramref name="actual"/> overran <paramref name="target"/>: it ended past the target times
    /// <see cref="DuckDbFactCollector.PlanRegressionOneHoldTolerance"/>, the longest hold the estimate lets a read take whole. A hold
    /// between the two is a hold the estimate allowed, whatever its statement cost against the price.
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
    /// <paramref name="took"/> the time the statement took. A hold that <paramref name="overran"/> (<see cref="Overran"/>) whose
    /// statement took longer than that price raises the factor to the smaller of its ratio and the ratio of the overrun before it,
    /// when the hold before it overran too, and otherwise only becomes that hold. Every other first hold, except one with
    /// <paramref name="noRoom"/>, ends the run of overruns and moves the factor back toward 1. Returns the factor after.
    /// <para>
    /// The price learns from first holds only: <paramref name="firstHold"/> is whether the hold is its call's first, the one priced from
    /// the rows the list returns. A later hold of the call is sized from the first hold's measured rate and says nothing of the price:
    /// it neither extends nor ends the run of overruns and adds nothing to the factor, which the clock ages first at every hold. That
    /// rate keeps a later hold inside its target whatever a row costs, except that a hold takes at least one database: a later hold
    /// whose largest database alone is past what the rate allows runs past its target, as the hold after a first hold with
    /// <paramref name="noRoom"/> does. Only a read in batches has <paramref name="noRoom"/>: its first hold had no room for any
    /// database and read the smallest alone, so its time says nothing of what the read's rows cost, and it is noted as neither a fit
    /// nor an overrun while the clock only ages the factor. A read of one database is never in batches: its first hold reads every row,
    /// so it is noted whether or not it had room. A hold that faulted or was cancelled carries no time, so its read never notes it and the run stays as it was.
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
