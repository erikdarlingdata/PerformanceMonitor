using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The holds of a compare's keyed read after its key pass (#11484): which databases, or which keys of one database, each statement hold
/// reads. A pure step with no clock and no store. The caller feeds back the time each hold took and the setup it spent before its
/// statement, and asks for the next hold's pieces.
/// <para>
/// A hold's statement time past its setup is priced as <c>a x database rows + c x keys</c>. A cut piece of a database still reads every
/// row of that database (the scan cannot skip a key's rows), so a piece counts its whole database's rows and only its own keys. The
/// two rates are refitted after every hold by least squares over the newest <see cref="FitHolds"/> holds plus two prior pseudo-holds, so
/// one hold is enough to price the next and a hold that ran slow leaves the fit two holds later. The room of a hold is its target less the path's fixed cost a hold, and nothing raises it after the first hold:
/// a database priced over the room is cut.
/// </para>
/// <para>
/// A hold takes whole databases, largest first, while their price fits the room, or the keys of the head database, in key order, when
/// the head alone does not fit. A key is never split and is read in exactly one hold. A cut piece takes at least a sixth of its
/// database's keys, so a database is read in at most six holds. The first piece of a database no earlier hold of the call has read is
/// priced against a share of the room (<see cref="FirstPieceRoomDivisor"/>) and may take a twelfth of its keys, because a scan that has
/// not read the database before costs more than the fit says. What is left goes in one final hold when its price times
/// <see cref="DuckDbFactCollector.PlanRegressionRemainderRateMargin"/>, with the fixed cost, is inside the writers' configured park tail.
/// </para>
/// </summary>
internal sealed class PlanRegressionKeyedHoldSizer
{
    /// <summary>The prior price of a database row, in microseconds: the first fit before a hold has been measured.</summary>
    internal const double PriorMicrosPerDatabaseRow = 1.07;

    /// <summary>The prior price of a key, in microseconds.</summary>
    internal const double PriorMicrosPerKey = 300.0;

    /// <summary>The database rows of the prior pseudo-hold that stands for <see cref="PriorMicrosPerDatabaseRow"/>.</summary>
    internal const double PriorDatabaseRows = 410_000.0;

    /// <summary>The keys of the prior pseudo-hold that stands for <see cref="PriorMicrosPerKey"/>.</summary>
    internal const double PriorKeys = 1_000.0;

    /// <summary>A fitted rate is never below this share of its prior, so a hold that ran fast cannot price the next one at nothing.</summary>
    internal const double FitFloorShare = 0.1;

    /// <summary>
    /// The fit uses the newest this many measured holds and the two priors, so a slow early hold leaves the fit two holds later (#11484).
    /// </summary>
    internal const int FitHolds = 2;

    /// <summary>A cut piece takes at least one of this many parts of its database's keys, so a database is held at most this many times.</summary>
    internal const int CutFloorDivisor = 6;

    /// <summary>The first piece of a database no hold of the call has read takes at least one of this many parts of its keys.</summary>
    internal const int FirstPieceCutFloorDivisor = 12;

    /// <summary>The room a database's first piece is priced against is the hold's room over this.</summary>
    internal const double FirstPieceRoomDivisor = 1.5;

    /// <summary>A database of the key pass: its name, the rows it holds in the window and its keys.</summary>
    internal readonly record struct Database(string Name, long Rows, int Keys);

    /// <summary>
    /// The keys <paramref name="FirstKey"/> to <c>FirstKey + KeyCount - 1</c>, in key order, of <paramref name="Database"/>.
    /// <paramref name="Whole"/> when the piece is every key of a database no hold has cut.
    /// </summary>
    internal readonly record struct Piece(string Database, int FirstKey, int KeyCount, bool Whole);

    /// <summary>The pieces of one hold, the database rows they read and the keys they take, and their price at the fit that chose them.</summary>
    internal sealed record Batch(IReadOnlyList<Piece> Pieces, long DatabaseRows, int Keys, double PricedMicros)
    {
        /// <summary>The databases of the pieces, in order.</summary>
        internal IReadOnlyList<string> Names => Pieces.Select(p => p.Database).ToList();
    }

    private sealed class Entry(string name, long rows, int keys)
    {
        internal string Name { get; } = name;
        internal long Rows { get; } = rows;
        internal int KeysTotal { get; } = keys;
        internal int KeysLeft { get; set; } = keys;
        internal int NextKey => KeysTotal - KeysLeft;
        internal bool Cut { get; set; }
    }

    private readonly List<Entry> _pending;
    private readonly HashSet<string> _seen = new(StringComparer.Ordinal);
    private readonly List<(double Rows, double Keys, double Micros)> _holds = [];
    private readonly double _targetMicros;
    private readonly double _pathFixedMicros;
    private double _roomMicros;
    private double _fixedMicros;
    private readonly double _remainderCeilingMicros;
    private long _lastRows;
    private int _lastKeys;
    private bool _folds;

    /// <summary>
    /// A sizer over <paramref name="databases"/> for holds of <paramref name="target"/> on a path whose hold costs
    /// <paramref name="holdFixedCost"/> before its statement reads anything. <paramref name="remainderCeiling"/> is the writers'
    /// configured park tail the last hold is set against.
    /// </summary>
    internal PlanRegressionKeyedHoldSizer(IEnumerable<Database> databases, TimeSpan target, TimeSpan holdFixedCost, TimeSpan remainderCeiling)
    {
        /* Largest first, name second, as the read lists them, so the order is the same every time. */
        _pending = databases
            .OrderByDescending(d => d.Rows)
            .ThenBy(d => d.Name, StringComparer.Ordinal)
            .Select(d => new Entry(d.Name, d.Rows, Math.Max(0, d.Keys)))
            .ToList();
        _targetMicros = target.TotalMicroseconds;
        _pathFixedMicros = Math.Max(0, holdFixedCost.TotalMicroseconds);
        _fixedMicros = _pathFixedMicros;
        _roomMicros = Math.Max(0, _targetMicros - _fixedMicros);
        _remainderCeilingMicros = remainderCeiling.TotalMicroseconds;
        (A, C) = Fit([]);
    }

    /// <summary>The fitted price of a database row, in microseconds.</summary>
    internal double A { get; private set; }

    /// <summary>The fitted price of a key, in microseconds.</summary>
    internal double C { get; private set; }

    /// <summary>The time a hold's statement may take: its target less the fixed cost a hold, the path's or the last hold's setup when that is more.</summary>
    internal TimeSpan Room => TimeSpan.FromMicroseconds(_roomMicros);

    /// <summary>Whether a database or a key is left for a hold.</summary>
    internal bool HasPending => _pending.Count > 0;

    /// <summary>How many databases have a key left.</summary>
    internal int PendingDatabases => _pending.Count;

    /// <summary>The database rows of the databases that have a key left.</summary>
    internal long PendingRows => _pending.Sum(e => e.Rows);

    /// <summary>Whether what is left goes in the next hold, whole: it was estimated inside the park tail after the last measured hold.</summary>
    internal bool Folds => _folds;

    /// <summary>The estimate that decided <see cref="Folds"/>: the fixed cost and what is left at the fit, times the remainder margin.</summary>
    internal TimeSpan RemainderEstimate { get; private set; }

    /// <summary>The price of a hold over <paramref name="databaseRows"/> database rows and <paramref name="keys"/> keys at the current fit.</summary>
    internal double Price(long databaseRows, int keys) => A * databaseRows + C * keys;

    /// <summary>
    /// The least squares fit of <c>micros = a x rows + c x keys</c> over <paramref name="holds"/> (the rows of each hold's databases, its
    /// keys, and its statement time past its setup) and two prior pseudo-holds, so with one measured hold both rates are fitted and with
    /// many the priors fade. Neither rate falls below <see cref="FitFloorShare"/> of its prior.
    /// </summary>
    internal static (double A, double C) Fit(IReadOnlyList<(double Rows, double Keys, double Micros)> holds)
    {
        double ss = 0, sk = 0, kk = 0, sy = 0, ky = 0;
        void Add(double s, double k, double y)
        {
            ss += s * s;
            sk += s * k;
            kk += k * k;
            sy += s * y;
            ky += k * y;
        }

        foreach (var (rows, keys, micros) in holds) Add(rows, keys, micros);
        Add(PriorDatabaseRows, 0, PriorMicrosPerDatabaseRow * PriorDatabaseRows);
        Add(0, PriorKeys, PriorMicrosPerKey * PriorKeys);
        var det = ss * kk - sk * sk;
        var a = (sy * kk - sk * ky) / det;
        var c = (ss * ky - sk * sy) / det;
        return (Math.Max(a, PriorMicrosPerDatabaseRow * FitFloorShare), Math.Max(c, PriorMicrosPerKey * FitFloorShare));
    }

    /// <summary>
    /// The keys of a cut piece (#11484): as many as fit what is left of <paramref name="limitMicros"/> once the database's rows are
    /// read, never fewer than one part of <paramref name="floorDivisor"/> of its keys, at least one, and no more than are left.
    /// </summary>
    internal static int CutKeys(double a, double c, double limitMicros, long databaseRows, int keysLeft, int keysTotal, int floorDivisor)
    {
        var fitting = c > 0 ? (int)Math.Min(int.MaxValue, Math.Max(0, (limitMicros - a * databaseRows) / c)) : keysLeft;
        var floor = Math.Max(1, (int)Math.Ceiling(keysTotal / (double)floorDivisor));
        return Math.Min(Math.Max(1, Math.Min(Math.Max(fitting, floor), keysLeft)), keysLeft);
    }

    /// <summary>The rows a database counts in the first hold's budget (#11829): its rows and its keys' share (<see cref="DuckDbFactCollector.StatementPricedRows"/>).</summary>
    private static long FirstPricedRows(Entry entry) => DuckDbFactCollector.StatementPricedRows(entry.Rows, entry.KeysTotal);

    /// <summary>
    /// Whether a database does not fit the first hold's budgets: <paramref name="budgetRows"/> in priced rows, and <paramref name="rowsCap"/>
    /// in the database's own rows (the cap a stored fit sets, which counts rows alone).
    /// </summary>
    private static bool PastFirstBudget(Entry entry, long budgetRows, long rowsCap) => FirstPricedRows(entry) > budgetRows || entry.Rows > rowsCap;

    /// <summary>Whether no database fits the first hold's budgets (<see cref="TakeFirst"/>).</summary>
    internal bool NoDatabaseFitsFirst(long budgetRows, long rowsCap = long.MaxValue) =>
        _pending.Count > 0 && _pending.All(e => PastFirstBudget(e, budgetRows, rowsCap));

    /// <summary>
    /// The first hold's batch, sized by the rows its first-batch price allows (<see cref="DuckDbFactCollector.FirstBatchRows"/>): every
    /// database whose priced rows (its rows and its keys' share, #11829) still fit <paramref name="budgetRows"/>, largest first, skipping
    /// each that does not, or the database that counts least when none fits. A database is read whole in the first hold.
    /// <paramref name="rowsCap"/> bounds the rows themselves, not their price, as a stored fit's cap does.
    /// </summary>
    internal Batch TakeFirst(long budgetRows, long rowsCap = long.MaxValue)
    {
        var pieces = new List<Piece>();
        long rows = 0;
        long priceRows = 0;
        var keys = 0;
        double priced = 0;
        void TakeWhole(Entry entry)
        {
            pieces.Add(new Piece(entry.Name, 0, entry.KeysTotal, true));
            rows += entry.Rows;
            keys += entry.KeysTotal;
            priced += Price(entry.Rows, entry.KeysTotal);
            _seen.Add(entry.Name);
        }

        if (NoDatabaseFitsFirst(budgetRows, rowsCap))
        {
            /* The last of the least, as the list's order puts the smallest database last. */
            var least = _pending.Min(FirstPricedRows);
            var smallest = _pending.Last(e => FirstPricedRows(e) == least);
            _pending.Remove(smallest);
            TakeWhole(smallest);
        }
        else
        {
            for (var i = 0; i < _pending.Count;)
            {
                if (FirstPricedRows(_pending[i]) <= budgetRows - priceRows && _pending[i].Rows <= rowsCap - rows)
                {
                    priceRows += FirstPricedRows(_pending[i]);
                    TakeWhole(_pending[i]);
                    _pending.RemoveAt(i);
                }
                else
                {
                    i++;
                }
            }
        }

        (_lastRows, _lastKeys) = (rows, keys);
        return new Batch(pieces, rows, keys, priced);
    }

    /// <summary>
    /// The next hold's batch: whole databases while their price stays inside the room (or all that is left when it
    /// <see cref="Folds"/>), else the head database's keys in key order. A hold that takes a database no hold has read is held to a
    /// share of the room (<see cref="FirstPieceRoomDivisor"/>). <paramref name="rowsCap"/> bounds the database rows of a hold that takes
    /// more than one database. A hold always takes at least one key, so the read ends.
    /// </summary>
    internal Batch TakeNext(long? rowsCap = null)
    {
        var pieces = new List<Piece>();
        long rows = 0;
        var keys = 0;
        double cost = 0;
        var limit = _roomMicros;
        while (_pending.Count > 0)
        {
            var head = _pending[0];
            var isNew = !_seen.Contains(head.Name);
            var headLimit = Math.Min(limit, HeadLimit(isNew));
            var whole = Price(head.Rows, head.KeysLeft);
            var underCap = pieces.Count == 0 || rowsCap is not long cap || rows + head.Rows <= cap;
            if (_folds || (cost + whole <= headLimit && underCap))
            {
                cost += whole;
                limit = headLimit;
                pieces.Add(new Piece(head.Name, head.NextKey, head.KeysLeft, !head.Cut));
                rows += head.Rows;
                keys += head.KeysLeft;
                _seen.Add(head.Name);
                _pending.RemoveAt(0);
                continue;
            }

            if (pieces.Count > 0) break;
            var n = CutKeys(A, C, HeadLimit(isNew), head.Rows, head.KeysLeft, head.KeysTotal, isNew ? FirstPieceCutFloorDivisor : CutFloorDivisor);
            pieces.Add(new Piece(head.Name, head.NextKey, n, false));
            rows += head.Rows;
            keys += n;
            cost += A * head.Rows + C * n;
            head.KeysLeft -= n;
            head.Cut = true;
            _seen.Add(head.Name);
            if (head.KeysLeft <= 0) _pending.RemoveAt(0);
            break;
        }

        (_lastRows, _lastKeys) = (rows, keys);
        return new Batch(pieces, rows, keys, cost);
    }

    private double HeadLimit(bool isNew) => isNew ? _roomMicros / FirstPieceRoomDivisor : _roomMicros;

    /// <summary>
    /// Feeds back the hold the last batch ran in: <paramref name="held"/> is its time from the lock to the end of its statement and
    /// <paramref name="setup"/> what it spent before the statement (the connection and the source build). Its statement's time is the
    /// hold less the setup. The two rates are refitted over the newest <see cref="FitHolds"/> holds, and what is left is set against the park tail:
    /// <see cref="Folds"/> when the fixed cost and its price at the new fit, times the remainder margin, are inside it and
    /// <paramref name="rowsCap"/>, when set, holds the database rows that are left and <paramref name="allowFold"/> is not false: the
    /// caller's own estimate of the rest, made from the rate the hold measured, is a second rule the rest must be inside. With
    /// <paramref name="holdFixedCost"/>, the fixed cost the hold measured (#9994: its setup when that is past the path's), the next hold's
    /// room and the estimate of the rest take that fixed cost, never less than the path's.
    /// </summary>
    internal void Measured(TimeSpan held, TimeSpan setup, long? rowsCap = null, bool allowFold = true, TimeSpan? holdFixedCost = null)
    {
        if (holdFixedCost is { } measuredFixed)
        {
            _fixedMicros = Math.Max(_pathFixedMicros, measuredFixed.TotalMicroseconds);
            _roomMicros = Math.Max(0, _targetMicros - _fixedMicros);
        }

        var heldMicros = Math.Max(0, held.TotalMicroseconds);
        var statementMicros = heldMicros - Math.Min(Math.Max(0, setup.TotalMicroseconds), heldMicros);
        if (_lastRows > 0 || _lastKeys > 0) _holds.Add((_lastRows, _lastKeys, statementMicros));
        (A, C) = Fit(_holds.TakeLast(FitHolds).ToList());
        _folds = false;
        RemainderEstimate = TimeSpan.Zero;
        if (_pending.Count == 0) return;
        var remainderMicros = _pending.Sum(e => Price(e.Rows, e.KeysLeft));
        var estimate = _fixedMicros + remainderMicros * DuckDbFactCollector.PlanRegressionRemainderRateMargin;
        RemainderEstimate = estimate >= TimeSpan.MaxValue.TotalMicroseconds / 2 ? TimeSpan.MaxValue / 2 : TimeSpan.FromMicroseconds(estimate);
        _folds = allowFold && estimate <= _remainderCeilingMicros && !(rowsCap is long cap && PendingRows > cap);
    }
}
