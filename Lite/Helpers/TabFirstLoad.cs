/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Helpers;

/// <summary>#11757: what started a load the user asked for. It is the part of a load line that says which gesture the time belongs to.</summary>
internal enum LoadStarter
{
    /// <summary>The user picked a tab or a sub-tab, or came back to the server tab.</summary>
    TabPick,

    /// <summary>The user picked a range, on the toolbar's picker or on a strip above a grid.</summary>
    RangePick,

    /// <summary>The user asked for the data again (the Refresh button, a filter or a setting that re-reads the tab).</summary>
    Refresh,
}

/// <summary>
/// #9232: the first load of a tab or sub-tab, written to the log once with its elapsed milliseconds. Before this a slow first
/// open (30 to 45 s on Performance Trends in the field) left no line, so it could not be read from the log. The FIRST
/// completed load of a key is written as <c>First load of ...</c>. A load a newer request abandoned is not a first open, so its
/// replay is the one that gets the line.
///
/// <para>#9366: the line's total runs from the PICK (the moment the selection changed, see <see cref="Pick"/>) to the first
/// drawn row, and splits that into the wait before the refresh started, the steps before the read, the read with its read lock
/// wait, and the draw. The line used to time only the read, so a screen that took 21.9 s showed a line that said 3.3 s and the
/// rest could not be placed.</para>
///
/// <para>#11757: a later load the user started (a Refresh, a range pick, a tab or sub-tab pick) is measured the same way and
/// written as <c>{starter} load of ...</c>, with the same parts. What marks a load as the user's is a <see cref="Pick"/> that
/// stamped its key and has not been written yet. The timer's tick stamps nothing, so it stays quiet and an open tab does not
/// write a line a minute.</para>
/// </summary>
internal sealed class TabFirstLoad
{
    private static readonly AsyncLocal<FirstLoadMarks?> s_current = new();

    /// <summary>#11757: the part a load line carries when the grid was answered by a kept answer (<c>QueryStoreKeptAnswer</c>) and no read ran.</summary>
    internal const string AnswerKeptPart = "answer kept";

    private readonly HashSet<string> _loaded = new(StringComparer.Ordinal);
    private readonly Dictionary<string, (long Stamp, LoadStarter Starter)> _picked = new(StringComparer.Ordinal);
    private readonly Action<string> _write;
    private readonly TimeProvider _time;
    private readonly Func<Task> _afterRender;

    /// <param name="write">Receives the line.</param>
    /// <param name="time">The clock. A test moves it by hand.</param>
    /// <param name="afterRender">Completes once the UI has had its next render pass, so rows handed to a grid are on screen.
    /// The server tab passes a Dispatcher pass at Loaded priority, which runs after the pending layout and render.</param>
    public TabFirstLoad(Action<string> write, TimeProvider? time = null, Func<Task>? afterRender = null)
    {
        _write = write;
        _time = time ?? TimeProvider.System;
        _afterRender = afterRender ?? (() => Task.CompletedTask);
    }

    /// <summary>The clock's now, for the caller to hand back as <c>passStartedAt</c> when its refresh pass starts.</summary>
    public long Timestamp() => _time.GetTimestamp();

    /// <summary>
    /// The user started a load of <paramref name="key"/> (the tab or sub-tab selection changed, the server tab opened on it, a
    /// range was picked, or the data was asked for again). A newer pick of the same key replaces the stamp, the way an abandoned
    /// load is replaced by its replay. The stamp stands until a load of the key writes its line, and a key that already had its
    /// first load is stamped as well (#11757), so its next completed load is written with <paramref name="starter"/> named.
    /// </summary>
    public void Pick(string? key, LoadStarter starter = LoadStarter.TabPick)
    {
        if (key is null)
        {
            return;
        }

        _picked[key] = (_time.GetTimestamp(), starter);
    }

    /// <summary>The words a load line names its starter by.</summary>
    internal static string Words(LoadStarter starter) => starter switch
    {
        LoadStarter.Refresh => "Refresh",
        LoadStarter.RangePick => "Range pick",
        _ => "Tab pick",
    };

    /// <summary>Drops the stamp the load measured from, unless a newer pick replaced it meanwhile: that one belongs to the newer load.</summary>
    private void ForgetPick(string key, (long Stamp, LoadStarter Starter)? measured)
    {
        if (measured is { } mine && _picked.TryGetValue(key, out var current) && current == mine)
        {
            _picked.Remove(key);
        }
    }

    /// <summary>
    /// Called by a tab's load the moment its rows are handed to the grid, so the read ends there and the draw starts there,
    /// rather than at the end of the load, which can go on to read a comparison and a banner. A no-op outside a first load.
    /// A load that never calls it hands its rows at its end.
    /// </summary>
    public static void RowsHanded() => s_current.Value?.RowsHanded();

    /// <summary>
    /// Runs <paramref name="load"/>. The first time <paramref name="key"/> completes it writes
    /// <c>First load of {label}: {ms} ms (queued .., before read .., read .., read lock wait .. over N connections, draw ..)</c>.
    /// A load whose read went through the tab's Query Store read gate (#11757) adds <c>gate wait .. ms</c> after the read lock wait, and its
    /// read part does not count that wait. A load whose grid was answered by a kept answer (#11757) adds <see cref="AnswerKeptPart"/> in the same place.
    /// A later run of the key that a <see cref="Pick"/> stamped (#11757) writes the same line as
    /// <c>{starter} load of {label}: ...</c>, and a later run nobody picked (the timer's tick) writes nothing. A null key is not
    /// tracked. <paramref name="abandoned"/> is asked once the load ends: true means a newer request superseded it, so it is
    /// neither counted nor logged, and its stamp stays for the replay. <paramref name="passStartedAt"/> is
    /// <see cref="Timestamp"/> from when the refresh pass started, so the steps before this call are told apart from the wait
    /// before the pass. <paramref name="timerPass"/> is true for a pass the timer's tick started (#11757): its load neither takes nor
    /// clears a stamp the user left, so the user's own load writes it, and it writes a line only for the key's first load.
    /// </summary>
    public async Task<T> RunAsync<T>(string? key, string label, Func<Task<T>> load, Func<bool>? abandoned = null, long? passStartedAt = null, bool timerPass = false)
    {
        if (key is null)
        {
            return await load();
        }

        var firstLoad = !_loaded.Contains(key);
        (long Stamp, LoadStarter Starter)? picked = !timerPass && _picked.TryGetValue(key, out var stamp) ? stamp : null;
        if (!firstLoad && picked is null)
        {
            return await load();
        }

        var readStarted = _time.GetTimestamp();
        FirstLoadMarks marks;
        T result;
        using (var tally = ReadLockWaitTally.Begin())
        {
            marks = new FirstLoadMarks(_time, _afterRender, tally, readStarted);
            s_current.Value = marks;
            try
            {
                result = await load();
            }
            catch
            {
                /* A later load that threw leaves no stamp behind for the timer's next tick to be measured from. */
                if (!firstLoad)
                {
                    ForgetPick(key, picked);
                }

                throw;
            }
            finally
            {
                s_current.Value = null;
            }

            marks.RowsHanded();
        }

        if (abandoned?.Invoke() == true)
        {
            return result;
        }

        await marks.Drawn;
        if (_loaded.Add(key) || !firstLoad)
        {
            ForgetPick(key, picked);
            var title = firstLoad || picked is null ? $"First load of {label}" : $"{Words(picked.Value.Starter)} load of {label}";
            _write(marks.Describe(title, picked?.Stamp, passStartedAt ?? readStarted));
        }

        return result;
    }
}

/// <summary>#9366: the stamps of one first load, from the read starting to the first row drawn.</summary>
internal sealed class FirstLoadMarks
{
    private readonly TimeProvider _time;
    private readonly Func<Task> _afterRender;
    private readonly ReadLockWaitTally _tally;
    private readonly long _readStarted;
    private long _handed;
    private long _drawn;
    private TimeSpan _lockWait;
    private TimeSpan _gateWait;
    private int _gateReads;
    private bool _answerKept;
    private int _connections;
    private Task? _drawnTask;

    internal FirstLoadMarks(TimeProvider time, Func<Task> afterRender, ReadLockWaitTally tally, long readStarted)
    {
        _time = time;
        _afterRender = afterRender;
        _tally = tally;
        _readStarted = readStarted;
    }

    /// <summary>Completes after the render pass that follows the rows being handed to the grid.</summary>
    internal Task Drawn => _drawnTask ?? Task.CompletedTask;

    internal void RowsHanded()
    {
        if (_drawnTask is not null)
        {
            return;
        }

        _handed = _time.GetTimestamp();
        _lockWait = _tally.LockWait;
        _gateWait = _tally.GateWait;
        _gateReads = _tally.GateReads;
        _answerKept = _tally.AnswerKept;
        _connections = _tally.Connections;
        _drawnTask = ObserveDrawnAsync();
    }

    private async Task ObserveDrawnAsync()
    {
        await _afterRender();
        _drawn = _time.GetTimestamp();
    }

    internal string Describe(string title, long? picked, long passStarted)
    {
        /* A pick that came after the pass started (the user moved on while the steps ran) leaves nothing queued. */
        var start = picked ?? passStarted;
        var beforePass = Math.Max(start, passStarted);
        var queued = picked is null ? "" : $"queued {Math.Max(0, Ms(start, passStarted))} ms, ";
        /* #11757: a read that went through the tab's Query Store read gate waited there before its statement started. That wait is its own
           part, after the read lock wait, and is not counted as read time. A tab whose reads take no gate has no such part. */
        var gateWaitMs = (long)_gateWait.TotalMilliseconds;
        var gate = _gateReads > 0 ? $"gate wait {gateWaitMs} ms, " : "";
        var readMs = _gateReads > 0 ? Math.Max(0, Ms(_readStarted, _handed) - gateWaitMs) : Ms(_readStarted, _handed);
        /* #11757: a grid answered by the answer an earlier read kept names it as its own part, so a field check tells it from a read one. */
        var kept = _answerKept ? TabFirstLoad.AnswerKeptPart + ", " : "";
        return string.Create(CultureInfo.InvariantCulture,
            $"{title}: {Ms(start, _drawn)} ms ({queued}before read {Ms(beforePass, _readStarted)} ms, read {readMs} ms, read lock wait {(long)_lockWait.TotalMilliseconds} ms over {_connections} connections, {gate}{kept}draw {Ms(_handed, _drawn)} ms)");
    }

    private long Ms(long from, long to) => (long)_time.GetElapsedTime(from, to).TotalMilliseconds;
}

/// <summary>
/// #9232: draws each panel of a tab as ITS OWN reads land. The tab used to wait for every read of the sub-tab and then draw
/// them all in a row, so the slowest read held back the chart that was ready first.
/// </summary>
internal static class LandedPanels
{
    /// <summary>Awaits <paramref name="read"/>, then runs <paramref name="draw"/> with its result. Nothing else is awaited.</summary>
    public static async Task DrawAsync<T>(Task<T> read, Action<T> draw) => draw(await read);

    /// <summary>The same for a panel that needs two reads (a chart and the discontinuity markers it is marked with).</summary>
    public static async Task DrawAsync<T1, T2>(Task<T1> read, Task<T2> alsoRead, Action<T1, T2> draw)
    {
        var first = await read;
        draw(first, await alsoRead);
    }
}
