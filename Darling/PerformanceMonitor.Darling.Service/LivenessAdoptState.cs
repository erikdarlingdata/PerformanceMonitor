/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Where the retention pass's adopt step is in each liveness table, and how it is sized. The adopt step gives a row with
/// no liveness row one (<see cref="PerformanceMonitor.Darling.Storage.LivenessAdoptSlice"/>), in keyset slices of the
/// table's key, for at most <see cref="Budget"/> of slice run time per table per pass. A pass that stops on that budget
/// leaves its cursor here, and the next pass goes on from it, so the whole key is covered over several passes. A pass that
/// reaches the end of the keys clears the cursor, and the next one starts at the first key again, unless the cycle adopted
/// nothing and the table rests.
///
/// <para>The worker owns one and hands it to every pass. Its cursors are also kept in the store, in
/// <c>collect.collector_state</c> under the fleet server id (<see cref="CursorStateCollectorName"/>, state key the liveness
/// table), so a restart goes on from the key the last finished pass stopped at. On a large store one pass covers a small
/// part of the key, and the service restarts at every install, so a cursor kept in memory alone would start over at the
/// first key each time and never reach the end. A pass cut short by a service stop writes no cursor, so its slices are run
/// again after the restart. A cursor that cannot be read back, or that does not fit the table's key, starts that table at
/// its first key, and a cursor that cannot be written is tried again by the next pass. Neither fails the table.</para>
///
/// <para>A cycle is the run of passes from the first key to the end of the keys. It counts the rows it adopted across all
/// of its passes, and that count is kept with the cursor, so a restart keeps it too. A cycle that adopted a row is followed
/// by the next cycle at once: the row was written with the insert trigger off, and so may others behind the cursor. A cycle
/// that adopted nothing is followed by a rest of <see cref="DefaultRest"/>: the time the cycle ended is kept in the
/// cursor's row in place of a cursor, and no pass of that table runs a slice until the rest is over. A rest that cannot be
/// read back is no rest, and a rest that cannot be written is tried again by the next pass.</para>
///
/// <para>A slice that runs into its command timeout halves the next slice of that table, down to
/// <see cref="SliceKeysFloor"/>, and a slice that finishes in under a quarter of the timeout doubles it, up to
/// <see cref="SliceKeys"/>. The size is kept here from pass to pass, in memory only: a restart starts every table at
/// <see cref="SliceKeys"/> again, and a store that needs small slices times its way back down, one timed-out slice per
/// halving.</para>
/// </summary>
public sealed class LivenessAdoptState
{
    /// <summary>
    /// The keys one slice reads, and the most a slice grows back to. A slice reads this many entries of the source table's
    /// primary key and of the liveness table's, each as one range, so its cost is two index range reads of this many keys.
    /// </summary>
    internal const int DefaultSliceKeys = 50_000;

    /// <summary>The fewest keys a slice shrinks to. A slice that times out at this size is tried again at this size.</summary>
    internal const int DefaultSliceKeysFloor = 1_000;

    /// <summary>
    /// The slice run time one table's adopt may use in one pass. The time a slice's own statements take counts, and the
    /// drain's waits and pauses between slices do not.
    /// </summary>
    internal static readonly TimeSpan DefaultBudget = TimeSpan.FromSeconds(60);

    /// <summary>The command timeout of each statement of a slice, in seconds: a third of <see cref="DefaultBudget"/>.</summary>
    internal const int DefaultSliceTimeoutSeconds = 20;

    /// <summary>The <c>collector_name</c> of the cursor rows in <c>collect.collector_state</c>, whose state key is the liveness table.</summary>
    internal const string CursorStateCollectorName = "retention_liveness_adopt";

    /// <summary>
    /// How long a table rests after a cycle that adopted no row, before its next cycle starts. A cycle reads both primary keys
    /// of the table from end to end, and a row is without a liveness row only when it was written with the insert trigger off
    /// (a restore that disables triggers, a session in replica mode), which is rare, so a cycle between two such writes finds
    /// nothing and costs the store a full read of two large indexes. A row written with the trigger off during a rest is
    /// adopted within the rest plus one cycle, and until then the prune cannot see it, so it is only kept longer than its
    /// retention and nothing is lost. A week keeps that delay short against the retention, and a cycle that adopted a row
    /// starts the next cycle at once, so one such write is followed up without waiting out a rest.
    /// </summary>
    internal static readonly TimeSpan DefaultRest = TimeSpan.FromDays(7);

    private readonly object _gate = new();
    private readonly Dictionary<string, TableState> _tables = new(StringComparer.Ordinal);
    private readonly Func<double> _secondsClock;
    private readonly Func<DateTime> _utcClock;

    public LivenessAdoptState()
        : this(DefaultSliceKeys, DefaultSliceKeysFloor, DefaultBudget, DefaultSliceTimeoutSeconds, keepsCursorInStore: true)
    {
    }

    /// <summary>
    /// The sizes and the clocks are a test's to set, so a live test covers several passes, a shrunk slice with a table of
    /// a few rows, and a rest of days without waiting. <paramref name="secondsClock"/> measures a slice's run time and
    /// <paramref name="utcClock"/> dates a rest. The worker uses the parameterless constructor, which keeps its cursors in
    /// the store. Any other state keeps them in memory only unless <paramref name="keepsCursorInStore"/> says otherwise.
    /// </summary>
    internal LivenessAdoptState(
        int sliceKeys, int sliceKeysFloor, TimeSpan budget, int sliceTimeoutSeconds, Func<double>? secondsClock = null,
        bool keepsCursorInStore = false, Func<DateTime>? utcClock = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sliceKeysFloor, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(sliceKeys, sliceKeysFloor);
        ArgumentOutOfRangeException.ThrowIfLessThan(sliceTimeoutSeconds, 1);
        SliceKeys = sliceKeys;
        SliceKeysFloor = sliceKeysFloor;
        Budget = budget;
        SliceTimeoutSeconds = sliceTimeoutSeconds;
        KeepsCursorInStore = keepsCursorInStore;
        _secondsClock = secondsClock ?? (() => Stopwatch.GetTimestamp() / (double)Stopwatch.Frequency);
        _utcClock = utcClock ?? (() => DateTime.UtcNow);
    }

    /// <summary>The keys a slice of a table reads until a timeout shrinks it, and the most it grows back to.</summary>
    internal int SliceKeys { get; }

    /// <summary>The fewest keys a slice shrinks to.</summary>
    internal int SliceKeysFloor { get; }

    /// <summary>The slice run time one table's adopt may use in one pass.</summary>
    internal TimeSpan Budget { get; }

    /// <summary>The command timeout of each statement of a slice, in seconds.</summary>
    internal int SliceTimeoutSeconds { get; }

    /// <summary>Whether the cursors are read from and written to <c>collect.collector_state</c> as well as held here.</summary>
    internal bool KeepsCursorInStore { get; }

    /// <summary>Whether the table's cursor has been read back from the store since this state was made.</summary>
    internal bool CursorLoaded(string livenessTable)
    {
        lock (_gate)
        {
            return _tables.TryGetValue(livenessTable, out var table) && table.Loaded;
        }
    }

    /// <summary>
    /// Records where the adopt is, as read back from the store (<see cref="AdoptProgress.Start"/>: start at the first key,
    /// no rest), once per table.
    /// </summary>
    internal void NoteProgressLoaded(string livenessTable, AdoptProgress progress)
    {
        lock (_gate)
        {
            var table = TableOf(livenessTable);
            if (!table.Loaded)
            {
                table.Loaded = true;
                table.Cursor = progress.Cursor;
                table.CycleAdopted = progress.CycleAdopted;
                table.RestStartedUtc = progress.RestStartedUtc;
            }
        }
    }

    /// <summary>Where the adopt of <paramref name="livenessTable"/> is now, as <see cref="EncodeProgress"/> writes it.</summary>
    internal AdoptProgress ProgressOf(string livenessTable)
    {
        lock (_gate)
        {
            return _tables.TryGetValue(livenessTable, out var table)
                ? new AdoptProgress(table.Cursor, table.CycleAdopted, table.RestStartedUtc)
                : AdoptProgress.Start;
        }
    }

    /// <summary>
    /// When the rest of <paramref name="livenessTable"/> is over, or null when the table is not resting: its last cycle
    /// adopted a row or it has none, or the rest is over. A rest dated after now is not a rest, because a clock that went
    /// back, or a value that is not a time this host wrote, must not keep a table from its cycle.
    /// </summary>
    internal DateTime? RestEndsUtc(string livenessTable)
    {
        lock (_gate)
        {
            if (!_tables.TryGetValue(livenessTable, out var table) || table.RestStartedUtc is not { } started)
            {
                return null;
            }

            var now = UtcNow();
            return now >= started && now < started + DefaultRest ? started + DefaultRest : null;
        }
    }

    /// <summary>
    /// Whether the store holds less than this state does for <paramref name="livenessTable"/>: a pass changed it and the write
    /// did not go through, so the next pass writes it, a resting pass included.
    /// </summary>
    internal bool WritePending(string livenessTable)
    {
        lock (_gate)
        {
            return _tables.TryGetValue(livenessTable, out var table) && table.WritePending;
        }
    }

    /// <summary>Records that the store holds what this state holds for <paramref name="livenessTable"/>.</summary>
    internal void NoteWritten(string livenessTable)
    {
        lock (_gate)
        {
            TableOf(livenessTable).WritePending = false;
        }
    }

    /// <summary>
    /// The cursor's text form for <c>collect.collector_state</c>: a JSON array with one tagged string per key column
    /// (<c>x:</c> hex bytes, <c>i:</c> integer, <c>l:</c> bigint, <c>s:</c> text). An empty string is no cursor. Null when a
    /// key value has a type this form does not hold, and then the cursor is not written.
    /// </summary>
    internal static string? EncodeCursor(IReadOnlyList<object>? cursor)
    {
        if (cursor is null)
        {
            return string.Empty;
        }

        return EncodeCursorParts(cursor) is { } parts ? JsonSerializer.Serialize(parts) : null;
    }

    private static string[]? EncodeCursorParts(IReadOnlyList<object> cursor)
    {
        var parts = new string[cursor.Count];
        for (var i = 0; i < cursor.Count; i++)
        {
            switch (cursor[i])
            {
                case byte[] bytes:
                    parts[i] = "x:" + Convert.ToHexString(bytes);
                    break;
                case int number:
                    parts[i] = "i:" + number.ToString(CultureInfo.InvariantCulture);
                    break;
                case long number:
                    parts[i] = "l:" + number.ToString(CultureInfo.InvariantCulture);
                    break;
                case string text:
                    parts[i] = "s:" + text;
                    break;
                default:
                    return null;
            }
        }

        return parts;
    }

    /// <summary>
    /// The text <see cref="DecodeProgress"/> reads back, for the cursor's row in <c>collect.collector_state</c>. A table
    /// at its first key holds an empty string, a table part way through a cycle that has adopted nothing holds its cursor as
    /// <see cref="EncodeCursor"/> writes it, and a cycle that has adopted rows adds one last part, <c>a:</c> and the count.
    /// A resting table holds one part, <c>r:</c> and the time its last cycle ended as a round-trip UTC time. Null when a key
    /// value has a type the form does not hold, and then nothing is written.
    ///
    /// <para>An older build reads the cursor with <see cref="DecodeCursor"/> alone, which takes exactly one part per key
    /// column, each with a tag it knows. The last part of a cycle that adopted rows, and the part of a rest, fail that, so an
    /// older build reads them as no cursor and starts the table at its first key, which is no rest and the cycle the older
    /// build always ran. A cursor of a cycle that adopted nothing is the older form as it was.</para>
    /// </summary>
    internal static string? EncodeProgress(AdoptProgress progress)
    {
        if (progress.RestStartedUtc is { } restStarted)
        {
            return JsonSerializer.Serialize(new[] { RestTag + restStarted.ToString("O", CultureInfo.InvariantCulture) });
        }

        if (progress.Cursor is null)
        {
            return string.Empty;
        }

        if (progress.CycleAdopted <= 0)
        {
            return EncodeCursor(progress.Cursor);
        }

        if (EncodeCursorParts(progress.Cursor) is not { } parts)
        {
            return null;
        }

        return JsonSerializer.Serialize(parts.Append(AdoptedTag + progress.CycleAdopted.ToString(CultureInfo.InvariantCulture)).ToArray());
    }

    /// <summary>
    /// What <see cref="EncodeProgress"/> wrote, or <see cref="AdoptProgress.Start"/> for no value, text that is not that
    /// form, a cursor whose column count is not <paramref name="keyColumnCount"/>, or a rest whose time cannot be read.
    /// </summary>
    internal static AdoptProgress DecodeProgress(string? text, int keyColumnCount)
    {
        if (string.IsNullOrEmpty(text))
        {
            return AdoptProgress.Start;
        }

        string[]? parts;
        try
        {
            parts = JsonSerializer.Deserialize<string[]>(text);
        }
        catch (JsonException)
        {
            return AdoptProgress.Start;
        }

        if (parts is null)
        {
            return AdoptProgress.Start;
        }

        if (parts.Length == 1 && parts[0] is { } rest && rest.StartsWith(RestTag, StringComparison.Ordinal))
        {
            return DateTime.TryParseExact(
                    rest[RestTag.Length..], "O", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var started)
                && started.Kind == DateTimeKind.Utc
                ? new AdoptProgress(null, 0, started)
                : AdoptProgress.Start;
        }

        var adopted = 0L;
        if (parts.Length == keyColumnCount + 1 && parts[^1] is { } last && last.StartsWith(AdoptedTag, StringComparison.Ordinal))
        {
            if (!long.TryParse(last[AdoptedTag.Length..], NumberStyles.None, CultureInfo.InvariantCulture, out adopted) || adopted < 1)
            {
                return AdoptProgress.Start;
            }

            parts = parts[..keyColumnCount];
        }

        return DecodeCursorParts(parts, keyColumnCount) is { } cursor ? new AdoptProgress(cursor, adopted, null) : AdoptProgress.Start;
    }

    /// <summary>The tag of the part that holds the rows a cycle has adopted so far.</summary>
    private const string AdoptedTag = "a:";

    /// <summary>The tag of the part that holds the time a cycle that adopted nothing ended.</summary>
    private const string RestTag = "r:";

    /// <summary>
    /// The cursor <see cref="EncodeCursor"/> wrote, or null (start at the first key) for no cursor, text that is not that
    /// form, or a cursor whose column count is not <paramref name="keyColumnCount"/>.
    /// </summary>
    internal static IReadOnlyList<object>? DecodeCursor(string? text, int keyColumnCount)
    {
        if (string.IsNullOrEmpty(text))
        {
            return null;
        }

        string[]? parts;
        try
        {
            parts = JsonSerializer.Deserialize<string[]>(text);
        }
        catch (JsonException)
        {
            return null;
        }

        return DecodeCursorParts(parts, keyColumnCount);
    }

    private static IReadOnlyList<object>? DecodeCursorParts(string[]? parts, int keyColumnCount)
    {
        if (parts is null || parts.Length != keyColumnCount)
        {
            return null;
        }

        var key = new object[parts.Length];
        for (var i = 0; i < parts.Length; i++)
        {
            var part = parts[i];
            if (part is null || part.Length < 2 || part[1] != ':')
            {
                return null;
            }

            var value = part[2..];
            switch (part[0])
            {
                case 'x':
                    try
                    {
                        key[i] = Convert.FromHexString(value);
                    }
                    catch (FormatException)
                    {
                        return null;
                    }

                    break;
                case 'i' when int.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var number):
                    key[i] = number;
                    break;
                case 'l' when long.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var number):
                    key[i] = number;
                    break;
                case 's':
                    key[i] = value;
                    break;
                default:
                    return null;
            }
        }

        return key;
    }

    /// <summary>The clock a slice's run time is measured on, in seconds.</summary>
    internal double NowSeconds => _secondsClock();

    /// <summary>The upper key of the last slice of <paramref name="livenessTable"/> that ran, or null at the first key.</summary>
    internal IReadOnlyList<object>? CursorOf(string livenessTable)
    {
        lock (_gate)
        {
            return _tables.TryGetValue(livenessTable, out var table) ? table.Cursor : null;
        }
    }

    /// <summary>The keys the next slice of <paramref name="livenessTable"/> reads.</summary>
    internal int SliceKeysOf(string livenessTable)
    {
        lock (_gate)
        {
            return _tables.TryGetValue(livenessTable, out var table) ? table.SliceKeys : SliceKeys;
        }
    }

    /// <summary>
    /// Records a slice that ran: the cursor moves to <paramref name="upperKey"/>, or back to the first key when it is null
    /// (the slice reached the end of the keys), <paramref name="adopted"/> joins the rows its cycle has adopted, and the next
    /// slice is sized by how long this one took. A slice that reaches the end of the keys ends the cycle: the table rests
    /// from now when the cycle adopted nothing, and its next cycle starts at the next pass when it adopted a row.
    /// </summary>
    internal void NoteSliceRan(string livenessTable, IReadOnlyList<object>? upperKey, double sliceSeconds, long adopted = 0)
    {
        lock (_gate)
        {
            var table = TableOf(livenessTable);
            table.Cursor = upperKey;
            table.CycleAdopted += adopted;
            if (upperKey is null)
            {
                table.RestStartedUtc = table.CycleAdopted == 0 ? UtcNow() : null;
                table.CycleAdopted = 0;
            }
            else
            {
                table.RestStartedUtc = null;
            }

            table.WritePending = true;
            table.SliceKeys = NextSliceKeys(table.SliceKeys, timedOut: false, sliceSeconds, SliceTimeoutSeconds, SliceKeysFloor, SliceKeys);
        }
    }

    /// <summary>The wall clock as a UTC time, whatever kind the clock reports.</summary>
    private DateTime UtcNow()
    {
        var now = _utcClock();
        return now.Kind switch
        {
            DateTimeKind.Utc => now,
            DateTimeKind.Local => now.ToUniversalTime(),
            _ => DateTime.SpecifyKind(now, DateTimeKind.Utc),
        };
    }

    /// <summary>Records a slice that ran into its command timeout: the cursor stays, and the next slice is half the size.</summary>
    internal void NoteSliceTimedOut(string livenessTable)
    {
        lock (_gate)
        {
            var table = TableOf(livenessTable);
            table.SliceKeys = NextSliceKeys(table.SliceKeys, timedOut: true, SliceTimeoutSeconds, SliceTimeoutSeconds, SliceKeysFloor, SliceKeys);
        }
    }

    /// <summary>
    /// The size of the slice after one of <paramref name="sliceKeys"/> keys: half after a timeout, double after a slice that
    /// took under a quarter of <paramref name="sliceTimeoutSeconds"/>, the same otherwise, within
    /// [<paramref name="floor"/>, <paramref name="ceiling"/>]. A quarter, so a slice twice the size still finishes in under
    /// half the timeout at the same rate.
    /// </summary>
    internal static int NextSliceKeys(int sliceKeys, bool timedOut, double sliceSeconds, int sliceTimeoutSeconds, int floor, int ceiling)
    {
        if (timedOut)
        {
            return Math.Clamp(sliceKeys / 2, floor, ceiling);
        }

        if (sliceSeconds < sliceTimeoutSeconds / 4.0)
        {
            return (int)Math.Clamp((long)sliceKeys * 2, floor, ceiling);
        }

        return Math.Clamp(sliceKeys, floor, ceiling);
    }

    private TableState TableOf(string livenessTable)
    {
        if (!_tables.TryGetValue(livenessTable, out var table))
        {
            table = new TableState { SliceKeys = SliceKeys };
            _tables[livenessTable] = table;
        }

        return table;
    }

    /// <summary>
    /// Where the adopt of one liveness table is: the cursor of the cycle under way (null at the first key), the rows that
    /// cycle has adopted so far, and when its last cycle ended with nothing adopted, while the table rests (null otherwise).
    /// A table that rests has no cursor and no adopted rows.
    /// </summary>
    internal sealed record AdoptProgress(IReadOnlyList<object>? Cursor, long CycleAdopted, DateTime? RestStartedUtc)
    {
        /// <summary>The first key of a new cycle, no rows adopted, no rest.</summary>
        public static readonly AdoptProgress Start = new(null, 0, null);
    }

    private sealed class TableState
    {
        public IReadOnlyList<object>? Cursor { get; set; }

        public long CycleAdopted { get; set; }

        public DateTime? RestStartedUtc { get; set; }

        public bool WritePending { get; set; }

        public bool Loaded { get; set; }

        public int SliceKeys { get; set; }
    }
}
