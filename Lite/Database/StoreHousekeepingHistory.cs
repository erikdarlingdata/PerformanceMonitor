/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>One thing Lite's housekeeping did, or failed to do, to its own store (#8788).</summary>
/// <param name="TimeUtc">When the pass ended.</param>
/// <param name="Kind">A <see cref="StoreHousekeepingHistory"/> Kind constant.</param>
/// <param name="Outcome">A <see cref="StoreHousekeepingHistory"/> Outcome constant.</param>
/// <param name="Rows">Rows moved to the archive, when the pass moves rows.</param>
/// <param name="Files">Archive files written, or deleted by retention.</param>
/// <param name="UsedMb">Store data at pass start, in MB. Null when unreadable.</param>
/// <param name="Message">A failure's error text, or a note on an incomplete pass.</param>
/// <param name="Count">Identical passes this entry stands for (<see cref="StoreHousekeepingHistory.Record"/>).</param>
/// <param name="Compaction">Set only on a <see cref="StoreHousekeepingHistory.KindCompaction"/> entry (#9422).</param>
public sealed record StoreHousekeepingEvent(
    DateTime TimeUtc,
    string Kind,
    string Outcome,
    long? Rows = null,
    int? Files = null,
    double? UsedMb = null,
    string? Message = null,
    int Count = 1,
    CompactionPassDetail? Compaction = null);

/// <summary>
/// One Parquet compaction pass that merged, re-cut or failed (#9422, #9424). Figures are for that pass alone.
/// </summary>
/// <param name="StartUtc">When the pass started. The entry's time is when it ended.</param>
/// <param name="Seconds">How long the pass ran.</param>
/// <param name="GroupsMerged">Month or day groups whose merged files replaced their inputs.</param>
/// <param name="FilesIn">Archive files the merges read and removed.</param>
/// <param name="FilesOut">Archive files the merges wrote.</param>
/// <param name="BytesIn">Bytes of the files read.</param>
/// <param name="BytesOut">Bytes of the files written.</param>
/// <param name="SortedAtSmallGroupBatches">Batches that ran out of memory sorting and were re-sorted in smaller row groups.</param>
/// <param name="UnsortedFallbackBatches">Batches that ran out of memory even then and were written unsorted.</param>
/// <param name="FilesRecut">Files the one-time re-cut rewrote sorted by server.</param>
/// <param name="RecutSkippedLiveJournal">Re-cut files whose swap journal was still live.</param>
/// <param name="RecutSkippedTimeBudget">Re-cut files left for the next pass by the time budget.</param>
/// <param name="RecutSkips">Files the re-cut left alone, by <c>ArchiveService.RecutSkipReason</c> name. Zeros are absent.</param>
/// <param name="ViewRebuildMs">Milliseconds rebuilding the archive views after the swaps.</param>
/// <param name="ProcessPeakWorkingSetBytes">Peak working set of the whole Lite process, so collection and UI included.</param>
/// <param name="DuckDbPeakMemoryBytes">Peak <c>duckdb_memory()</c> on the merge connections. Null when not sampled.</param>
/// <param name="MemorySource">Where the two memory figures came from, in words.</param>
/// <param name="RecutSkippedTimeBudgetIsLowerBound">True when counting <paramref name="RecutSkippedTimeBudget"/> hit its
/// time cap, so it is a minimum.</param>
public sealed record CompactionPassDetail(
    DateTime StartUtc,
    double Seconds,
    int GroupsMerged = 0,
    int FilesIn = 0,
    int FilesOut = 0,
    long BytesIn = 0,
    long BytesOut = 0,
    int SortedAtSmallGroupBatches = 0,
    int UnsortedFallbackBatches = 0,
    int FilesRecut = 0,
    int RecutSkippedLiveJournal = 0,
    int RecutSkippedTimeBudget = 0,
    Dictionary<string, int>? RecutSkips = null,
    long ViewRebuildMs = 0,
    long? ProcessPeakWorkingSetBytes = null,
    long? DuckDbPeakMemoryBytes = null,
    string? MemorySource = null,
    bool RecutSkippedTimeBudgetIsLowerBound = false);

/// <summary>
/// Lite's last <see cref="MaxEvents"/> archive, size reset and retention outcomes (#8788), in
/// <c>store-health-history.json</c> at the data root.
/// <para>A file, not a table: the size reset deletes <c>monitor.duckdb</c> and restores only
/// <c>ArchiveService.PreservedConfigTables</c>, and a failing store could not record its own failure.</para>
/// <para>No-op, repeated-failure and merge-only passes fold into the newest entry of their kind, raising
/// <see cref="StoreHousekeepingEvent.Count"/> (#9448).</para>
/// <para>Best effort: it must never fail the pass it describes.</para>
/// </summary>
public sealed class StoreHousekeepingHistory
{
    public const string FileName = "store-health-history.json";
    public const int MaxEvents = 200;

    public const string KindArchive = "archive";
    public const string KindSizeReset = "size_reset";
    public const string KindRetention = "retention";
    public const string KindCompaction = "compaction";

    public const string OutcomeOk = "ok";
    public const string OutcomeIncomplete = "incomplete";
    public const string OutcomeFailed = "failed";

    private const string LogSource = "StoreHealth";

    /* One lock for every instance: the archive service, the retention service and the window's reader each hold their own
       object over the same file. */
    private static readonly object s_fileLock = new();

    private static readonly JsonSerializerOptions s_options = new() { WriteIndented = true };

    private readonly string _filePath;

    public StoreHousekeepingHistory(string filePath)
    {
        _filePath = filePath;
    }

    /// <summary>The history file that belongs to a store: beside the database file, in the data root.</summary>
    public static string PathFor(string databasePath) =>
        Path.Combine(Path.GetDirectoryName(databasePath) ?? ".", FileName);

    public string FilePath => _filePath;

    /// <summary>Adds one entry at the head, folding it into the newest entry of its kind when it repeats that one, and trims to
    /// <see cref="MaxEvents"/>. Never throws.</summary>
    public void Record(StoreHousekeepingEvent entry)
    {
        try
        {
            lock (s_fileLock)
            {
                var events = ReadUnlocked();
                var previous = events.FindIndex(e => e.Kind == entry.Kind);
                if (previous >= 0 && Repeats(events[previous], entry))
                {
                    var folded = entry with { Count = events[previous].Count + entry.Count };
                    events.RemoveAt(previous);
                    events.Insert(0, folded);
                }
                else
                {
                    events.Insert(0, entry);
                }

                if (events.Count > MaxEvents)
                {
                    events.RemoveRange(MaxEvents, events.Count - MaxEvents);
                }

                var temp = _filePath + ".tmp";
                File.WriteAllText(temp, JsonSerializer.Serialize(events, s_options));
                File.Move(temp, _filePath, overwrite: true);
            }
        }
        catch (Exception ex)
        {
            AppLogger.Warn(LogSource, $"Could not record the housekeeping history entry: {ex.Message}");
        }
    }

    /// <summary>The history, newest first. Empty when the file is missing or cannot be read.</summary>
    public IReadOnlyList<StoreHousekeepingEvent> Read()
    {
        lock (s_fileLock)
        {
            return ReadUnlocked();
        }
    }

    private List<StoreHousekeepingEvent> ReadUnlocked()
    {
        try
        {
            if (!File.Exists(_filePath))
            {
                return [];
            }

            var events = JsonSerializer.Deserialize<List<StoreHousekeepingEvent>>(File.ReadAllText(_filePath), s_options);
            return events?
                .Where(e => e is not null && !string.IsNullOrEmpty(e.Kind))
                .OrderByDescending(e => e.TimeUtc)
                .ToList() ?? [];
        }
        catch (Exception ex)
        {
            AppLogger.Warn(LogSource, $"Could not read the housekeeping history; it is treated as empty: {ex.Message}");
            return [];
        }
    }

    /// <summary>Whether <paramref name="entry"/> says nothing the newest entry of its kind does not: two passes that did no work,
    /// or two failures with the same message.</summary>
    private static bool Repeats(StoreHousekeepingEvent previous, StoreHousekeepingEvent entry)
    {
        if (previous.Outcome != entry.Outcome)
        {
            return false;
        }

        if (entry.Outcome == OutcomeFailed)
        {
            return string.Equals(previous.Message, entry.Message, StringComparison.Ordinal);
        }

        if (entry.Kind == KindCompaction)
        {
            /* A compaction entry is written only for a pass that merged or re-cut something, so none is idle. The hourly archive
               pass that exported rows is followed by a pass that merges them into the month or day file, and without a fold that
               doubles the rows per hour and the 200 reach back half as far (#9448). A routine pass folds into the newest
               routine one. A pass with anything to read in it (a re-cut, a skip, a retry at 2,048-row groups, an unsorted
               fallback) never folds, so its own figures stay. */
            return entry.Outcome == OutcomeOk && IsRoutineCompaction(previous) && IsRoutineCompaction(entry);
        }

        return entry.Outcome == OutcomeOk
            && (previous.Rows ?? 0) == 0 && (previous.Files ?? 0) == 0
            && (entry.Rows ?? 0) == 0 && (entry.Files ?? 0) == 0;
    }

    /// <summary>A compaction pass that only merged: it re-cut nothing, skipped nothing and needed no smaller row groups or unsorted
    /// fallback (#9448).</summary>
    private static bool IsRoutineCompaction(StoreHousekeepingEvent e) =>
        e.Kind == KindCompaction
        && e.Outcome == OutcomeOk
        && e.Compaction is { } c
        && c.FilesRecut == 0
        && c.RecutSkippedLiveJournal == 0
        && c.RecutSkippedTimeBudget == 0
        && !c.RecutSkippedTimeBudgetIsLowerBound
        && (c.RecutSkips is null || c.RecutSkips.Values.All(n => n == 0))
        && c.SortedAtSmallGroupBatches == 0
        && c.UnsortedFallbackBatches == 0;
}
