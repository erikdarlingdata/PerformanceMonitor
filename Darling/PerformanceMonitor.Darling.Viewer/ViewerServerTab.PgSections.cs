/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The PostgreSQL tabs' sections start together, each draws when its rows arrive, and one that fails says so on its own panel.</summary>
public partial class ViewerServerTab
{
    /// <summary>How many sections read at once.</summary>
    internal const int PgSectionWidth = 4;

    /// <summary><paramref name="Reads"/> is how many store reads the section declares to have in flight at once.</summary>
    internal sealed record PgSection(Func<Task> Load, Action<Exception> Failed, int Reads = 1);

    /// <summary>Runs the sections in list order, at most <see cref="PgSectionWidth"/> at a time and with no more than
    /// <see cref="ViewerReadFanOut.MaxConcurrentReads"/> declared reads between them, since a read past the pool's size waits for a connection (#12941).
    /// A cancelled load throws and reports no section.</summary>
    internal static async Task RunPgSectionsAsync(IReadOnlyList<PgSection> sections)
    {
        var cancel = ViewerReadScope.Current;
        using var readFanOut = ViewerReadFanOut.Of(PgSectionWidth);
        using var gate = new SemaphoreSlim(PgSectionWidth);
        var readLimit = ViewerReadFanOut.MaxConcurrentReads;
        using var readSlots = new SemaphoreSlim(readLimit);
        /* One section at a time collects its slots, so two cannot each hold half of what they need. */
        using var turn = new SemaphoreSlim(1);

        async Task RunAsync(PgSection section)
        {
            await gate.WaitAsync(cancel);
            var held = 0;
            try
            {
                await turn.WaitAsync(cancel);
                try
                {
                    for (var reads = Math.Min(section.Reads, readLimit); held < reads; held++)
                    {
                        await readSlots.WaitAsync(cancel);
                    }
                }
                finally
                {
                    turn.Release();
                }

                cancel.ThrowIfCancellationRequested();
                await section.Load();
            }
            catch (Exception ex) when (!cancel.IsCancellationRequested)
            {
                section.Failed(ex);
            }
            finally
            {
                if (held > 0)
                {
                    readSlots.Release(held);
                }

                gate.Release();
            }
        }

        await Task.WhenAll(sections.Select(RunAsync).ToList());
        cancel.ThrowIfCancellationRequested();
    }

    /// <summary>A section that draws trend charts. After a failed read its charts are empty, so none keeps an earlier range (#13525).</summary>
    private PgSection TrendSection(string name, TextBlock note, Panel host, int reads, Func<Task> load, params DataGrid[] grids)
    {
        var section = Section(name, note, reads, load, grids);
        return section with
        {
            Failed = failure =>
            {
                ClearPgTrendCharts(host);
                section.Failed(failure);
            },
        };
    }

    /// <summary>Each section's note with the banners that say where its data starts. A failed read hides them, since they describe the range before (#13998).</summary>
    private (TextBlock Note, TextBlock Banner)[] PgDataStartBanners() =>
    [
        (PgSessionStatesNote, PgSessionStatesDataStartBanner),
        (PgSessionStatesNote, PgXminDataStartBanner),
        (PgSessionStatesNote, PgAutovacuumDataStartBanner),
        (PgTableBloatNote, PgTableBloatDataStartBanner),
        (PgTableBloatNote, PgIndexUsageDataStartBanner),
        (PgDatabasesNote, PgDatabasesDataStartBanner),
        (PgStatementsNote, PgStatementsDataStartBanner),
        (PgBlockingNote, PgBlockingDataStartBanner),
        (PgLockStatsNote, PgLockStatsDataStartBanner),
        (PgFunctionStatsNote, PgFunctionStatsDataStartBanner),
        (PgKernelStatsNote, PgKernelStatsDataStartBanner),
        (PgCapturedPlansNote, PgCapturedPlansDataStartBanner),
        (PgDeadlocksNote, PgDeadlocksDataStartBanner),
        (PgLogEventsNote, PgLogEventsDataStartBanner),
        (PgInstanceEventsNote, PgInstanceEventsDataStartBanner),
        (PgConfigChangesNote, PgConfigChangesDataStartBanner),
        (PgSchemaChangesNote, PgSchemaChangesDataStartBanner),
        (PgCpuNote, PgCpuDataStartBanner),
        (PgWaitsNote, PgWaitStatsDataStartBanner),
        (PgWaitSamplingNote, PgWaitSamplingDataStartBanner),
        (PgIoNote, PgIoStatsDataStartBanner),
        (PgWriteStatsNote, PgWriteStatsDataStartBanner),
        (PgReplicationStatsNote, PgReplicationStatsDataStartBanner),
        (PgProgressNote, PgProgressDataStartBanner),
        (PgConnectionTrendNote, PgConnectionsDataStartBanner),
        (PgSessionEndingsNote, PgSessionEndingsDataStartBanner),
        (PgBouncerNote, PgBouncerDataStartBanner),
    ];

    private PgSection Section(string name, TextBlock note, Func<Task> load, params DataGrid[] grids) =>
        Section(name, note, 1, load, grids);

    private PgSection Section(string name, TextBlock note, int reads, Func<Task> load, params DataGrid[] grids) =>
        new(load, Reads: reads, Failed: failure =>
        {
            foreach (var grid in grids)
            {
                grid.ItemsSource = null;
            }

            /* #12943: the failure is written on one note, so a load's other notes must not keep the earlier range's sentence. */
            TextBlock[] others = note == PgSessionStatesNote
                ? [PgXminNote, PgAutovacuumNote, PgWraparoundNote, PgWraparoundTablesNote, PgPlanCaptureNote]
                : note == PgTableBloatNote ? [PgIndexUsageNote] : [];
            foreach (var other in others)
            {
                ShowNote(other, new PanelNoteText(string.Empty, null));
            }

            foreach (var (_, banner) in PgDataStartBanners().Where(b => b.Note == note))
            {
                banner.Visibility = Visibility.Collapsed;
            }

            var text = ViewerRefreshFailure.Report($"{_server.DisplayName}: PostgreSQL {name}", null, 0, failure, hasRange: true);
            /* The Overview note is shared by two sections, so a second failure is added to the first. */
            var earlier = note == PgOverviewNote && note.Text != ViewerPostgresTabs.NoteFor("overview") ? note.Text + " " : "";
            ShowNote(note, new PanelNoteText(earlier + text, null));
            note.Visibility = Visibility.Visible;
            _partialFailureText ??= text;
        });
}
