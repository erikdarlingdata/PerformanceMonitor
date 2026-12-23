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

    internal sealed record PgSection(Func<Task> Load, Action<Exception> Failed);

    /// <summary>Runs the sections, at most <see cref="PgSectionWidth"/> at a time. A cancelled load throws and reports no section.</summary>
    internal static async Task RunPgSectionsAsync(IReadOnlyList<PgSection> sections)
    {
        var cancel = ViewerReadScope.Current;
        using var readFanOut = ViewerReadFanOut.Of(PgSectionWidth);
        using var gate = new SemaphoreSlim(PgSectionWidth);

        async Task RunAsync(PgSection section)
        {
            await gate.WaitAsync(cancel);
            try
            {
                cancel.ThrowIfCancellationRequested();
                await section.Load();
            }
            catch (Exception ex) when (!cancel.IsCancellationRequested)
            {
                section.Failed(ex);
            }
            finally
            {
                gate.Release();
            }
        }

        await Task.WhenAll(sections.Select(RunAsync).ToList());
        cancel.ThrowIfCancellationRequested();
    }

    private PgSection Section(string name, TextBlock note, Func<Task> load, params DataGrid[] grids) =>
        new(load, failure =>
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

            TextBlock[] banners = note == PgSessionStatesNote
                ? [PgSessionStatesDataStartBanner, PgXminDataStartBanner, PgAutovacuumDataStartBanner]
                : note == PgTableBloatNote ? [PgTableBloatDataStartBanner, PgIndexUsageDataStartBanner] : [];
            foreach (var banner in banners)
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
