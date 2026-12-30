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
using PerformanceMonitor.Ui;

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

    /// <summary>The grids of each section with the note and the data-start banner over them (#13998, #14126). A failed read writes its
    /// reason on <c>Section</c> and takes the section's other texts away. A picked range takes those of a grid that says "Loading...".</summary>
    internal IReadOnlyList<(TextBlock Section, GridTexts Texts)> PgGridTexts() => _pgGridTexts ??=
    [
        PgTexts(PgSessionStatesNote, PgSessionStatesDataStartBanner, PgSessionStatesGrid),
        (PgSessionStatesNote, new GridTexts([PgXminHorizonGrid], PgXminDataStartBanner, PgXminNote)),
        (PgSessionStatesNote, new GridTexts([PgAutovacuumGrid], PgAutovacuumDataStartBanner, PgAutovacuumNote)),
        (PgSessionStatesNote, new GridTexts([PgWraparoundGrid], null, PgWraparoundNote)),
        (PgSessionStatesNote, new GridTexts([PgWraparoundTablesGrid], null, PgWraparoundTablesNote)),
        (PgSessionStatesNote, new GridTexts([PgPlanCaptureGrid], null, PgPlanCaptureNote)),
        PgTexts(PgTableBloatNote, PgTableBloatDataStartBanner, PgTableBloatGrid),
        (PgTableBloatNote, new GridTexts([PgIndexUsageGrid], PgIndexUsageDataStartBanner, PgIndexUsageNote)),
        PgTexts(PgDatabasesNote, PgDatabasesDataStartBanner, PgDatabaseStatsGrid),
        PgTexts(PgStatementsNote, PgStatementsDataStartBanner, PgTopQueriesGrid, PgTopFingerprintsGrid),
        PgTexts(PgBlockingNote, PgBlockingDataStartBanner, PgBlockingChainsGrid, PgBlockingCyclesGrid),
        PgTexts(PgLockStatsNote, PgLockStatsDataStartBanner, PgLockStatsGrid),
        PgTexts(PgFunctionStatsNote, PgFunctionStatsDataStartBanner, PgFunctionStatsGrid),
        PgTexts(PgKernelStatsNote, PgKernelStatsDataStartBanner, PgKernelStatsGrid),
        PgTexts(PgCapturedPlansNote, PgCapturedPlansDataStartBanner, PgCapturedPlansGrid),
        PgTexts(PgDeadlocksNote, PgDeadlocksDataStartBanner, PgDeadlocksGrid),
        PgTexts(PgLogEventsNote, PgLogEventsDataStartBanner, PgLogEventsGrid),
        PgTexts(PgInstanceEventsNote, PgInstanceEventsDataStartBanner, PgInstanceEventsGrid),
        PgTexts(PgConfigChangesNote, PgConfigChangesDataStartBanner, PgConfigChangesGrid),
        PgTexts(PgSchemaChangesNote, PgSchemaChangesDataStartBanner, PgSchemaChangesGrid),
        PgTexts(PgCpuNote, PgCpuDataStartBanner, PgCpuGrid),
        PgTexts(PgWaitsNote, PgWaitStatsDataStartBanner, PgWaitStatsGrid),
        PgTexts(PgWaitSamplingNote, PgWaitSamplingDataStartBanner, PgWaitSamplingGrid, PgWaitInsightsGrid),
        PgTexts(PgIoNote, PgIoStatsDataStartBanner, PgIoStatsGrid),
        PgTexts(PgWriteStatsNote, PgWriteStatsDataStartBanner, PgWriteStatsGrid),
        PgTexts(PgReplicationStatsNote, PgReplicationStatsDataStartBanner, PgReplicationStatsGrid),
        PgTexts(PgProgressNote, PgProgressDataStartBanner, PgProgressGrid),
        PgTexts(PgConnectionTrendNote, PgConnectionsDataStartBanner),
        PgTexts(PgSessionEndingsNote, PgSessionEndingsDataStartBanner, PgSessionEndingsGrid),
        PgTexts(PgBouncerNote, PgBouncerDataStartBanner, PgBouncerPoolsGrid),
        PgTexts(PgBouncerPoolsNote, null, PgBouncerPoolsGrid),
        PgTexts(PgBouncerTrafficNote, null, PgBouncerTrafficGrid),
        PgTexts(PgBouncerClientsNote, null, PgBouncerClientsGrid),
        PgTexts(PgBouncerConsoleNote, null, PgBouncerConsoleGrid),
        PgTexts(PgConnectionsNote, null, PgConnectionsGrid),
        PgTexts(PgExtensionsNote, null, PgExtensionsGrid),
        (PgExtensionsNote, new GridTexts([PgExtensionCensusGrid], null, PgExtensionCensusNote)),
        PgTexts(PgHostStatsNote, null, PgHostStatsGrid),
        PgTexts(PgLogSummaryNote, null, PgLogSummaryGrid),
        PgTexts(PgInstanceSignalsNote, null, PgInstanceSignalsGrid),
        PgTexts(PgInstanceClusterNote, null, PgInstanceClusterGrid),
        PgTexts(PgAutovacuumWorkersNote, null, PgAutovacuumWorkersGrid),
        PgTexts(PgVacuumAdviceNote, null, PgVacuumAdviceGrid),
        PgTexts(PgSlruNote, null, PgSlruGrid),
        PgTexts(PgBufferUsageNote, null, PgBufferUsageGrid),
        PgTexts(PgPatroniNote, null, PgPatroniGrid),
        (PgPatroniNote, new GridTexts([PgPatroniPromotionsGrid], null, PgPatroniPromotionsNote)),
        PgTexts(PgReplicationNote, null, PgReplicationSlotsGrid),
        PgTexts(PgSubscriptionsNote, null, PgSubscriptionsGrid),
        PgTexts(PgColumnStatsNote, null, PgColumnStatsGrid),
        PgTexts(PgIndexBloatNote, null, PgIndexBloatGrid),
        PgTexts(PgPredicateStatsNote, null, PgPredicateStatsGrid),
        PgTexts(PgIndexCandidatesNote, null, PgIndexCandidatesGrid),
        PgTexts(PgCapacityForecastNote, null, PgCapacityForecastGrid, PgDatabaseGrowthGrid),
        PgTexts(PgSequenceCapacityNote, null, PgSequenceCapacityGrid),
        PgTexts(PgIndexGapsNote, null, PgIndexGapsGrid),
        PgTexts(PgDiskUsageNote, null, PgDiskUsageGrid),
        PgTexts(PgCronJobsNote, null, PgCronJobsGrid),
    ];

    private IReadOnlyList<(TextBlock Section, GridTexts Texts)>? _pgGridTexts;

    private static (TextBlock Section, GridTexts Texts) PgTexts(TextBlock note, TextBlock? banner, params DataGrid[] grids) =>
        (note, new GridTexts(grids, banner, note));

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
            foreach (var (_, texts) in PgGridTexts().Where(row => row.Section == note))
            {
                if (texts.Banner is not null)
                {
                    texts.Banner.Visibility = Visibility.Collapsed;
                }

                if (texts.Note is not null && texts.Note != note)
                {
                    ShowNote(texts.Note, new PanelNoteText(string.Empty, null));
                }
            }

            var text = ViewerRefreshFailure.Report($"{_server.DisplayName}: PostgreSQL {name}", null, 0, failure, hasRange: true);
            /* The Overview note is shared by two sections, so a second failure is added to the first. */
            var earlier = note == PgOverviewNote && note.Text != ViewerPostgresTabs.NoteFor("overview") ? note.Text + " " : "";
            ShowNote(note, new PanelNoteText(earlier + text, null));
            note.Visibility = Visibility.Visible;
            _partialFailureText ??= text;
        });
}
