/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using ServerClock = PerformanceMonitor.Analysis.Baselines.ServerClock;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>
    /// Whether a finished analysis pass may notify the channels: the master alerts switch AND the analysis family toggle
    /// (#3464: the toggle alone let an INFO card through a fleet-wide mute). The pass runs and persists findings either way.
    /// </summary>
    internal static bool ShouldNotifyAnalysisFindings(DarlingConfig config) =>
        config.Alerts.Enabled && config.Analysis.NotificationsEnabled;

    /// <summary>One same-statement-pileup evaluation for a server, from the newest query_snapshots window alone (#3467,
    /// #2296 deployments have no Query Store). The single NotifyAsync sits under ShouldNotifyAnalysisFindings (#3465). A
    /// store fault costs this cycle only, and the dedup stamp advances only after a successful persist (#2448).</summary>
    private async Task EvaluateSameStatementPileupAsync(
        ServerLoopState server,
        DarlingConfig config,
        AnalysisNotificationService notificationService,
        CancellationToken stoppingToken)
    {
        var runtime = server.Runtime;
        if (runtime is null)
        {
            return;
        }

        try
        {
            /* Window floor: lookback + staleness margin behind "now", so the newest instant's full
               baseline window is covered even when the newest snapshot itself is a few minutes old.
               The detector applies the real staleness rule against the newest instant it finds. */
            var reader = new PgPileupSnapshotReader(_postgres!, _logger);
            var floor = DateTime.UtcNow.AddMinutes(
                -(SameStatementPileupDetector.BaselineLookbackMinutes + SameStatementPileupDetector.StaleSnapshotCutoffMinutes));
            var rows = await reader.ReadWindowAsync(runtime.ServerId, floor, stoppingToken);
            if (rows.Count == 0)
            {
                return;
            }

            /* One evaluation per snapshot instant: the 30-second sweep outpaces the one-minute
               collector, and re-running the detector over an already-evaluated instant would persist
               duplicate occurrence rows for the same evidence. The stamp advances only once the
               instant's OUTCOME is settled — evaluated clean, fully muted, or persisted — never
               before the persist: stamped ahead of InsertFindingsAsync, a transient store fault would
               mark a firing instant "done" and lose its finding for good if the episode cleared
               before the next collector write. Left behind on a fault, the next sweep re-derives the
               same instant instead (the 30-second sweep usually gets its retry in before the
               one-minute collector replaces the instant), and the machinery downstream absorbs the
               replay: a duplicate persist folds onto the same (story_path_hash, incident_id) trail,
               a duplicate notify dies in the incident-keyed cooldown. */
            var latest = DateTime.MinValue;
            foreach (var row in rows)
            {
                if (row.CollectionTime > latest)
                {
                    latest = row.CollectionTime;
                }
            }

            if (latest <= server.LastPileupSnapshotEvaluated)
            {
                return;
            }

            var detections = SameStatementPileupDetector.Evaluate(
                runtime.StorageName, rows, DateTime.UtcNow,
                PerformanceMonitor.Collectors.SnapshotPassReach.Shared.WhenNewestIsPartial(runtime.ServerId)?.ByDatabase(), server.LastPileupSnapshotEvaluated);
            if (detections.Count == 0)
            {
                server.LastPileupSnapshotEvaluated = latest;
                return;
            }

            /* The scheduled pass's two-phase persist, transplanted: mute-filter materializes the
               surviving findings (the STORAGE identity, same as every collected row), the drill-down
               evidence is attached between the phases, and the insert commits the set or nothing. */
            var context = new AnalysisContext
            {
                ServerId = runtime.ServerId,
                ServerName = runtime.StorageName,
                TimeRangeStart = latest.AddMinutes(-SameStatementPileupDetector.BaselineLookbackMinutes),
                TimeRangeEnd = latest,
                /* #5558: the same-statement pileup is a node-local finding (queries that piled up on THIS node), so there is nothing to skip. */
                SecondaryReplicaDatabases = PerformanceMonitor.Darling.Analysis.PgSecondaryReplicaScope.NoneSkipped,
                CancellationToken = stoppingToken,
                ShutdownToken = stoppingToken,
            };

            var findingStore = new PgFindingStore(_postgres!, _logger);
            var findings = await findingStore.FilterMutedFindingsAsync(
                detections.Select(d => d.Story).ToList(), context);
            if (findings.Count == 0)
            {
                server.LastPileupSnapshotEvaluated = latest;
                return;
            }

            SameStatementPileupDetector.AttachDrillDowns(findings, detections);

            await findingStore.InsertFindingsAsync(findings, context);
            server.LastPileupSnapshotEvaluated = latest;

            _logger.LogWarning(
                "[{Server}] Same-statement pileup detected: {Count} finding(s) at snapshot {Snapshot:u}, peak severity {Severity:F2}",
                server.Config.DisplayName, findings.Count, latest, findings.Max(f => f.Severity));

            /* Delivery, gated exactly like the scheduled pass's findings: master AND family, one
               predicate (#3464). Below the gate, the notification service applies notify_severity,
               the incident-keyed cooldown, and worsening re-notify — this path adds no delivery
               semantics of its own. */
            if (ShouldNotifyAnalysisFindings(config))
            {
                await notificationService.NotifyAsync(findings);
            }
        }
        catch (OperationCanceledException)
        {
            /* Shutdown — quiet and expected. */
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "[{Server}] Same-statement pileup evaluation failed — skipped this cycle; the next sweep re-evaluates a fresher window: {Message}",
                server.Config.DisplayName, ex.Message);
        }
    }

    /// <summary>
    /// Runs the analysis pipeline for one connected server and routes findings to the notification channels when delivery is on.
    /// A fresh DarlingAnalysisService per run (IsAnalyzing is one instance flag). The 120-second timeout moves on without
    /// clearing the in-flight marker: the continuation clears it when the task truly finishes. Findings carry the STORAGE name
    /// plus its hash id, like collector rows.
    /// </summary>
    private async Task RunScheduledAnalysisAsync(
        ServerLoopState server,
        PgPlanFetcher planFetcher,
        AnalysisNotificationService notificationService,
        bool notifyFindings,
        CancellationToken stoppingToken)
    {
        var runtime = server.Runtime;
        if (runtime is null)
        {
            return;
        }

        /* #2138: the force-plan bot rides the scheduled pass's findings — same evidence the operator
           sees, no second analysis. server.Config (not runtime.Config) so a store-reload change to
           the per-server opt-in is honored on the next pass. A disabled bot returns immediately, so
           hooking it unconditionally costs a delegate allocation and a bool test. */
        var planForceBot = _planForceBot;
        Func<IReadOnlyList<AnalysisFinding>, Task>? postPassHook =
            planForceBot is not null
                ? findings => planForceBot.RunAfterAnalysisAsync(runtime, server.Config, findings, stoppingToken)
                : null;

        /* #5824: the scheduled pass is recorded as one collection_log row (AnalysisPassRow), the only record of how long it
           held this server's fleet slot. The analyze_now command maps the outcome to its result instead and writes none. */
        DarlingAnalysisService? passService = null;
        Task? passTask = null;
        var started = Stopwatch.GetTimestamp();
        var result = await RunAnalysisPassAsync(
            runtime.ServerId, runtime.StorageName, server.Config.DisplayName,
            planFetcher, notificationService, notifyFindings, postPassHook,
            AnalysisSeparatelyMonitoredDatabases(runtime), stoppingToken, (service, task) => (passService, passTask) = (service, task));
        var elapsedMs = (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;

        if (stoppingToken.IsCancellationRequested)
        {
            return;
        }

        var planRegressionMs = PlanRegressionReadOfFinishedPass(passTask, () => passService?.LastPlanRegressionReadMs);
        var (status, detail) = DescribeAnalysisPass(
            result.Status, result.FindingCount, result.Message, elapsedMs, planRegressionMs, insideFleetSlot: true);
        await DarlingObservability.LogAnalysisPassAsync(
            _postgres!, runtime, status, result.FindingCount, elapsedMs, detail, _logger, stoppingToken);
    }

    /// <summary>
    /// #5824: the status word and detail of a scheduled pass's <c>collection_log</c> row. Never <c>SUCCESS</c>
    /// (see <see cref="AnalysisPassRow"/>). The detail is one line: outcome, findings count, PLAN_REGRESSION read time,
    /// and whether the pass ran inside the fleet collection slot.
    /// </summary>
    internal static (string Status, string Detail) DescribeAnalysisPass(
        AnalysisPassStatus status, int findingCount, string? message, long elapsedMs, long? planRegressionMs, bool insideFleetSlot)
    {
        var word = status switch
        {
            AnalysisPassStatus.Ran or AnalysisPassStatus.InsufficientData => AnalysisPassRow.Analyzed,
            AnalysisPassStatus.TimedOut => AnalysisPassRow.Abandoned,
            AnalysisPassStatus.Error => AnalysisPassRow.Error,
            _ => AnalysisPassRow.Skipped,
        };
        var outcome = status switch
        {
            AnalysisPassStatus.Ran => "ran",
            AnalysisPassStatus.InsufficientData => "ran on too little data",
            AnalysisPassStatus.TimedOut => "timed out",
            AnalysisPassStatus.Error => "failed",
            _ => "did not run",
        };
        var planRegression = planRegressionMs is { } ms
            ? "PLAN_REGRESSION read " + DarlingCycleSkip.Format(ms)
            : "PLAN_REGRESSION read did not run or was not measured";
        var slot = insideFleetSlot ? "inside this server's fleet collection slot" : "outside any fleet collection slot";
        var detail = string.Create(CultureInfo.InvariantCulture,
            $"Scheduled analysis pass {outcome} in {DarlingCycleSkip.Format(elapsedMs)}, {CountText.Plural(findingCount, "finding")}, {planRegression}, {slot}.");
        if (!string.IsNullOrWhiteSpace(message))
        {
            detail += " " + message;
        }

        return (word, detail);
    }

    /// <summary>
    /// #5824: the PLAN_REGRESSION read time of a pass, read only once the pass's task has finished (the service stamps it in
    /// <c>AnalyzeAsync</c>'s <c>finally</c>). Null for a task still running or never started.
    /// </summary>
    internal static long? PlanRegressionReadOfFinishedPass(Task? passTask, Func<long?> read) =>
        passTask is not null && passTask.IsCompleted ? read() : null;

    /// <summary>Terminal states of one analysis pass — surfaced to the analyze_now command result.</summary>
    internal enum AnalysisPassStatus { Ran, Skipped, TimedOut, InsufficientData, Error }

    private sealed record AnalysisPassResult(AnalysisPassStatus Status, int FindingCount, string? Message);

    /// <summary>The state marker's message for a pass that ran: why its empty result is not an all-clear (#12948), or null.</summary>
    internal static string? ZeroFindingNote(int findingCount, WindowCoverage? coverage, string? collectionCaveat) =>
        findingCount > 0 ? null : WindowCoverage.NotAllClearNote(coverage, collectionCaveat);

    /// <summary>
    /// One analysis pass for a server, shared by the scheduled sweep and <c>analyze_now</c>. A fresh
    /// <see cref="DarlingAnalysisService"/> per run, and the 120-second timeout leaves the in-flight marker set until the task
    /// truly finishes, so a hung server is not relaunched. Analyzes the STORAGE identity, so a disconnected server with stored
    /// data can still be analyzed on demand.
    /// </summary>
    private async Task<AnalysisPassResult> RunAnalysisPassAsync(
        int serverId,
        string storageName,
        string displayName,
        PgPlanFetcher planFetcher,
        AnalysisNotificationService notificationService,
        bool notifyFindings,
        Func<IReadOnlyList<AnalysisFinding>, Task>? postPassHook,
        IReadOnlyList<string>? separatelyMonitoredDatabases, // no default: a caller that leaves the list out does not compile
        CancellationToken stoppingToken,
        Action<DarlingAnalysisService, Task>? onPassStarted = null)
    {
        if (!_analysisInFlight.TryAdd(serverId, new AnalysisPassState(DateTime.UtcNow)))
        {
            ReportStuckAnalysis(serverId, displayName);
            return new AnalysisPassResult(AnalysisPassStatus.Skipped, 0, "analysis is already running for this server");
        }

        CancellationTokenSource? passCts = null;
        var passStarted = false;

        try
        {
            var analysisService = new DarlingAnalysisService(_postgres!, planFetcher, _logger, _baselineCache, _analyzerConfig)
            {
                SeparatelyMonitoredDatabases = separatelyMonitoredDatabases
            };

            /* #2430: the TOKEN is the budget now; the Task.Delay below is only this sweep's patience.
               Before this, AnalyzeAsync received the STOPPING token and nothing else, so the timeout
               abandoned the wait without cancelling any work — and since the marker below is released
               only on true completion, a pass that never finished left this server skipped in silence
               for the life of the process.

               Arming the CTS before the task exists means Cancel can never race the continuation that
               disposes it. There is deliberately no Task.Run here, unlike the Lite twin: DuckDB
               implements no async execution, so Lite's pass ran its whole collection phase inline and
               the race could not fire at all, while Npgsql is genuinely async and hands this thread
               back at the first read. That difference is also why this defect stayed invisible on
               Darling — a slow pass never took the sweep down with it, it just went quiet. */
            passCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            passCts.CancelAfter(s_analysisTimeout);
            var cts = passCts;

            /* Both tokens, and they mean different things: the first is what the reads observe, the
               second is the only one that still means "the host is stopping". Handing the armed token
               to the classifier alone would log every ordinary overrun as "abandoned at shutdown". */
            /* #5633 item 13: the scheduled pass is the ONE caller that writes collect.analysis_collection_caveats
               (on-demand passes -- MCP analyze_server -- compute their caveats and never save them). */
            var analyzeTask = analysisService.AnalyzeAsync(
                serverId, storageName, hoursBack: 4, cts.Token, stoppingToken, persistCollectionCaveats: true);

            /* Clear the in-flight marker only when the task truly finishes — not
               when the timeout below moves us on — so a hung server is not relaunched. */
            _ = analyzeTask.ContinueWith(
                completed =>
                {
                    _analysisInFlight.TryRemove(serverId, out _);
                    cts.Dispose();
                },
                TaskScheduler.Default);

            /* From here the continuation owns the marker and the token source, and neither
               ContinueWith nor the call above throws, so there is no window in which the pass exists
               with nothing committed to cleaning up after it. */
            passStarted = true;
            /* #5824: the scheduled caller reads the pass's PLAN_REGRESSION time off the service, and only once this task has
               finished (PlanRegressionReadOfFinishedPass). */
            onPassStarted?.Invoke(analysisService, analyzeTask);

            /* Wait the budget PLUS the unwind grace, so a pass that honours its cancellation is seen
               finishing here rather than racing this sweep's own timer. Losing that race now carries
               real information: the pass was asked to stop and did not. */
            var finished = await Task.WhenAny(
                analyzeTask, Task.Delay(s_analysisTimeout + s_analysisShutdownGrace, stoppingToken));

            if (stoppingToken.IsCancellationRequested)
            {
                /* #2299: the pass observes the same token (AnalysisContext.CancellationToken), so
                   hold this sweep open for a bounded grace and let it unwind — the loop's data
                   source is disposed when the sweeps drain, and before this hold it was disposed
                   UNDERNEATH the still-running pass, which cost a clean stop seven ERRORs. A pass
                   that outlives the grace keeps running into the disposal; its residue is then
                   classified as shutdown (Information) by the pass itself, and the in-flight
                   marker keeps it from being relaunched either way. */
                try
                {
                    /* CancellationToken.None on purpose: stoppingToken has already FIRED — passing
                       it would cancel this wait instantly and defeat the grace. */
                    await analyzeTask.WaitAsync(s_analysisShutdownGrace, CancellationToken.None);
                }
                catch (OperationCanceledException)
                {
                    /* Shutdown — quiet and expected. */
                }
                catch (TimeoutException)
                {
                    _logger.LogDebug(
                        "[{Server}] Analysis pass did not unwind within {Grace}s of shutdown — its residue is classified as shutdown, not fault",
                        displayName, (int)s_analysisShutdownGrace.TotalSeconds);
                }
                return new AnalysisPassResult(AnalysisPassStatus.Skipped, 0, "service is stopping");
            }

            if (finished != analyzeTask)
            {
                _logger.LogWarning(
                    "[{Server}] Analysis exceeded {Timeout}s and has not unwound the cancellation raised at that budget — skipped this cycle. This server stays skipped while the pass is in flight, and is reported again if it stays that way; every other server is unaffected.",
                    displayName, (int)s_analysisTimeout.TotalSeconds);
                return new AnalysisPassResult(AnalysisPassStatus.TimedOut, 0, $"analysis exceeded {(int)s_analysisTimeout.TotalSeconds}s");
            }

            /* Analysis already persisted its findings inside AnalyzeAsync. Only route them
               to the notification channels when delivery is on (Lite's D0 split: production
               unconditional, delivery gated). */
            var findings = await analyzeTask;

            /* A pass that ended early unwound as asked and returned nothing, so there is nothing to
               route — say so, rather than letting it read as a clean all-clear, which is what the old
               code did for every timed-out pass that came back before the sweep gave up on it.

               READ the pass's own classification rather than re-deriving one here (review, #2430). "No
               findings and the budget token has fired" is equally true of a genuine fault that landed
               after the budget expired, and calling that a timeout would bury the pass's ERROR under a
               Warning saying it merely ran out of time. The pass classified this once and logged the
               single line for it, so this adds no second line of its own — it only turns the answer
               into the terminal state analyze_now reports. */
            if (analysisService.EndedEarlyAs is AnalysisAbandonKind ending)
            {
                return ending switch
                {
                    AnalysisAbandonKind.Shutdown =>
                        new AnalysisPassResult(AnalysisPassStatus.Skipped, 0, "service is stopping"),
                    AnalysisAbandonKind.Timeout =>
                        new AnalysisPassResult(AnalysisPassStatus.TimedOut, 0,
                            $"analysis exceeded {(int)s_analysisTimeout.TotalSeconds}s"),
                    _ => new AnalysisPassResult(AnalysisPassStatus.Error, 0,
                        "analysis failed. The pass logged the fault"),
                };
            }

            if (notifyFindings)
            {
                await notificationService.NotifyAsync(findings);
            }

            /* #2138: the force-plan bot's post-analysis pass (scheduled runs only — the analyze_now
               command passes null). Failure-isolated twice over: the bot isolates its own seams, and
               this wrap keeps any residue from reclassifying a perfectly good analysis pass. */
            if (postPassHook is not null)
            {
                try
                {
                    await postPassHook(findings);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogWarning(
                        "[{Server}] Post-analysis force-plan bot pass failed: {Message}", displayName, ex.Message);
                }
            }

            /* Persist the pass's data-state determination (V19 marker) so the Viewer's Recommendations
               tab shows a reason instead of a false all-clear on a zero-finding read: true + the
               engine's message when the pass hit the 24h data-span gate ("still collecting"); false +
               the engine's message when the pass cleared the gate but the window itself collected zero
               facts (#3524/#3551 — a dead-collector shape, "collection appears broken"; false-with-a-
               message is how the viewer tells it apart without a schema change, and a partly watched pass
               writes it too, #12948); cleared (false + null) when a real pass completed on measured facts, which is
               how both miss markers self-heal. Failure-isolated like the other observability writes.
               Only the REAL terminal states write it — a Skipped/TimedOut/Error pass (handled above /
               in the catch) leaves the last known marker untouched. */
            /* #3691: the sweep's own pass result, the row an operator reads in the analysis state. A pass
               that could not read a fact family still RAN and still counted its findings honestly — it just
               counted them over less evidence than it looks like, and the message is the only place that
               says so. Composed, never overwritten: the window-empty arm below already has a sentence. */
            var collectionCaveat = analysisService.LastCollectionFailures.Count > 0
                ? CollectionCaveats.Describe(analysisService.LastCollectionFailures, analysisService.LastCollectionFamilyCount)
                : null;
            if (analysisService.InsufficientDataMessage is string insufficient)
            {
                await DarlingObservability.WriteAnalysisStateAsync(
                    _postgres!, serverId, insufficientData: true, insufficient, quiet: null, readUpToUtc: null, _logger, stoppingToken);
                return new AnalysisPassResult(AnalysisPassStatus.InsufficientData, 0, insufficient);
            }

            if (analysisService.WindowEmptyMessage is string windowEmpty)
            {
                await DarlingObservability.WriteAnalysisStateAsync(
                    _postgres!, serverId, insufficientData: false, windowEmpty, quiet: false, readUpToUtc: null, _logger, stoppingToken);
                return new AnalysisPassResult(AnalysisPassStatus.Ran, 0, CollectionCaveats.Compose(windowEmpty, collectionCaveat));
            }

            /* #12948: a pass with no finding that saw only part of its window, or could not read some facts, is not an
               all-clear either. Its reason goes in the same shape, so the Viewer shows it in the all-clear's place.
               #13771: only a pass with no finding says whether it was quiet. NULL after a pass with findings keeps its batch on the tab, although
               this row is written later than the batch. */
            /* #13879: a pass that could not read most fact families stored none of its findings, so the row says why, like a pass without any. */
            var storedFindings = analysisService.LastPassMostlyUnread ? 0 : findings.Count;
            await DarlingObservability.WriteAnalysisStateAsync(
                _postgres!, serverId, insufficientData: false, ZeroFindingNote(storedFindings, analysisService.LastWindowCoverage, collectionCaveat),
                quiet: storedFindings == 0 ? analysisService.LastQuietPassUtc is not null : null, analysisService.LastQuietPassUtc, _logger, stoppingToken);
            return new AnalysisPassResult(AnalysisPassStatus.Ran, findings.Count, collectionCaveat);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            /* Shutting down — the loop's own cancellation check ends the sweep. */
            return new AnalysisPassResult(AnalysisPassStatus.Skipped, 0, "service is stopping");
        }
        catch (Exception ex) when (IsStopping(ex, stoppingToken))
        {
            /* #9392: a dependency the host disposed while the pass was still using it, once the service is stopping. */
            return new AnalysisPassResult(AnalysisPassStatus.Skipped, 0, "service is stopping");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[{Server}] Analysis failed: {Message}", displayName, ex.Message);

            /* If the pass was never launched (e.g. the service ctor threw), no continuation exists to
               clear the marker or release the token source — do both here, or this server is skipped
               forever, which is the very defect this method is being fixed for. Once the pass IS
               running the continuation owns them, and clearing them here would pull the token out
               from under a live pass and re-admit that server next cycle on top of it. The old code
               cleared unconditionally; it got away with it only because every path that could reach
               here after launch had already completed the task. */
            if (!passStarted)
            {
                _analysisInFlight.TryRemove(serverId, out _);
                passCts?.Dispose();
            }

            return new AnalysisPassResult(AnalysisPassStatus.Error, 0, ex.Message);
        }
    }

    /// <summary>
    /// #2430: reports a server whose analysis pass is still in flight from an earlier cycle. The in-flight guard is released
    /// only on true completion, so a pass wedged in a store read that takes no token would otherwise skip that server silently
    /// for the life of the service.
    /// </summary>
    private void ReportStuckAnalysis(int serverId, string displayName)
    {
        if (!_analysisInFlight.TryGetValue(serverId, out var state))
        {
            /* Finished between the TryAdd above and this read — it was never stuck. */
            return;
        }

        state.SkippedCycles++;

        var inFlightFor = DateTime.UtcNow - state.StartedUtc;
        var reportAfter =
            (s_analysisTimeout * StuckAnalysisMultiple) *
            Math.Pow(2, Math.Min(state.ReportCount, StuckAnalysisMaxBackoffDoublings));

        if (inFlightFor < reportAfter)
        {
            return;
        }

        state.ReportCount++;

        _logger.LogError(
            "[{Server}] Analysis has been in flight for {Minutes:F0} minutes — over {Multiple}x its {Timeout}s budget — and did not stop when cancelled at that budget. {Skipped} analysis cycle(s) have been skipped for this server since, and every later cycle is skipped too until the pass unwinds or the service restarts. Analysis for every other server is unaffected.",
            displayName, inFlightFor.TotalMinutes, StuckAnalysisMultiple,
            (int)s_analysisTimeout.TotalSeconds, state.SkippedCycles);
    }

    /// <summary>
    /// The <c>analyze_now</c> handler: forces an analysis pass for one server, bypassing NextAnalysisDue. Shares the in-flight
    /// guard with the scheduled sweep, so it reports "already running" rather than racing a pass.
    /// </summary>
    private async Task<CommandOutcome> RunAnalyzeNowAsync(
        List<ServerLoopState> servers,
        PgPlanFetcher planFetcher,
        AnalysisNotificationService notificationService,
        DarlingConfig config,
        int serverId,
        CancellationToken cancellationToken)
    {
        ServerLoopState? server;
        lock (_serversLock)
        {
            server = servers.Find(s => s.Config.ServerId == serverId);
        }

        if (server is null)
        {
            return new CommandOutcome(false, "server not monitored", JsonError($"no monitored server with server_id {serverId}"));
        }

        /* "Generate now" takes the same pass every engine does (#3542). This door used to carry its own
           PostgreSQL arm — the scheduled tick's tombstone re-written here so an operator's click could not
           overwrite it with the generic "still collecting" text — and it went with the tick's gate: the
           pass routes by the registry's engine_kind inside DarlingAnalysisService, so the honest answer for
           a PostgreSQL target is now the pass's own result, and there is no tombstone left to protect. */

        /* postPassHook: null — analyze_now is an interactive diagnostic, and the force-plan bot only
           rides the SCHEDULED cadence so an operator poking a server cannot spend its action budget.
           Findings still come back in the command result under master-off — the operator asked a question
           and gets the answer — but the notification CHANNELS stay silent (#3464): an on-demand pass must
           not be the one analysis entry point that can page through a mute. */
        var result = await RunAnalysisPassAsync(
            serverId, server.Config.StorageName, server.Config.DisplayName,
            planFetcher, notificationService, ShouldNotifyAnalysisFindings(config), postPassHook: null,
            AnalysisSeparatelyMonitoredDatabases(server.Runtime), cancellationToken);

        return result.Status switch
        {
            AnalysisPassStatus.Ran => new CommandOutcome(true, "analysis complete",
                JsonSerializer.Serialize(new { success = true, server = server.Config.DisplayName, findings = result.FindingCount })),
            AnalysisPassStatus.InsufficientData => new CommandOutcome(true, "insufficient data",
                JsonSerializer.Serialize(new { success = true, server = server.Config.DisplayName, message = result.Message })),
            AnalysisPassStatus.Skipped => new CommandOutcome(false, "analysis already running", JsonError(result.Message ?? "skipped")),
            AnalysisPassStatus.TimedOut => new CommandOutcome(false, "analysis timed out", JsonError(result.Message ?? "timed out")),
            _ => new CommandOutcome(false, "analysis failed", JsonError(result.Message ?? "error")),
        };
    }

    /// <summary>A failure result_json body: <c>{ "success": false, "error": ... }</c>.</summary>
    private static string JsonError(string error) => JsonSerializer.Serialize(new { success = false, error });
}
