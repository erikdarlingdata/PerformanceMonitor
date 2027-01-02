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
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

public sealed partial class AlertEngine
{
    /// <summary>
    /// Consecutive breaching tempdb Space samples required before the reserved percentage is an incident (#3653 A5). Counted per
    /// collection, never per sweep, because <see cref="TempDbSpaceInfo.CollectionTimeUtc"/> keeps a re-read of the last row from
    /// counting twice. A constant for the reason <see cref="CpuBreachSamples"/> gives.
    /// </summary>
    public const int TempDbSpaceBreachSamples = 3;

    /// <summary>
    /// Consecutive clearing tempdb Space samples required to resolve an open incident (#3653 A5). Reserved tempdb moves when
    /// allocation units are freed, not per ring-buffer tick, so one read under the bar resolves.
    /// </summary>
    public const int TempDbSpaceClearSamples = 1;

    /// <summary>
    /// The (server, metric) key the tempdb Space gate's state is persisted under, the same string the mute context, the history
    /// row and the resolve use. A second metric name is a second row in the existing table (V118), so it needs no rung.
    /// </summary>
    public const string TempDbSpacePersistenceMetric = "tempdb Space";

    /// <summary>Consecutive breaching tempdb LOG samples required before the log's used percent is an incident (#8881). The same gate
    /// shape and count as <see cref="TempDbSpaceBreachSamples"/>: a log that crosses the bar for one collection and drops back is the
    /// flap the data-file alert already gates against.</summary>
    public const int TempDbLogSpaceBreachSamples = 3;

    /// <summary>Consecutive clearing samples that resolve an open tempdb log incident (#8881). One, like <see cref="TempDbSpaceClearSamples"/>.</summary>
    public const int TempDbLogSpaceClearSamples = 1;

    /// <summary>The metric name the TempDB Log Space alert fires, mutes and persists under (#8881).</summary>
    public const string TempDbLogSpacePersistenceMetric = "tempdb Log Space";

    /// <summary>Consecutive breaching tempdb file collections required before a growth that won't fit is an incident (#8882). One: the
    /// collection runs hourly, and the condition is a fact about the settings and the volume, not a flap.</summary>
    public const int TempDbGrowthFitBreachSamples = 1;

    /// <summary>Consecutive clearing collections that resolve an open growth-fit incident (#8882). One.</summary>
    public const int TempDbGrowthFitClearSamples = 1;

    /// <summary>The metric name the TempDB Growth Won't Fit alert fires, mutes and persists under (#8882).</summary>
    public const string TempDbGrowthFitPersistenceMetric = "tempdb Growth Fit";

    /* ---------------- long-running queries (Lite AlertEngine.cs:341-411) ---------------- */

    private async Task CheckLongRunningQueriesAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.LongRunningQueryEnabled)                                     /* :342 */
        {
            return;
        }

        int lrqThresholdMinutes = Threshold(AlertThresholdKey.LongRunningQueryThresholdMinutes, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            /* #3653 (A5, Q5): the opt-out knob rides INTO the read, ahead of the row cap — see
               LongRunningQueryExclusions for why a post-read filter would blind the alert. Normalised here
               from the two raw settings lists on every sweep (trim, blanks dropped, case-insensitive dedupe)
               so a Settings-window string and an MCP array mean the same thing to both stores. The lists
               arrive SEEDED from each host (the job-step program prefix and the two NT AUTHORITY logins the
               production read found) unless an operator cleared them; the engine does not re-seed an empty
               list, because present-and-empty is the operator's decision. */
            var exclusions = LongRunningQueryExclusions.From(
                _settings.LongRunningQueryExcludedProgramNamePrefixes, _settings.LongRunningQueryExcludedLogins);
            var read = await _readAdapter.GetLongRunningQueriesAsync(              /* :346 */
                key,
                lrqThresholdMinutes,
                _settings.LongRunningQueryMaxResults,
                _settings.LongRunningQueryExcludeSpServerDiagnostics,
                _settings.LongRunningQueryExcludeWaitFor,
                _settings.LongRunningQueryExcludeBackups,
                _settings.LongRunningQueryExcludeMiscWaits,
                _settings.LongRunningQueryExcludeCdc,
                _settings.ExcludedDatabases,
                exclusions,
                cancellationToken: ct);
            /* A capture stays in the read for minutes after a later run found its query gone. An ended alert's capture is no new incident. */
            var longRunning = _endedLongRunningQueryCapture.TryGetValue(key, out var endedCapture)
                ? read.Sessions.Where(q => q.NewestSampleUtc is not { } capture || capture > endedCapture).ToList()
                : read.Sessions;
            readClock.Restart();

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var lrqOccurrences = await ObserveOccurrencesAsync(
                key, LongRunningQueryWatermarkMetric, AlertContextBuilders.LongRunningQueryIncidents(fingerprintServer, longRunning), now);
            readClock.Restart();
            /* The first check of this process: an open fire row in the history is an alert from before the restart. */
            var historyRead = true;
            if (!_openLongRunningQueryAlert.TryGetValue(key, out var openedAt))
            {
                AlertHistoryFire? standingFire = null;
                if (!EndedBeforeThisSweep(key, "Long-Running Query"))
                {
                    (historyRead, standingFire) = await ReadStandingFireAsync(key, "Long-Running Query", EscalationSeed.LongRunningQueriesClearedTitle, now, ct);
                    readClock.Restart();
                }

                if (standingFire is not null)
                {
                    openedAt = standingFire.FireAtUtc;
                    _toldLongRunningQueryAlert[key] = true;
                    _lastLongRunningQueryAlert[key] = standingFire.FireAtUtc;
                }

                /* After a failed read the alert can still be open: the next check reads again. */
                if (historyRead)
                {
                    _openLongRunningQueryAlert[key] = openedAt;
                }
            }

            /* A repeat asks what the clear asks (#14417). A session without a capture time cannot be judged, so it repeats. */
            var repeatDue = longRunning.Count > 0
                && _toldLongRunningQueryAlert.ContainsKey(key)
                && !suppressed
                && CooldownElapsed(_lastLongRunningQueryAlert, key, now, alertCooldown)
                && longRunning.TrueForAll(q => q.NewestSampleUtc is not null);
            LongRunningQueryStanding.Verdict? standing = null;
            if (openedAt is { } openSince && (longRunning.Count == 0 || repeatDue))
            {
                /* #13779: no row can also mean that nothing read the query's database. The capture that opened the alert can be older than the alert. */
                var last = await _readAdapter.GetLongRunningQueryLastCapturesAsync(
                    key,
                    openSince.AddMinutes(-SnapshotPassReach.LastCaptureMinutes),
                    now,
                    lrqThresholdMinutes,
                    _settings.LongRunningQueryExcludeSpServerDiagnostics,
                    _settings.LongRunningQueryExcludeWaitFor,
                    _settings.LongRunningQueryExcludeBackups,
                    _settings.LongRunningQueryExcludeMiscWaits,
                    _settings.LongRunningQueryExcludeCdc,
                    _settings.ExcludedDatabases,
                    exclusions,
                    ct);
                readClock.Restart();
                /* A repeat judges the sessions of both reads. The second can leave out a database that no pass of this process has read, and the
                   first does not hold a capture that arrived between the two. */
                standing = LongRunningQueryStanding.Judge(repeatDue ? last with { Sessions = [.. last.Sessions, .. longRunning] } : last, now);
            }

            var readPast = repeatDue && standing is { StaysOpen: false, Reason: null };
            if (longRunning.Count > 0 && !readPast)
            {
                ConfirmStanding(key, "Long-Running Query");
                /* A silenced server sends nothing, so after a failed history read the next check still has to read what was sent. */
                if (historyRead || !suppressed)
                {
                    _openLongRunningQueryAlert[key] = openedAt ?? now;              /* :350 */
                }

                if (!suppressed && CooldownElapsed(_lastLongRunningQueryAlert, key, now, alertCooldown)) /* :351 */
                {
                    var worst = longRunning[0];                                     /* :353 */
                    var elapsedMinutes = worst.ElapsedSeconds / 60;                 /* :354 — integer division, exactly Lite */
                    /* :355-356 — the query-text preview feeds ShortMessage (the toast body). */
                    var preview = AlertContextBuilders.TruncateStatement(worst.QueryText, 80);
                    var previewSuffix = string.IsNullOrEmpty(preview) ? "" : $": {preview}";

                    var muteCtx = new AlertMuteContext                              /* :358-364 */
                    {
                        ServerName = serverName,
                        ServerId = serverId,
                        MetricName = "Long-Running Query",
                        DatabaseName = worst.DatabaseName,
                        QueryText = worst.QueryText,
                        WaitType = worst.WaitType,
                        Events = longRunning.ConvertAll(q => new AlertMuteEvent(q.DatabaseName, new[] { q.QueryText }, q.WaitType))
                    };
                    var mute = JudgeMute(muteCtx);                          /* :365 */
                    _lastLongRunningQueryAlert[key] = now;                          /* :366 */

                    /* #3497: name the Agent job on the card. FIRE-time resolution, deliberately, over
                       capture-time: no schema change on either store, and the degrade is per-card rather
                       than baked into collected rows — a failed msdb lookup costs THIS card the job name
                       and the next fire tries again. Only the sessions the card will SHOW are parsed (the
                       builder's own display cap), deduped so N sessions of one job cost one key, and the
                       host answers all keys in ONE msdb round trip (AgentJobStepQuery.BuildSql). Inside
                       the cooldown-gated fire branch, so a quiet sweep pays nothing.

                       ANNOTATION, NEVER SUPPRESSION — the #3495 contract, sibling card: the read above,
                       the threshold, the fingerprint observation and the fire decision are all made before
                       this exists; it can only ever add a field. The keys never reach
                       LongRunningQueryIncidents, so the fingerprint (query_hash) is untouched by
                       construction — a card that re-fires with a different elapsed, or with the job name
                       freshly resolved, folds into the same incident it always did.

                       Degrade arms, each distinct on purpose: no resolver wired, or no Agent sessions
                       shown → agentJobNames stays NULL and the builder renders the pre-#3497 card
                       byte-identically; a resolver that THREW → the empty map, so parsed sessions render
                       the unresolved form with the raw job-id marker (the host's own permission arm
                       already degrades a denied msdb read to an empty map before it can throw — this
                       catch is the belt over resolver bugs and transport faults). NOT counted on #3013's
                       surface: that counter is store reads, and this reads the MONITORED SERVER's msdb —
                       the same exemption FetchFailedJobsAsync documents. */
                    IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>? agentJobNames = null;
                    if (_agentJobStepResolver is not null)
                    {
                        var agentKeys = new List<AgentJobStepKey>();
                        int shownCount = Math.Min(AlertContextBuilders.LongRunningQueryDisplayCap, longRunning.Count);
                        for (int i = 0; i < shownCount; i++)
                        {
                            if (AgentJobStepQuery.TryParseProgramName(longRunning[i].ProgramName, out var jobKey)
                                && !agentKeys.Contains(jobKey))
                            {
                                agentKeys.Add(jobKey);
                            }
                        }

                        if (agentKeys.Count > 0)
                        {
                            /* The resolver is its own timed operation: without a Restart, a resolver
                               fault would record the store read's elapsed on top of its own — the
                               clock-to-itself rule the census holds every counted block to. */
                            readClock.Restart();
                            try
                            {
                                agentJobNames = await _agentJobStepResolver(key, agentKeys, ct);
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception ex)
                            {
                                _logger?.LogWarning("Could not resolve Agent job names for the Long-Running Query card on {Server} — the card renders the unresolved form: {Message}",
                                    serverName, ex.Message);
                                agentJobNames = s_noAgentJobNames;
                            }
                        }
                    }

                    /* The resolver's time must not ride into whatever the block awaits next: a delivery
                       fault after this point should record its own elapsed, not the msdb lookup's on top
                       — the clock-to-itself rule, applied on the operation's EXIT as well as its entry. */
                    readClock.Restart();

                    var lrqContext = AlertContextBuilders.BuildLongRunningQueryContext(fingerprintServer, longRunning, lrqOccurrences.Decorate, agentJobNames); /* :379 + #3497 */

                    /* #3653 (A5, Q5): the knob's own evidence on the card — how many sessions it removed this
                       evaluation, split by the arm that removed them — so an operator can see it working and
                       see which default did the work; a setting whose only effect is a page NOT arriving is
                       one nobody can verify. Only when the knob is SET (it is, by default, on both SKUs — the
                       seeds are set): an operator who cleared BOTH lists has said "evaluate everything", and an
                       "Excluded: 0" line on their every card would be noise about nothing. Appended, never
                       prepended — the sessions are the alert; this is a footnote about the ones that are not.
                       ANNOTATION, NEVER SUPPRESSION, like #3497's job names: the fire is decided above and
                       this can only add a line. */
                    if (!exclusions.IsEmpty && lrqContext is not null)
                    {
                        lrqContext.Details.Add(AlertContextBuilders.BuildLongRunningQueryExclusionItem(exclusions, read.ExcludedByProgramPrefix, read.ExcludedByLogin));
                    }

                    /* #3742: the shared excludedDatabases list's own receipt, beside the knob's. The read now
                       applies that list AHEAD of the cap too (it used to be dropped client-side after LIMIT, so
                       an excluded database's sessions could consume the whole page and the alert came back
                       short or empty while matches existed), and a page that is short for that reason should
                       say so. Only when the list is SET — it is empty by default, so a fresh install's card is
                       unchanged — and, like the knob's item, rendered even at 0 for an operator who set it: a
                       setting whose only effect is an absence needs a line that says the absence was nothing.
                       Appended after the knob's item: the sessions are the alert; these are footnotes about the
                       ones that are not. ANNOTATION, NEVER SUPPRESSION. */
                    if (_settings.ExcludedDatabases.Count > 0 && lrqContext is not null)
                    {
                        lrqContext.Details.Add(AlertContextBuilders.BuildLongRunningQueryExcludedDatabasesItem(_settings.ExcludedDatabases, read.ExcludedByDatabase));
                    }

                    lrqContext = AlertSampleAge.Stamp(lrqContext, "query snapshot", AlertSampleAge.Newest(longRunning.Select(q => q.NewestSampleUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(lrqContext);                       /* :380 */

                    /* :382-392. ShortMessage = the toast body of :374. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Long-Running Query",
                        AlertContextBuilders.FormatLongRunningQueryValue(longRunning.Count, elapsedMinutes),
                        $"{lrqThresholdMinutes}m",
                        lrqContext, detailText,
                        NumericCurrentValue: elapsedMinutes,
                        NumericThresholdValue: lrqThresholdMinutes,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: lrqContext?.SeverityOverride,
                        ShortMessage: $"Session #{worst.SessionId} running {elapsedMinutes}m{previewSuffix}"), ct);
                    if (!AfterFire("Long-Running Query", _lastLongRunningQueryAlert, key, now, alertCooldown, delivery)
                        && !FailedSendBackoff.HeldByCooldown(delivery))
                    {
                        _toldLongRunningQueryAlert[key] = true;
                    }

                    readClock.Restart();
                }
            }
            else if (standing is not null)                                          /* :395 */
            {
                if (standing.StaysOpen)
                {
                    _checkFailures.Succeeded((key, "long-running queries"));
                    return;
                }

                _openLongRunningQueryAlert[key] = null;
                _toldLongRunningQueryAlert.TryRemove(key, out _);
                if (longRunning.Max(q => q.NewestSampleUtc) is { } ended)
                {
                    _endedLongRunningQueryCapture[key] = ended;
                }

                await ClearOccurrencesAsync(key, LongRunningQueryWatermarkMetric);                          /* :397 */
                readClock.Restart();
                await ClearTakenOverAsync(new AlertResolution(
                    key, serverName, "Long-Running Query",
                    EscalationSeed.LongRunningQueriesClearedTitle,              /* :401 */
                    standing.Reason is null
                        ? $"{serverName}: No queries over threshold"            /* :402 */
                        : $"{serverName}: Long-Running Query alert resolved - {standing.Reason}",
                    NotRechecked: standing.Reason is not null), suppressed, now, ct);
            }
            _checkFailures.Succeeded((key, "long-running queries"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "long-running queries", ex, "Failed to check long-running queries for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :409 */
            _readFailures?.RecordReadFailure(key, "long-running queries", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- tempdb space (Lite AlertEngine.cs:413-473) ---------------- */

    private async Task CheckTempDbSpaceAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.TempDbSpaceEnabled)                                          /* :414 */
        {
            return;
        }

        /* #7295: without the saved tempdb space persistence record this check would run from an empty record and page or stay quiet on a streak the
           last life already counted. Skipped until the seed has read it; the next sweep reads again. */
        if (!IsSeeded(key, TempDbSeedStep))
        {
            return;
        }

        int tempDbThreshold = Threshold(AlertThresholdKey.TempDbSpaceThresholdPercent, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var tempDb = await _readAdapter.GetTempDbSpaceAsync(key, ct);           /* :418 */
            readClock.Restart();

            if (tempDb == null)
            {
                /* NO-DATA FREEZES THE GATE — never a breach, never a clear (#3653 A5). The pre-gate arm fell
                   through to its resolve branch here and announced "tempdb reserved space back to N/A": a
                   recovery nobody measured, rendered with the value it could not read. A store with no
                   tempdb_stats row for this server (a collector that stopped, a server whose tempdb collector
                   is off) is an absence of evidence, and resolving on absent evidence fabricates a recovery
                   exactly as firing on it would fabricate an alert — the same call the CPU arm makes on a
                   null sample and every per-check catch in this class makes by logging and skipping. The
                   streak (and an open incident) hold until a real row arrives. */
                return;
            }

            /* #3653 (A5): the FIRE decision sits behind the shared persistence gate, K = TempDbSpaceBreachSamples
               consecutive breaching COLLECTIONS, identified by the row's collection_time so a 30 s sweep that
               re-reads the last collected row is not a second observation (the measured flap is 1–4 samples;
               three sweeps of one sample would have re-created it behind the gate). Everything downstream of
               the decision is unchanged: the threshold compare, the Warning grade, the cooldown-governed
               reminder, the card, and the resolve's falling edge — which now comes from the gate rather than
               from the first sub-threshold read, though with TempDbSpaceClearSamples = 1 that is the same
               instant it always was. The in-memory active flag is gone; the record's Firing bit is the one
               "incident open" fact, and it survives a restart. */
            await DropRestoredCooldownIfUnsentAsync(key, TempDbSpacePersistenceMetric, TempDbSpaceResolvedTitle, _lastTempDbSpaceAlert, ct);
            readClock.Restart();
            bool breaching = tempDb.ReservedPercent >= tempDbThreshold; /* :420 */
            var (outcome, incidentOpen) = await ObservePersistenceAsync(
                _tempDbPersistence, TempDbSpacePersistenceMetric, key, tempDb.CollectionTimeUtc, breaching,
                TempDbSpaceBreachSamples, TempDbSpaceClearSamples);
            readClock.Restart();

            if (incidentOpen && breaching)
            {
                bool newCollection = await IsNewTempDbCollectionAsync(key, TempDbSpacePersistenceMetric, TempDbSpaceResolvedTitle, tempDb.CollectionTimeUtc, ct);
                readClock.Restart();
                if (!suppressed && newCollection && CooldownElapsed(_lastTempDbSpaceAlert, key, now, alertCooldown)) /* :423 */
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "tempdb Space" }; /* :425 */
                    var mute = JudgeMute(muteCtx);                          /* :426 */
                    _lastTempDbSpaceAlert[key] = now;                               /* :427 */

                    var tempDbContext = AlertContextBuilders.BuildTempDbSpaceContext(tempDb); /* :440 */

                    /* #3653 (A8e): graded WARNING explicitly, and ONLY Warning — stated rather than left to the
                       by-name map, so the row carries the tier it fired at like every other graded site and
                       the map's arm styles only pre-#3653 replays. No Critical tier, on purpose: the product
                       has no measured "tempdb nearly full" bar to cite. The candidates were checked and
                       declined — the target-volume family's DiskCriticalFreePercent / DiskCriticalFreeGb are
                       operator knobs about a VOLUME's free space (and the tempdb volume is already that
                       alert's business); the store's Disk Pressure percent + GB floor (#3528) is a fire bar
                       for the monitor's own disk, not a tier; and the percent this alert measures has two
                       denominators (#2515: the growth ceiling where one exists, the allocation where not),
                       so a single "95% reserved" would mean two different distances from failure. Inventing
                       one would be exactly the folklore constant the repo's lineage rule exists to refuse.
                       When a measured bar exists it lands here as a second tier; until then 100% reserved is
                       a Warning the operator configured at TempDbSpaceThresholdPercent, honestly labelled. */
                    tempDbContext ??= new AlertContext();
                    tempDbContext.SeverityOverride = AlertSeverityLevel.Warning;
                    /* #8882: when no data file can grow, a full tempdb is the end state, not a stage. Say so here. */
                    await AddTempDbCannotGrowItemAsync(tempDbContext, key, ct);
                    readClock.Restart();
                    AlertSampleAge.Stamp(tempDbContext, "tempdb", tempDb.CollectionTimeUtc, now);
                    var detailText = AlertContextBuilders.ContextToDetailText(tempDbContext); /* :441 */

                    var priorCollection = NoteReportedTempDbCollection(key, TempDbSpacePersistenceMetric, tempDb.CollectionTimeUtc);
                    /* :443-453. ShortMessage = the toast body of :435. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "tempdb Space",
                        $"{tempDb.ReservedPercent:F0}% reserved ({tempDb.TotalReservedMb:F0} MB)",
                        $"{tempDbThreshold}%",
                        tempDbContext, detailText,
                        NumericCurrentValue: tempDb.ReservedPercent,
                        NumericThresholdValue: tempDbThreshold,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: tempDbContext.SeverityOverride,
                        ShortMessage: $"tempdb {tempDb.ReservedPercent:F0}% reserved"), ct);
                    AfterFire("tempdb Space", _lastTempDbSpaceAlert, key, now, alertCooldown, delivery);
                    RestoreTempDbCollectionIfUnsent(key, TempDbSpacePersistenceMetric, priorCollection, delivery);
                    readClock.Restart();
                }
            }
            else if (outcome == PersistenceOutcome.Resolve)                          /* :456 */
            {
                /* The falling edge, from the gate: produced exactly once, on the first fresh clear sample of
                   an open incident (TempDbSpaceClearSamples).
                   The "N/A" arm of the old message is gone with the null-resolve above — tempDb is non-null
                   here by construction, so the percentage is always the one that was measured. */
                _reportedTempDbCollections.TryRemove((key, TempDbSpacePersistenceMetric), out _);
                await ClearAsync(new AlertResolution(
                    key, serverName, "tempdb Space",
                    TempDbSpaceResolvedTitle,                                   /* :463 */
                    $"{serverName}: tempdb reserved space back to {tempDb.ReservedPercent:F0}%"), suppressed, now, ct); /* :461,:464 */
            }
            _checkFailures.Succeeded((key, "TempDB space"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "TempDB space", ex, "Failed to check TempDB space for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :471 */
            _readFailures?.RecordReadFailure(key, "TempDB space", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- which tempdb collection an alert reported ---------------- */

    /// <summary>
    /// True when no alert of this metric reported this collection or a newer one. A collection without a time is always new.
    /// The first history read that answers takes the collection of an open fire, or the fire's time when its row holds none.
    /// </summary>
    private async Task<bool> IsNewTempDbCollectionAsync(
        string key, string metric, string resolvedTitle, DateTime? collectedAtUtc, CancellationToken ct)
    {
        var standing = await ReadFirstAnsweredStandingAsync(key, metric, resolvedTitle, ct);
        if (standing?.NewestOpen() is { } openFire)
        {
            /* A collection can be stored after the alert read its rows and still be older than the send. */
            _reportedTempDbCollections.TryAdd(
                (key, metric), AlertContextSerializer.TryReadNewestSample(openFire.ContextJson)?.InstantUtc ?? openFire.FireAtUtc);
        }

        return collectedAtUtc is not { } collectedAt
            || !_reportedTempDbCollections.TryGetValue((key, metric), out var reported)
            || collectedAt > reported;
    }

    /// <summary>Notes the collection a send reports, and returns the one noted before it.</summary>
    private DateTime? NoteReportedTempDbCollection(string key, string metric, DateTime? collectedAtUtc)
    {
        DateTime? prior = _reportedTempDbCollections.TryGetValue((key, metric), out var before) ? before : null;
        if (collectedAtUtc is { } collectedAt)
        {
            _reportedTempDbCollections[(key, metric)] = collectedAt;
        }

        return prior;
    }

    /// <summary>A send that failed on every channel or that a cooldown held told nobody, so its collection stays new.</summary>
    private void RestoreTempDbCollectionIfUnsent(string key, string metric, DateTime? prior, AlertDelivery? delivery)
    {
        if (!EveryChannelFailed(delivery) && !FailedSendBackoff.HeldByCooldown(delivery))
        {
            return;
        }

        if (prior is { } told)
        {
            _reportedTempDbCollections[(key, metric)] = told;
        }
        else
        {
            _reportedTempDbCollections.TryRemove((key, metric), out _);
        }
    }

    /* ---------------- tempdb log space (#8881) ---------------- */

    /// <summary>True when tempdb's Log Reuse Wait is exactly NOTHING and the collector captured no holder (#9247). An unknown wait is false.</summary>
    private static bool IsTempDbLogReusableWithNoHolder(TempDbSpaceInfo tempDb) =>
        string.Equals(tempDb.LogReuseWaitDesc?.Trim(), "NOTHING", StringComparison.OrdinalIgnoreCase)
        && tempDb.HolderSessionId is null && tempDb.HolderBeginTimeUtc is null && tempDb.HolderLogBytesUsed is null;

    /// <summary>
    /// The TempDB Log Space alert (#8881): <see cref="TempDbSpaceInfo.LogUsedPercent"/> against its own threshold behind
    /// the persistence gate.
    /// <para>A null percent is no measurement and freezes the gate.</para>
    /// <para>#9247: a Log Reuse Wait of NOTHING with no captured holder is not a breach at any percent (only the active
    /// VLF of a small log) and counts as clearing. An unknown wait is judged on the percent alone.</para>
    /// </summary>
    private async Task CheckTempDbLogSpaceAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.TempDbLogSpaceEnabled)
        {
            return;
        }

        if (!IsSeeded(key, TempDbLogSeedStep))
        {
            return;
        }

        int logThreshold = Threshold(AlertThresholdKey.TempDbLogSpaceThresholdPercent, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var tempDb = await _readAdapter.GetTempDbSpaceAsync(key, ct);
            readClock.Restart();

            if (tempDb == null || tempDb.LogUsedPercent is not { } usedPercent)
            {
                /* No row, or a row with no log measurement: an absence of evidence freezes the gate, never a breach and never a
                   clear. Resolving on it would announce a recovery nobody measured. */
                return;
            }

            /* #9247: a high used percent with Log Reuse Wait NOTHING and no captured holder is the active VLF of a small log, not a
               holdup: the log can be reused and tempdb writes are not stopped. Such a sample is a clearing one. An unknown reuse wait
               (null or empty) is never read as NOTHING, so those rows keep judging on the percent alone. */
            bool logReusable = IsTempDbLogReusableWithNoHolder(tempDb);
            await DropRestoredCooldownIfUnsentAsync(key, TempDbLogSpacePersistenceMetric, TempDbLogSpaceResolvedTitle, _lastTempDbLogSpaceAlert, ct);
            readClock.Restart();
            bool breaching = usedPercent >= logThreshold && !logReusable;
            var (outcome, incidentOpen) = await ObservePersistenceAsync(
                _tempDbLogPersistence, TempDbLogSpacePersistenceMetric, key, tempDb.CollectionTimeUtc, breaching,
                TempDbLogSpaceBreachSamples, TempDbLogSpaceClearSamples);
            readClock.Restart();

            if (incidentOpen && breaching)
            {
                bool newCollection = await IsNewTempDbCollectionAsync(key, TempDbLogSpacePersistenceMetric, TempDbLogSpaceResolvedTitle, tempDb.CollectionTimeUtc, ct);
                readClock.Restart();
                if (!suppressed && newCollection && CooldownElapsed(_lastTempDbLogSpaceAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = TempDbLogSpacePersistenceMetric };
                    var mute = JudgeMute(muteCtx);
                    _lastTempDbLogSpaceAlert[key] = now;

                    var logContext = AlertContextBuilders.BuildTempDbLogSpaceContext(tempDb, now) ?? new AlertContext();
                    /* Warning only, for the reason the data-file alert states: the product has no measured "tempdb log nearly full"
                       bar to cite for a second tier. */
                    logContext.SeverityOverride = AlertSeverityLevel.Warning;
                    AlertSampleAge.Stamp(logContext, "tempdb", tempDb.CollectionTimeUtc, now);
                    var detailText = AlertContextBuilders.ContextToDetailText(logContext);

                    var priorCollection = NoteReportedTempDbCollection(key, TempDbLogSpacePersistenceMetric, tempDb.CollectionTimeUtc);
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, TempDbLogSpacePersistenceMetric,
                        AlertContextBuilders.TempDbLogSpaceMessage(tempDb, now),
                        $"{logThreshold}%",
                        logContext, detailText,
                        NumericCurrentValue: usedPercent,
                        NumericThresholdValue: logThreshold,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: logContext.SeverityOverride,
                        ShortMessage: $"tempdb log at {usedPercent:F0}% of its size"), ct);
                    AfterFire(TempDbLogSpacePersistenceMetric, _lastTempDbLogSpaceAlert, key, now, alertCooldown, delivery);
                    RestoreTempDbCollectionIfUnsent(key, TempDbLogSpacePersistenceMetric, priorCollection, delivery);
                    readClock.Restart();
                }
            }
            else if (outcome == PersistenceOutcome.Resolve)
            {
                _reportedTempDbCollections.TryRemove((key, TempDbLogSpacePersistenceMetric), out _);
                await ClearAsync(new AlertResolution(
                    key, serverName, TempDbLogSpacePersistenceMetric,
                    TempDbLogSpaceResolvedTitle,
                    logReusable && usedPercent >= logThreshold
                        ? $"{serverName}: tempdb log can be reused again (Log Reuse Wait NOTHING, no transaction holding it, {usedPercent:F0}% of its size is the active part)"
                        : $"{serverName}: tempdb log back to {usedPercent:F0}% of its size"), suppressed, now, ct);
            }
            _checkFailures.Succeeded((key, "TempDB log space"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "TempDB log space", ex, "Failed to check TempDB log space for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "TempDB log space", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- tempdb growth fit (#8882) ---------------- */

    /// <summary>
    /// The TempDB Growth Won't Fit alert (#8882): a tempdb file's next autogrowth exceeds its volume's free space,
    /// judged on the newest <c>database_size_stats</c> collection (<see cref="TempDbGrowthFit"/>).
    /// <para>Files that cannot grow do not fire: TempDB Space already alerts when a fixed-size one fills.</para>
    /// <para>One breaching collection opens an incident and one clearing collection resolves it (collection is hourly).
    /// <c>collection_time</c> identifies the observation, so a re-read is not a second one.</para>
    /// <para>No rows or no readable volume or growth figure (Azure SQL Database, no volume permission): the gate
    /// holds.</para>
    /// </summary>
    private async Task CheckTempDbGrowthFitAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.TempDbGrowthFitEnabled)
        {
            return;
        }

        if (!IsSeeded(key, TempDbGrowthFitSeedStep))
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var files = await _readAdapter.GetTempDbFilesAsync(key, ct);
            readClock.Restart();

            if (files == null || files.Count == 0)
            {
                return;
            }

            var fit = TempDbGrowthFit.Evaluate(files);
            if (fit.JudgedFileCount == 0)
            {
                return;
            }

            await DropRestoredCooldownIfUnsentAsync(key, TempDbGrowthFitPersistenceMetric, TempDbGrowthFitResolvedTitle, _lastTempDbGrowthFitAlert, ct);
            readClock.Restart();
            bool breaching = fit.Shortfalls.Count > 0;
            var (outcome, incidentOpen) = await ObservePersistenceAsync(
                _tempDbGrowthFitPersistence, TempDbGrowthFitPersistenceMetric, key, fit.CollectionTimeUtc, breaching,
                TempDbGrowthFitBreachSamples, TempDbGrowthFitClearSamples);
            readClock.Restart();

            if (incidentOpen && breaching)
            {
                bool newCollection = await IsNewTempDbCollectionAsync(key, TempDbGrowthFitPersistenceMetric, TempDbGrowthFitResolvedTitle, fit.CollectionTimeUtc, ct);
                readClock.Restart();
                if (!suppressed && newCollection && CooldownElapsed(_lastTempDbGrowthFitAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = TempDbGrowthFitPersistenceMetric };
                    var mute = JudgeMute(muteCtx);
                    _lastTempDbGrowthFitAlert[key] = now;
                    var worst = fit.Shortfalls[0];
                    var fitContext = AlertContextBuilders.BuildTempDbGrowthFitContext(fit) ?? new AlertContext();
                    /* Warning only: the growth has not failed, it is configured to fail when it is next needed. */
                    fitContext.SeverityOverride = AlertSeverityLevel.Warning;
                    AlertSampleAge.Stamp(fitContext, "tempdb files", fit.CollectionTimeUtc, now);
                    var detailText = AlertContextBuilders.ContextToDetailText(fitContext);

                    var priorCollection = NoteReportedTempDbCollection(key, TempDbGrowthFitPersistenceMetric, fit.CollectionTimeUtc);
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, TempDbGrowthFitPersistenceMetric,
                        AlertContextBuilders.TempDbGrowthFitMessage(fit),
                        $"{worst.FreeMb:F0} MB free",
                        fitContext, detailText,
                        NumericCurrentValue: worst.NeededMb,
                        NumericThresholdValue: worst.FreeMb,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: fitContext.SeverityOverride,
                        ShortMessage: $"tempdb next growth of {worst.NeededMb:F0} MB won't fit on {worst.Volume}"), ct);
                    AfterFire(TempDbGrowthFitPersistenceMetric, _lastTempDbGrowthFitAlert, key, now, alertCooldown, delivery);
                    RestoreTempDbCollectionIfUnsent(key, TempDbGrowthFitPersistenceMetric, priorCollection, delivery);
                    readClock.Restart();
                }
            }
            else if (outcome == PersistenceOutcome.Resolve)
            {
                _reportedTempDbCollections.TryRemove((key, TempDbGrowthFitPersistenceMetric), out _);
                await ClearAsync(new AlertResolution(
                    key, serverName, TempDbGrowthFitPersistenceMetric,
                    TempDbGrowthFitResolvedTitle,
                    $"{serverName}: the next tempdb growth fits on its volume again"), suppressed, now, ct);
            }
            _checkFailures.Succeeded((key, "TempDB growth fit"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "TempDB growth fit", ex, "Failed to check TempDB growth fit for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "TempDB growth fit", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// Adds the "no data file can grow" item to a TempDB Space context (#8882). The read is best effort: it runs only when that alert is
    /// about to fire, and a failure leaves the context as it was, because the alert is the point and this line is a footnote.
    /// </summary>
    private async Task AddTempDbCannotGrowItemAsync(AlertContext context, string key, CancellationToken ct)
    {
        try
        {
            var files = await _readAdapter.GetTempDbFilesAsync(key, ct);
            if (files is { Count: > 0 })
            {
                var item = AlertContextBuilders.BuildTempDbCannotGrowItem(TempDbGrowthFit.Evaluate(files), onlyWhenNoDataFileCanGrow: true);
                if (item is not null)
                {
                    context.Details.Add(item);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "The tempdb file read for the TempDB Space context failed for {Server}: {Message}", key, ex.Message);
        }
    }

    /* ---------------- volume free space (Lite AlertEngine.cs:475-555) ---------------- */

    /// <returns>
    /// True when at least one volume is breached this sweep (the standing condition Lite's #754 tab badge derives from),
    /// computed before the worsening, cooldown and suppression gates. False when the check is disabled or the read failed.
    /// </returns>
    private async Task<bool> CheckLowDiskAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.LowDiskEnabled)                                              /* :476 */
        {
            return false;
        }

        int lowDiskPercent = Threshold(AlertThresholdKey.LowDiskThresholdPercent, key);
        int lowDiskGb = Threshold(AlertThresholdKey.LowDiskThresholdGb, key);
        int diskCriticalPercent = Threshold(AlertThresholdKey.DiskCriticalFreePercent, key);
        int diskCriticalGb = Threshold(AlertThresholdKey.DiskCriticalFreeGb, key);
        bool conditionPresent = false;
        var readClock = Stopwatch.StartNew();
        try
        {
            var volumes = await _readAdapter.GetVolumeFreeSpaceAsync(key, ct);      /* :480 */
            readClock.Restart();
            /* #6098: the fleet-wide excluded volumes go BEFORE the breach test, so the worst-volume pick, the tier and the
               context all come from the volumes that remain, and a server whose only low volumes are excluded resolves. */
            var readMounts = volumes.ConvertAll(v => v.MountPoint);
            bool Unread(string mount) => !VolumeExclusions.IsExcluded(mount, readMounts);
            volumes = VolumeExclusions.Filter(volumes, _settings.ExcludedVolumes);
            var breached = AlertContextBuilders.GetBreachedVolumes(volumes, lowDiskPercent, lowDiskGb); /* :481 */
            conditionPresent = breached.Count > 0;                                  /* :487 — feeds the sweep result */

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var lowDiskOccurrences = await ObserveOccurrencesAsync(
                key, VolumeFreeSpaceWatermarkMetric, AlertContextBuilders.VolumeFreeSpaceIncidents(fingerprintServer, breached), now);
            readClock.Restart();
            /* The first sweep of this process: an open fire row in the history is an alert from before the restart. */
            AlertHistoryFire? standing = null;
            var historyRead = true;
            if (!_activeLowDiskAlert.TryGetValue(key, out var wasLowDisk) && !EndedBeforeThisSweep(key, VolumeFreeSpaceWatermarkMetric))
            {
                (historyRead, standing) = await ReadStandingFireAsync(key, VolumeFreeSpaceWatermarkMetric, EscalationSeed.VolumeFreeSpaceResolvedTitle, now, ct);
                wasLowDisk = standing is not null;
                readClock.Restart();
            }

            if (breached.Count > 0)
            {
                /* The list is sorted by free percent, and a volume further down can be the one under the critical GB. */
                bool Critical(double percent, double freeGb) => LowDiskAlertGate.IsCriticallyLow(percent, freeGb, diskCriticalPercent, diskCriticalGb);
                var worst = breached.Find(v => Critical(v.FreePercent, v.FreeGb)) ?? breached[0]; /* :489 */
                /* #7068: the volumes that the open row lists were already told about: seed their levels and the tier, so they
                   are not announced again. The cooldown stamp is seeded only when no breached volume is new to that row, so a
                   new one is not held back. */
                if (standing is not null)
                {
                    var told = ToldVolumeLevels(standing, breached, fingerprintServer);
                    var allTold = told.Count == breached.Count;
                    AddUnreadVolumes(told, standing, Unread);
                    if (told.Count > 0)
                    {
                        _lastAlertedLowDisk[key] = told;
                        if (allTold)
                        {
                            _lastLowDiskAlert[key] = standing.FireAtUtc;
                        }

                        /* Volume Free Space persists a tier only for a Critical fire, so a row with none was a Warning. */
                        _lowDiskEscalation.Restore(key, AlertContextSerializer.TryReadSeverity(standing.ContextJson) ?? AlertSeverityLevel.Warning);
                    }
                }

                _activeLowDiskAlert[key] = true;                                    /* :490 */
                ConfirmStanding(key, VolumeFreeSpaceWatermarkMetric);
                /* The level each volume was last alerted at. A volume that is no longer breached loses its level, so it can
                   page again. One that was not read keeps it, because nothing says that it recovered (#13309). */
                var lastLevels = _lastAlertedLowDisk.TryGetValue(key, out var heldVolumes)
                    ? new Dictionary<string, (double Percent, double FreeGb)>(
                        heldVolumes
                            .Select(h => (h.Key, h.Value, Read: breached.Find(v => string.Equals(v.MountPoint, h.Key, StringComparison.OrdinalIgnoreCase))))
                            .Where(h => h.Read is not null || Unread(h.Key))
                            .Select(h => KeyValuePair.Create(
                                h.Key, h.Read is { } read && double.IsNaN(h.Value.FreeGb) ? (read.FreePercent, read.FreeGb) : h.Value)),
                        StringComparer.OrdinalIgnoreCase)
                    : new Dictionary<string, (double Percent, double FreeGb)>(StringComparer.OrdinalIgnoreCase);
                _lastAlertedLowDisk[key] = lastLevels;
                var newOrWorse = breached
                    .Where(v => lastLevels.TryGetValue(v.MountPoint, out var told)
                        ? IsNewOrWorse(v, told) || (Critical(v.FreePercent, v.FreeGb) && !Critical(told.Percent, told.FreeGb))
                        : IsNewOrWorse(v, null))
                    .ToList();
                /* #5715: the tier is decided BEFORE the gate (the worst volume's, the same call that grades the fire below)
                   and is the fire's tier. A Warning incident now critically low is an escalation, and reaching Critical is
                   new information even when the free space did not drop by the worsening step, so an escalation passes the
                   worsening check and the cooldown. The alert is one per server (its cooldown and last-alerted level are
                   keyed by server and its tier comes from the worst volume), so the escalation is keyed the same way. */
                var lowDiskTier = Critical(worst.FreePercent, worst.FreeGb)
                    ? AlertSeverityLevel.Critical
                    : AlertSeverityLevel.Warning;
                var escalation = _lowDiskEscalation.IsEscalation(key, lowDiskTier);

                if (!suppressed
                    && EscalationOpensGate("Volume Free Space", key, escalation, _lastLowDiskAlert, now, alertCooldown)
                    && (escalation || newOrWorse.Count > 0))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Volume Free Space" }; /* :499 */
                    var mute = JudgeMute(muteCtx);                          /* :500 */
                    _lastLowDiskAlert[key] = now;                                   /* :501 */
                    _lastAlertedLowDisk[key] = breached                      /* :502 */
                        .Select(v => KeyValuePair.Create(v.MountPoint, (v.FreePercent, v.FreeGb)))
                        .Concat(lastLevels.Where(h => Unread(h.Key)))
                        .ToDictionary(StringComparer.OrdinalIgnoreCase);
                    var priorTier = _lowDiskEscalation.Highest(key);
                    _lowDiskEscalation.Record(key, lowDiskTier);

                    var lowDiskContext = AlertContextBuilders.BuildVolumeFreeSpaceContext(
                        fingerprintServer, ListFirst(breached, newOrWorse), lowDiskOccurrences.Decorate); /* :515 */
                    /* :516-522 — #1136: grade WARNING normally, CRITICAL when critically low. */
                    if (lowDiskContext is not null)
                    {
                        if (lowDiskTier == AlertSeverityLevel.Critical)
                        {
                            lowDiskContext.SeverityOverride = AlertSeverityLevel.Critical;
                        }

                        lowDiskContext.EscalationBypassesCooldown = escalation;
                        lowDiskContext.StandingFor = _lastAlertedLowDisk[key].Keys.ToList();
                        lowDiskContext.ValueUnit = worst.SizeUnknown ? AlertContext.GigabytesUnit : null;
                    }
                    lowDiskContext = AlertSampleAge.Stamp(lowDiskContext, "volume", AlertSampleAge.Newest(breached.Select(v => v.NewestSampleUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(lowDiskContext); /* :523 */

                    /* :525-535. ShortMessage = the toast body of :510. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Volume Free Space",
                        worst.FreeText,
                        AlertContextBuilders.FormatLowDiskThreshold(worst.SizeUnknown ? 0 : lowDiskPercent, lowDiskGb),
                        lowDiskContext, detailText,
                        NumericCurrentValue: worst.SizeUnknown ? worst.FreeGb : worst.FreePercent,
                        NumericThresholdValue: worst.SizeUnknown ? lowDiskGb : lowDiskPercent,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: lowDiskContext?.SeverityOverride,
                        ShortMessage: worst.FreeText), ct);
                    AfterFire("Volume Free Space", _lastLowDiskAlert, key, now, alertCooldown, delivery);

                    /* #4752: the worsening gate's last-alerted level was written before delivery. A fire
                       nobody received puts back the level the operator was last told about, so the retry
                       is still a fresh or worsening breach against it. */
                    if (EveryChannelFailed(delivery) || FailedSendBackoff.HeldByCooldown(delivery))
                    {
                        _lastAlertedLowDisk[key] = lastLevels;
                    }

                    /* A held Warning keeps its tier, so a Critical that rises from it passes that cooldown. */
                    if (EveryChannelFailed(delivery))
                    {
                        _lowDiskEscalation.Restore(key, priorTier);
                    }
                    readClock.Restart();
                }
            }
            else if (!wasLowDisk)
            {
                /* After a failed history read an alert from before the restart can still be open: the next check reads again. */
                if (historyRead)
                {
                    _activeLowDiskAlert[key] = false;
                }
            }
            else                                                                    /* :538 */
            {
                _activeLowDiskAlert[key] = false;
                _lowDiskEscalation.Close(key);                                      /* #5715 */
                await ClearOccurrencesAsync(key, VolumeFreeSpaceWatermarkMetric);                                   /* :540 */
                readClock.Restart();
                _lastAlertedLowDisk.TryRemove(key, out var toldVolumes);     /* :541 */
                /* #13309: a told volume that the newest readings lack did not recover, as far as anyone knows. */
                var toldMounts = standing is null
                    ? toldVolumes?.Keys ?? Enumerable.Empty<string>()
                    : AlertContextSerializer.TryReadStandingFor(standing.ContextJson)
                        ?? AlertContextBuilders.ReadHeadingVolumes(AlertContextSerializer.ReadDetailHeadings(standing.ContextJson));
                var unread = toldMounts
                    .Where(Unread).Order(StringComparer.OrdinalIgnoreCase).ToList();
                await ClearTakenOverAsync(new AlertResolution(
                    key, serverName, "Volume Free Space",
                    EscalationSeed.VolumeFreeSpaceResolvedTitle,                               /* :545 */
                    unread.Count == 0
                        ? $"{serverName}: All volumes back above threshold"     /* :546 */
                        : $"{serverName}: Volume Free Space alert resolved - no current reading for {string.Join(", ", unread)}, so the free space there could not be re-checked",
                    NotRechecked: unread.Count > 0), suppressed, now, ct);
            }
            _checkFailures.Succeeded((key, "volume free space"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "volume free space", ex, "Failed to check volume free space for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :553 */
            _readFailures?.RecordReadFailure(key, "volume free space", readClock.ElapsedMilliseconds);
        }

        return conditionPresent;
    }

    /// <summary>Whether a breached volume was not told about, or got worse since. A level with no percent on either side is
    /// compared in GB, as when a drive gets its first database file while the alert is open (#13309).</summary>
    private static bool IsNewOrWorse(VolumeFreeSpaceInfo volume, (double Percent, double FreeGb)? told) =>
        volume.SizeUnknown || (told is { } last && double.IsNaN(last.Percent))
            ? LowDiskAlertGate.ShouldAlertOnFreeGb(volume.FreeGb, told?.FreeGb)
            : LowDiskAlertGate.ShouldAlert(volume.FreePercent, told?.Percent);

    /// <summary>The levels an open fire row told each volume at: <see cref="ToldLevels"/>, and the free GB its card
    /// shows. That is rounded to a tenth, so a level within that rounding is the current one, as is one the card does not show.</summary>
    private static Dictionary<string, (double Percent, double FreeGb)> ToldVolumeLevels(
        AlertHistoryFire fire, List<VolumeFreeSpaceInfo> breached, string fingerprintServer)
    {
        var percents = ToldLevels(fire, breached, v => v.MountPoint, v => v.FreePercent,
            v => AlertContextBuilders.VolumeFreeSpaceIncidents(fingerprintServer, new[] { v }), StringComparer.OrdinalIgnoreCase);
        var details = AlertContextSerializer.ReadDetails(fire.ContextJson);
        var levels = new Dictionary<string, (double Percent, double FreeGb)>(StringComparer.OrdinalIgnoreCase);
        foreach (var volume in breached)
        {
            if (percents.TryGetValue(volume.MountPoint, out var percent))
            {
                var useShown = AlertContextBuilders.TryReadFreeGb(details, volume.MountPoint, out var shown) && Math.Abs(shown - volume.FreeGb) > 0.05;
                levels[volume.MountPoint] = (percent, useShown ? shown : volume.FreeGb);
            }
        }

        return levels;
    }

    /// <summary>Adds the volumes of the open alert that the newest reading lacks, at the level their card shows. One without a level
    /// gets NaN, and counts as told at the first level that a check reads.</summary>
    private static void AddUnreadVolumes(
        Dictionary<string, (double Percent, double FreeGb)> told, AlertHistoryFire fire, Func<string, bool> unread)
    {
        var headings = AlertContextSerializer.ReadDetailHeadings(fire.ContextJson);
        var details = AlertContextSerializer.ReadDetails(fire.ContextJson);
        foreach (var mount in (AlertContextSerializer.TryReadStandingFor(fire.ContextJson) ?? []).Where(unread))
        {
            told[mount] = (
                AlertContextBuilders.TryReadHeadingPercent(headings, mount, out var percent) ? percent : double.NaN,
                AlertContextBuilders.TryReadFreeGb(details, mount, out var freeGb) ? freeGb : double.NaN);
        }
    }

    /// <summary>The card lists a capped number of items. Past the cap, the ones that made this alert fire are listed first.</summary>
    private static List<T> ListFirst<T>(List<T> breached, List<T> newOrWorse) =>
        breached.Count <= AlertContextBuilders.CapacityCardItems
            ? breached
            : newOrWorse.Concat(breached.Except(newOrWorse)).ToList();

    /// <summary>
    /// The level each breached item was told at by an open fire row, from the percent in its card heading. An item that
    /// <see cref="AlertContext.StandingFor"/> names and the card does not counts as told at its current level, as does any item
    /// past a full card when the row has no such list. Every other item is new. The heading is rounded to a whole percent, so a level within that rounding is the current one.
    /// </summary>
    private static Dictionary<string, double> ToldLevels<T>(
        AlertHistoryFire fire, List<T> breached, Func<T, string> name, Func<T, double> percent,
        Func<T, IReadOnlyList<AlertIncident>> incidents, StringComparer comparer)
    {
        var headings = AlertContextSerializer.ReadDetailHeadings(fire.ContextJson);
        var levels = new Dictionary<string, double>(comparer);
        foreach (var item in breached)
        {
            if (!FireNamesIncident(fire, incidents(item)))
            {
                continue;
            }

            var current = percent(item);
            levels[name(item)] = AlertContextBuilders.TryReadHeadingPercent(headings, name(item), out var shown)
                && Math.Abs(shown - current) > 0.5
                    ? shown
                    : current;
        }

        var all = AlertContextSerializer.TryReadStandingFor(fire.ContextJson);
        if (all is not null || (levels.Count > 0 && AlertContextBuilders.CapacityCardWasFull(headings)))
        {
            foreach (var item in breached.Where(i => all is null || all.Contains(name(i), comparer)))
            {
                levels.TryAdd(name(item), percent(item));
            }
        }

        return levels;
    }

    /* ---------------- persistent version store (#1984) ---------------- */

    private static readonly string[] PvsCollectors = ["pvs_stats"];

    /// <summary>A database of the open PVS alert (#13785).</summary>
    /// <param name="Row">Its last breaching row.</param>
    /// <param name="SeenAt">When that row was collected, or read when it has no stamp (naive UTC).</param>
    /// <param name="AbsentSince">The first check in a row whose read had no row for it, or null when the newest check had one.</param>
    /// <param name="FromHistory">Known only by name, from the alert row before a restart, so no threshold can judge it.</param>
    private sealed record OpenPvsDatabase(PvsPressureInfo Row, DateTime SeenAt, DateTime? AbsentSince = null, bool FromHistory = false);

    /// <summary>Takes over the databases and the told levels of the alert that was open before the restart. A database whose
    /// level the card does not show gets the level NaN, and counts as told at the first level that a check reads.</summary>
    private void ResumePvsAlert(string key, AlertHistoryFire standing)
    {
        var headings = AlertContextSerializer.ReadDetailHeadings(standing.ContextJson);
        var all = AlertContextSerializer.TryReadStandingFor(standing.ContextJson);
        var names = (all ?? AlertContextBuilders.ReadHeadingDatabases(headings)).Distinct(StringComparer.Ordinal).ToList();
        _openPvsDatabases[key] = names.ConvertAll(n => new OpenPvsDatabase(
            new PvsPressureInfo { DatabaseName = n }, DateTime.SpecifyKind(standing.FireAtUtc, DateTimeKind.Unspecified), FromHistory: true));
        var levels = new Dictionary<string, double>(StringComparer.Ordinal);
        foreach (var name in names)
        {
            if (AlertContextBuilders.TryReadHeadingPercent(headings, name, out var shown))
            {
                levels[name] = shown;
            }
            else if (all is not null)
            {
                levels[name] = double.NaN;
            }
        }

        _lastAlertedPvsPercent[key] = levels;
    }

    /// <summary>
    /// The databases of the open alert after a check (#13785): the breached ones, and those that the newest collection has no row for because
    /// no run has read them since. <paramref name="stillBreached"/> judges a remembered row by the thresholds as they are now.
    /// A database that is not one of them any more loses its told level, so it can page again.
    /// </summary>
    private List<OpenPvsDatabase> TrackOpenPvsDatabases(
        string key, List<PvsPressureInfo> databases, List<PvsPressureInfo> breached, Func<PvsPressureInfo, bool> stillBreached, DateTime now)
    {
        var open = breached.ConvertAll(d => new OpenPvsDatabase(d, DateTime.SpecifyKind(d.NewestSampleUtc ?? now, DateTimeKind.Unspecified)));
        var absent = _openPvsDatabases.GetValueOrDefault(key, [])
            .Where(o => !databases.Any(d => string.Equals(d.DatabaseName, o.Row.DatabaseName, StringComparison.Ordinal))
                && (o.FromHistory || stillBreached(o.Row)))
            .ToList();
        if (absent.Count > 0)
        {
            var reads = _readAdapter.GetCollectorReads(key, PvsCollectors);
            open.AddRange(absent
                .Where(o => !EventAlertStanding.ReadAfter(reads, o.Row.DatabaseName, o.SeenAt))
                .Select(o => o with { AbsentSince = o.AbsentSince ?? now }));
        }

        _openPvsDatabases[key] = open;
        if (_lastAlertedPvsPercent.TryGetValue(key, out var levels))
        {
            _lastAlertedPvsPercent[key] = levels
                .Where(l => open.Any(o => string.Equals(o.Row.DatabaseName, l.Key, StringComparison.Ordinal)))
                .ToDictionary(
                    l => l.Key,
                    l => double.IsNaN(l.Value) && breached.Find(d => string.Equals(d.DatabaseName, l.Key, StringComparison.Ordinal)) is { } read
                        ? read.PvsPercent
                        : l.Value,
                    StringComparer.Ordinal);
        }

        return open;
    }

    /// <summary>Judges a check with no breached database (#13785). Each database has waited since its own first missing row.</summary>
    private EventAlertStanding.Verdict JudgePvsClear(string key, List<OpenPvsDatabase> open, DateTime now) =>
        open.Count == 0
            ? new EventAlertStanding.Verdict(false, null)
            : EventAlertStanding.Judge(
                open.ConvertAll(o => new AlertEventSource([o.Row.DatabaseName], 1, o.SeenAt, o.SeenAt, QuietSince: o.AbsentSince)),
                _readAdapter.GetCollectorReads(key, PvsCollectors), now, now, "version store");

    /// <summary>
    /// The ADR persistent-version-store twin of <see cref="CheckLowDiskAsync"/>: breaches on PVS percent-of-database and the GB
    /// floor (<see cref="AlertContextBuilders.GetBreachedPvsDatabases"/>), and re-fires only on a fresh or worsening breach
    /// (<see cref="PvsAlertGate"/>), because a large PVS stays allocated after its cause clears. No severity tier, as Microsoft
    /// documents no critical PVS level.
    /// </summary>
    private async Task CheckPvsPressureAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        /* #5910: the server-level percent gates the read (0 is off for this server); each database is then
           held to its own pair, and a database whose percent resolves to 0 never breaches. */
        int pvsPercent = Threshold(AlertThresholdKey.PvsThresholdPercent, key);
        if (!_settings.PvsEnabled || pvsPercent <= 0)
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var databases = await _readAdapter.GetPvsPressureAsync(key, ct);
            readClock.Restart();
            List<PvsPressureInfo> Breached(List<PvsPressureInfo> rows) => AlertContextBuilders.GetBreachedPvsDatabases(
                rows, d => (Threshold(AlertThresholdKey.PvsThresholdPercent, key, d.DatabaseName), Threshold(AlertThresholdKey.PvsFloorGb, key, d.DatabaseName)));
            var breached = Breached(databases);
            /* The first sweep of this process: an open fire row in the history is an alert from before the restart. */
            AlertHistoryFire? standing = null;
            var historyRead = true;
            if (!_activePvsAlert.TryGetValue(key, out var wasPvs) && !EndedBeforeThisSweep(key, "Version Store (PVS)"))
            {
                (historyRead, standing) = await ReadStandingFireAsync(key, "Version Store (PVS)", EscalationSeed.PvsResolvedTitle, now, ct);
                readClock.Restart();
                if (standing is not null)
                {
                    wasPvs = true;
                    ResumePvsAlert(key, standing);
                }
            }

            var open = TrackOpenPvsDatabases(key, databases, breached, row => Breached([row]).Count > 0, now);

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var pvsOccurrences = await ObserveOccurrencesAsync(
                key, PvsWatermarkMetric, AlertContextBuilders.PvsPressureIncidents(fingerprintServer, open.ConvertAll(o => o.Row)), now);
            readClock.Restart();
            if (breached.Count > 0)
            {
                ConfirmStanding(key, "Version Store (PVS)");
                var worst = breached[0];
                /* #7068: a heading holds whole percents, so ToldLevels sets the exact level where nothing moved. The cooldown
                   stamp is seeded only when no breached database is new to the row, so a new one is not held back. */
                if (standing is not null)
                {
                    var told = ToldLevels(standing, breached, d => d.DatabaseName, d => d.PvsPercent,
                        d => AlertContextBuilders.PvsPressureIncidents(fingerprintServer, new[] { d }), StringComparer.Ordinal);
                    foreach (var (database, percent) in told)
                    {
                        _lastAlertedPvsPercent[key][database] = percent;
                    }

                    if (told.Count == breached.Count)
                    {
                        _lastPvsAlert[key] = standing.FireAtUtc;
                    }
                }

                _activePvsAlert[key] = true;
                var lastLevels = _lastAlertedPvsPercent.GetValueOrDefault(key) ?? new Dictionary<string, double>(StringComparer.Ordinal);
                var newOrWorse = breached
                    .Where(d => PvsAlertGate.ShouldAlert(d.PvsPercent, lastLevels.TryGetValue(d.DatabaseName, out var told) ? told : null))
                    .ToList();
                if (!suppressed
                    && newOrWorse.Count > 0
                    && CooldownElapsed(_lastPvsAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Version Store (PVS)" };
                    muteCtx.Events = breached.ConvertAll(d => new AlertMuteEvent(d.DatabaseName)); /* #12626 */
                    var mute = JudgeMute(muteCtx);
                    _lastPvsAlert[key] = now;
                    var toldLevels = new Dictionary<string, double>(lastLevels, StringComparer.Ordinal);
                    foreach (var database in breached)
                    {
                        toldLevels[database.DatabaseName] = database.PvsPercent;
                    }

                    _lastAlertedPvsPercent[key] = toldLevels;

                    var pvsContext = AlertContextBuilders.BuildPvsPressureContext(fingerprintServer, ListFirst(breached, newOrWorse), pvsOccurrences.Decorate);
                    if (pvsContext is not null)
                    {
                        /* Read back after a restart as "these were told", so a database that no message named yet stays out. */
                        pvsContext.StandingFor = open.Select(o => o.Row.DatabaseName).Where(toldLevels.ContainsKey).ToList();
                    }

                    pvsContext = AlertSampleAge.Stamp(pvsContext, "PVS", AlertSampleAge.Newest(breached.Select(v => v.NewestSampleUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(pvsContext);

                    /* #5910: the card states the pair the worst database was held to. */
                    int worstPvsPercent = Threshold(AlertThresholdKey.PvsThresholdPercent, key, worst.DatabaseName);
                    int worstPvsFloorGb = Threshold(AlertThresholdKey.PvsFloorGb, key, worst.DatabaseName);
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Version Store (PVS)",
                        $"{worst.DatabaseName} PVS {worst.PvsPercent:F0}% of database ({worst.PvsGb:F1} GB)",
                        AlertContextBuilders.FormatPvsThreshold(worstPvsPercent, worstPvsFloorGb),
                        pvsContext, detailText,
                        NumericCurrentValue: worst.PvsPercent,
                        NumericThresholdValue: worstPvsPercent,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: null,
                        ShortMessage: $"{worst.DatabaseName} PVS {worst.PvsPercent:F0}% of database ({worst.PvsGb:F1} GB)"), ct);
                    AfterFire("Version Store (PVS)", _lastPvsAlert, key, now, alertCooldown, delivery);

                    /* #4752: same as the low-disk twin — the last-alerted level goes back to what the
                       operator was last told, so the retry is still a fresh or worsening breach. */
                    if (EveryChannelFailed(delivery) || FailedSendBackoff.HeldByCooldown(delivery))
                    {
                        _lastAlertedPvsPercent[key] = lastLevels;
                    }
                    readClock.Restart();
                }
            }
            else if (!wasPvs)
            {
                /* After a failed history read an alert from before the restart can still be open: the next check reads again. */
                if (historyRead)
                {
                    _activePvsAlert[key] = false;
                }
            }
            else if (JudgePvsClear(key, open, now) is { StaysOpen: false } clear)
            {
                _activePvsAlert[key] = false;
                _openPvsDatabases.TryRemove(key, out _);
                await ClearOccurrencesAsync(key, PvsWatermarkMetric);
                readClock.Restart();
                _lastAlertedPvsPercent.TryRemove(key, out _);
                await ClearTakenOverAsync(new AlertResolution(
                    key, serverName, "Version Store (PVS)",
                    "Version Store (PVS) Resolved",
                    clear.Reason is null ? $"{serverName}: All version stores back below threshold" : $"{serverName}: {clear.Reason}",
                    NotRechecked: clear.Reason is not null), suppressed, now, ct);
            }
            else
            {
                _activePvsAlert[key] = true;
            }
            _checkFailures.Succeeded((key, "PVS pressure"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "PVS pressure", ex, "Failed to check PVS pressure for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "PVS pressure", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- database file growth (#2349) ---------------- */

    /// <summary>
    /// The gap between <c>tempdb Space</c> and <c>Volume Free Space</c>: a file grown large that has not filled its disk.
    ///
    /// <para>Both gates are graded per server, because <c>config_alert_settings</c> is one global row. The rise gate is
    /// the event (#2157: a level alone re-pages every cooldown), the level gate is the file as a share of its
    /// volume.</para>
    ///
    /// <para>Observation sits outside the fire branch (#2216/#2362): counting only at delivery lets a file that stops
    /// breaching during a cooldown mask the next one.</para>
    ///
    /// <para>The rise gate fires once per <see cref="DatabaseFileGrowthInfo.ObservedAtUtc"/> per (server, database,
    /// file), whatever the cooldown (#3636), because collection is hourly and this check runs far more often. A file
    /// breaching the level gate re-fires on the cooldown, as does a row without a stamp.</para>
    /// </summary>
    private async Task CheckFileGrowthAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.FileGrowthEnabled)
        {
            return;
        }

        int fileGrowthLookback = Threshold(AlertThresholdKey.FileGrowthLookbackMinutes, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var files = await _readAdapter.GetDatabaseFileGrowthAsync(
                key, fileGrowthLookback, ct);
            readClock.Restart();

            /* #3539 A8c: the rise knob is MB per HOUR and the lookback is the window that rate is averaged over,
               so the builder scales the bar to that window, or to the time between the two sizes when it is longer. */
            var breached = AlertContextBuilders.GetBreachedFiles(
                files, f => FileGrowthBars(key, f.DatabaseName), fileGrowthLookback);

            var fileGrowthOccurrences = await ObserveOccurrencesAsync(
                key, FileGrowthWatermarkMetric,
                AlertContextBuilders.FileGrowthIncidents(fingerprintServer, breached), now);
            readClock.Restart();

            /* #7068: the first sizes this process reads decide about the incident the history shows open. A read
               without rows decides nothing, and neither does a failed history read. */
            var standing = files.Count == 0 || EndedBeforeThisSweep(key, FileGrowthWatermarkMetric)
                ? null
                : await ReadFirstAnsweredStandingAsync(key, FileGrowthWatermarkMetric, FileGrowthResolvedTitle, ct);
            readClock.Restart();
            if (standing?.NewestOpen() is { } openFire)
            {
                NoteIfOld(key, FileGrowthWatermarkMetric, openFire, now);
                _activeFileGrowthAlert[key] = true;
                /* After a failed history read this process can hold the alert open already, with its own databases. */
                _breachedFileGrowthDatabases[key] = _breachedFileGrowthDatabases.GetValueOrDefault(key, [])
                    .Concat(AlertContextSerializer.ReadFileGrowthDatabases(openFire.ContextJson))
                    .Concat(AlertContextSerializer.TryReadStandingFor(openFire.ContextJson) ?? [])
                    .Distinct(StringComparer.Ordinal).ToList();
            }

            if (breached.Count > 0)
            {
                var worst = breached[0];
                _activeFileGrowthAlert[key] = true;
                ConfirmStanding(key, FileGrowthWatermarkMetric);
                /* A database of the open alert that this read has no sizes for stays in it, so its clear does not call that one fine. */
                var measured = files.Select(f => f.DatabaseName).ToHashSet(StringComparer.Ordinal);
                _breachedFileGrowthDatabases[key] = breached.Select(f => f.DatabaseName)
                    .Concat(_breachedFileGrowthDatabases.GetValueOrDefault(key, []).Where(d => !measured.Contains(d)))
                    .Distinct(StringComparer.Ordinal).ToList();

                /* #3636: the observation guard, per file. A file that leaves the breached set loses its memory
                   here (a later re-entry is a new episode, like a forced plan that recovers and fails again); a
                   file that stays is news when it breaches the LEVEL gate — a standing level, re-fired by design
                   — or when its rise carries a stamp NEWER than the one this file last fired on. "Not newer"
                   rather than "equal", so an older stamp (nothing produces one today; a deleted newest row or a
                   clock step would) is not mistaken for news, and a null on either side never matches: a
                   stampless row keeps the cooldown-repeat, and a file that has not fired yet is always eligible.
                   The card is per server and carries every breached file, so ONE file with news is enough to
                   send it and every file on it is then stamped as reported. */
                var alertedObservations = _lastAlertedFileGrowthObservation.GetOrAdd(key, _ => new Dictionary<string, DateTime>(StringComparer.Ordinal));
                /* #7068: a fire left open in the history from before this process is the same incident: the files it names
                   count as already reported at its time, and its time is the cooldown stamp, so only a rise observed after it
                   (or a file it does not name) is news. */
                if (standing is not null)
                {
                    /* Each file is judged by the newest open row that names it, not by the newest row alone: two files standing
                       on one server were written by different rows. The resolution ends the whole alert (it names no file). */
                    DateTime? newestSeed = null;
                    foreach (var f in breached)
                    {
                        /* The stored file list answers for files past the five the card shows; a row from before the list
                           existed is answered from its details. */
                        if (standing.OpenFor(fire => AlertContextSerializer.ContextJsonNamesFile(
                            fire.ContextJson, f.DatabaseName, f.FileName)) is { } standingFire)
                        {
                            alertedObservations.TryAdd(FileGrowthObservationKey(f), standingFire.FireAtUtc);
                            if (newestSeed is not { } seen || standingFire.FireAtUtc > seen)
                            {
                                newestSeed = standingFire.FireAtUtc;
                            }
                        }
                    }

                    if (newestSeed is { } seeded)
                    {
                        _lastFileGrowthAlert.TryAdd(key, seeded);
                    }
                }

                var breachedKeys = new HashSet<string>(breached.Select(FileGrowthObservationKey), StringComparer.Ordinal);
                foreach (var departed in alertedObservations.Keys.Where(k => !breachedKeys.Contains(k)).ToList())
                {
                    alertedObservations.Remove(departed);
                }

                bool anyNewObservation = breached.Any(f =>
                    AlertContextBuilders.BreachesLevelGate(f, Threshold(AlertThresholdKey.FileGrowthVolumePercent, key, f.DatabaseName))
                    || !(f.ObservedAtUtc is { } observedAt
                         && alertedObservations.TryGetValue(FileGrowthObservationKey(f), out var lastAlertedAt)
                         && observedAt <= lastAlertedAt));

                if (!suppressed && anyNewObservation && CooldownElapsed(_lastFileGrowthAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Database File Growth" };
                    muteCtx.Events = breached.ConvertAll(f => new AlertMuteEvent(f.DatabaseName)); /* #12626 */
                    var mute = JudgeMute(muteCtx);
                    _lastFileGrowthAlert[key] = now;

                    /* #4752: what each file's memory held before this fire (or that it held none), so a fire
                       nobody received can put it back. If two files ever shared a key, the first prior wins. */
                    var priorObservations = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
                    foreach (var f in breached)
                    {
                        /* #3636: stamped even when muted, like the cooldown — the operator muted the server's
                           file growth, not the engine's memory of which observation it already reported. */
                        if (f.ObservedAtUtc is { } reported)
                        {
                            var observationKey = FileGrowthObservationKey(f);
                            priorObservations.TryAdd(
                                observationKey,
                                alertedObservations.TryGetValue(observationKey, out var before) ? before : (DateTime?)null);
                            alertedObservations[observationKey] = reported;
                        }
                    }

                    var context = AlertContextBuilders.BuildFileGrowthContext(
                        fingerprintServer, breached, fileGrowthOccurrences.Decorate);
                    context = AlertSampleAge.Stamp(context, "file growth", AlertSampleAge.Newest(breached.Select(f => f.ObservedAtUtc)), now);
                    /* The file list holds only what breaches now, so a held database without sizes is stored here for the next restart. */
                    var held = _breachedFileGrowthDatabases[key];
                    if (context is not null && held.Except(breached.Select(f => f.DatabaseName), StringComparer.Ordinal).Any())
                    {
                        context.StandingFor = held;
                    }
                    var detailText = AlertContextBuilders.ContextToDetailText(context);

                    /* The headline names the file, its size and its share of the volume — the three facts that
                       decide whether this is worth getting up for. The rise is in the card. */
                    var headline =
                        $"{worst.DatabaseName}.{worst.FileName} is {worst.TotalSizeGb:F1} GB "
                        + $"({(worst.VolumeTotalMb is double worstTotal && worstTotal > 0 ? $"{worst.VolumePercent:F0}% of {(string.IsNullOrEmpty(worst.VolumeMountPoint) ? "(unknown)" : worst.VolumeMountPoint)}" : "volume unknown")}), "
                        + $"grew {worst.GrowthGb:F1} GB in {worst.GrowthWindowMinutes:F0} min";

                    /* The threshold line states the rate, the minutes the worst file's bar covers and the megabytes that
                       makes (#3539 A8c), which is what the card's "Growth" figure was held to. The card's own rate is over
                       the measured span, which can be shorter on a server that started collecting recently. */
                    /* #5910: the threshold line states the bars the worst file's database was held to. */
                    var worstBars = FileGrowthBars(key, worst.DatabaseName);
                    var barMinutes = FileGrowthWindow.BarMinutes(worst, fileGrowthLookback);
                    var riseBarMb = AlertContextBuilders.FileGrowthRiseBarMb(worstBars.RiseMbPerHour, barMinutes);
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Database File Growth",
                        headline,
                        $"rise ≥ {worstBars.RiseMbPerHour} {AlertContextBuilders.FileGrowthRiseUnit} averaged over {barMinutes:F0} min "
                        + $"(≥ {riseBarMb:F0} MB in the window) or file ≥ {worstBars.VolumePercent}% of volume",
                        context, detailText,
                        NumericCurrentValue: worst.VolumePercent,
                        NumericThresholdValue: worstBars.VolumePercent,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: null,
                        ShortMessage: headline), ct);
                    AfterFire("Database File Growth", _lastFileGrowthAlert, key, now, alertCooldown, delivery);

                    /* #4752: the observation stamps above were written before delivery. A fire nobody received
                       puts each file's memory back (no entry for a file that had none), so the retry sweep still
                       reads a file whose rise is under the level gate as news; with the stamp left in place,
                       "not newer than the one this file last fired on" would hold it silent for the cooldown. */
                    if (EveryChannelFailed(delivery))
                    {
                        foreach (var (observationKey, prior) in priorObservations)
                        {
                            if (prior is { } told)
                            {
                                alertedObservations[observationKey] = told;
                            }
                            else
                            {
                                alertedObservations.Remove(observationKey);
                            }
                        }
                    }
                    readClock.Restart();
                }
            }
            else if (_activeFileGrowthAlert.TryGetValue(key, out var wasGrowing) && wasGrowing)
            {
                _activeFileGrowthAlert[key] = false;
                /* #3636: the recovery drops the server's observation memory with it, deliberately — a file
                   that recovers and later grows again is a new episode and starts with no memory, exactly as
                   the cooldown clock beside it does when the condition next fires. */
                _lastAlertedFileGrowthObservation.TryRemove(key, out _);
                _breachedFileGrowthDatabases.TryRemove(key, out var breachedDatabases);
                await ClearOccurrencesAsync(key, FileGrowthWatermarkMetric);
                readClock.Restart();

                var unread = FileGrowthWindow.UnreadReason(breachedDatabases, files, fileGrowthLookback);
                await ClearTakenOverAsync(new AlertResolution(
                    key, serverName, "Database File Growth",
                    FileGrowthResolvedTitle,
                    $"{serverName}: {unread ?? "no file is growing past the threshold or filling its volume"}",
                    NotRechecked: unread is not null), suppressed, now, ct);
            }
            _checkFailures.Succeeded((key, "database file growth"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "database file growth", ex, "Failed to check database file growth for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "database file growth", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>#3636: the per-file key of the observation memory — <c>database|file</c>, the same key
    /// <see cref="AlertContextBuilders.FileGrowthIncidents"/> fingerprints on, so the memory and the occurrence
    /// accumulator agree about what a "file" is (eight tempdb data files are eight files; a log file running
    /// away is a different incident from its data files).</summary>
    private static string FileGrowthObservationKey(DatabaseFileGrowthInfo f) => f.DatabaseName + "|" + f.FileName;
}
