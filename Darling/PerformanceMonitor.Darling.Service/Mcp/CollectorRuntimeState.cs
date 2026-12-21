/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Service;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The collector's startup verdict, published by the worker and readable without touching the store (#2953). It is the
/// third seam of the <see cref="McpRuntimeState"/> / <see cref="WebRuntimeState"/> family and answers when the store cannot.
/// <para>Fleet reads and <c>/api/fleet</c> all go through the store, so with it unreachable they fail or come back empty,
/// which reads as a UI fault. The worker's stand-down <c>return</c>s and completes the worker task successfully: the host
/// stays up, Kestrel keeps serving, and on Windows the service stays Running, so SCM recovery never fires. This verdict
/// lets <c>/api/ping</c> and the other surfaces report it.</para>
/// <para>An in-process field is the store-free read because a row, file or heartbeat table could itself be unavailable.</para>
/// <para>It is a startup verdict, not a liveness heartbeat. <see cref="CollectorPhase.Collecting"/> means the loop
/// started, not that the current sweep succeeded, and the phase is not republished per cycle. Once the store has been
/// reachable, <c>collection_log</c> and the self-alert engine cover later outages. This covers the window before the
/// first successful store interaction.</para>
/// <para>Null until the worker publishes, which a reader renders as "starting". Every collection-blocking exit publishes
/// <see cref="CollectorPhase.Stopped"/> before returning. Cancellation stays silent because the service is stopping.</para>
/// <para>One writer (the worker's startup path), many readers (web request threads). State swaps as one immutable record
/// reference, so a reader never sees a phase from one publish with an attempt count from another.</para>
/// <para>One file, for the one reader that cannot make a request (#4733). A compose healthcheck runs in an image with no
/// <c>curl</c>, so it cannot ask <c>/api/ping</c>. Given a path (the <c>DARLING_STOPPED_MARKER</c> environment variable,
/// read in <c>Program.cs</c>), this class keeps a marker file present exactly while the phase is
/// <see cref="CollectorPhase.Stopped"/>. The in-process field stays the source of truth. Without a path nothing here
/// touches the file system.</para>
/// </summary>
public sealed class CollectorRuntimeState
{
    /// <summary>
    /// Where the collector is relative to having started collecting: fine, not yet, failing but recovering on its own, and
    /// failed until somebody intervenes. The last two stay apart so a two-second store restart and a migration rung that can
    /// never apply do not read the same.
    /// </summary>
    public enum CollectorPhase
    {
        /// <summary>A collection-blocking startup step failed with something
        /// <c>StartupFailureTriage.IsRetryable</c> accepted, and is being retried on its budget. Transient
        /// by classification: this becomes <see cref="Collecting"/> or <see cref="Stopped"/> within
        /// <c>StartupFailureTriage.RetryBudget</c>.</summary>
        Retrying,

        /// <summary>A collection-blocking startup step failed terminally. Collection does not start for
        /// the life of this process and no amount of waiting changes that — the process must be restarted
        /// after fixing whatever <see cref="Snapshot.Detail"/> names.</summary>
        Stopped,

        /// <summary>The collection loop started. See the class remarks for why this is not a claim about
        /// the current sweep.</summary>
        Collecting,
    }

    /// <summary>
    /// The collection-blocking startup step a <see cref="CollectorPhase.Retrying"/> or <see cref="CollectorPhase.Stopped"/>
    /// phase is about (the three sites <c>StartupFailureTriage</c> classifies), so a reader can say where the start stopped
    /// without parsing the message.
    /// </summary>
    public enum StartupStep
    {
        /// <summary>Loading or validating <c>darling.json</c>.</summary>
        Configuration,

        /// <summary>Bootstrapping the bundled managed PostgreSQL (Windows, <c>postgres.managed = true</c>).</summary>
        ManagedStore,

        /// <summary>Opening the store connection and applying the migration ladder.</summary>
        Store,
    }

    /// <summary>
    /// The fixed <see cref="Snapshot.Detail"/> text for each step's failure (#4316). <c>Detail</c> leaves the process in
    /// <c>/api/ping</c>'s body. In loopback mode any local process reaches it with no token, and in network mode a signed-in
    /// caller still is not the service log. An exception message can carry a connection string, a file path or an inner
    /// exception chain. The LogWarning/LogCritical beside each <see cref="PublishRetrying"/>/<see cref="PublishStopped"/>
    /// call logs the full text to the service log.
    /// </summary>
    private static readonly Dictionary<StartupStep, string> FailureDetailByStep =
        new()
        {
            [StartupStep.Configuration] =
                "Loading or validating the configuration failed. The service log has the full error.",
            [StartupStep.ManagedStore] =
                "Bootstrapping the managed PostgreSQL store failed. The service log has the full error.",
            [StartupStep.Store] =
                "The store connection or migration failed. The service log has the full error.",
        };

    /// <summary>The fixed, non-exception <see cref="Snapshot.Detail"/> text to publish for
    /// <paramref name="step"/>'s failure. See <see cref="FailureDetailByStep"/> for why this replaces
    /// <c>ex.Message</c> at every <see cref="PublishRetrying"/>/<see cref="PublishStopped"/> call site.</summary>
    public static string FailureDetailFor(StartupStep step) => FailureDetailByStep[step];

    /// <summary>Appends the sustained-retry phrase to <paramref name="detail"/> (#4508), so every reader of
    /// <see cref="Snapshot.Detail"/> sees the same text once a step has spent its fast budget
    /// (<c>StartupFailureTriage.RetryBudget</c>) and retries every <c>StartupFailureTriage.SustainedRetryDelay</c> with no
    /// cap. Built from those constants and <paramref name="attempt"/>, never a literal.</summary>
    internal static string SustainedRetryDetail(string detail, int attempt)
        => $"{detail} \u2014 retrying every {(int)StartupFailureTriage.SustainedRetryDelay.TotalSeconds}s, "
            + $"attempt {attempt} (past the {(int)StartupFailureTriage.RetryBudget.TotalSeconds}s fast budget)";

    /// <summary>
    /// The fixed <see cref="Snapshot.Detail"/> for the one ManagedStore stand-down not on an exception path (#4316):
    /// <c>postgres.managed = true</c> asked for the bundled runtime and its DPAPI-protected credential on a host that has
    /// neither. Published by <see cref="PublishManagedStoreNeedsWindows"/>.
    /// </summary>
    public const string ManagedStoreNeedsWindowsDetail =
        "postgres.managed = true requires Windows; set postgres.managed = false and point postgres.connectionString "
        + "at your own PostgreSQL instead.";

    /// <summary>
    /// A coherent published snapshot; null until the worker first publishes.
    /// </summary>
    /// <param name="Phase">Where the collector is relative to having started collecting.</param>
    /// <param name="Step">The startup step the phase is about, null for <see cref="CollectorPhase.Collecting"/>.</param>
    /// <param name="Detail">The step's fixed failure sentence (<see cref="FailureDetailFor"/>), the joined configuration
    /// problems, or the not-Windows sentence, never exception text (#4316). Null for <see cref="CollectorPhase.Collecting"/>.
    /// Once <see cref="Sustained"/> is true the <see cref="SustainedRetryDetail"/> phrase is appended (#4508).</param>
    /// <param name="Attempt">The attempt in flight. Zero outside <see cref="CollectorPhase.Retrying"/>.</param>
    /// <param name="Attempts">The attempt cap the retry budget allows. Zero once <see cref="Sustained"/> is true (#4508),
    /// so a reader never sees "attempt 30 of 25".</param>
    /// <param name="AsOfUtc">When this phase was published: for <see cref="CollectorPhase.Collecting"/> when collection
    /// started, for the failure phases when the failure was last observed.</param>
    /// <param name="Sustained">True once a <see cref="CollectorPhase.Retrying"/> step has spent its fast budget and moved to
    /// the slower unbounded retry (#4508), see <see cref="DarlingWebEndpoints.DescribePing"/>. Always false outside
    /// <see cref="CollectorPhase.Retrying"/>. Defaults to false.</param>
    public sealed record Snapshot(
        CollectorPhase Phase,
        StartupStep? Step,
        string? Detail,
        int Attempt,
        int Attempts,
        DateTime AsOfUtc,
        bool Sustained = false);

    private volatile Snapshot? _current;

    private readonly string? _stoppedMarkerPath;
    private readonly ILogger? _logger;
    private int _markerFaultLogged;

    /// <summary>
    /// Creates the state, optionally with the path of the stopped-collection marker (#4733).
    /// <para>After a terminal startup verdict the process stays up on purpose, so a container never notices that collection
    /// stopped. The compose healthcheck for the <c>darling</c> service tests for this file, so the container is unhealthy
    /// while the phase is <see cref="CollectorPhase.Stopped"/>. It is a file because the image has no <c>curl</c>.</para>
    /// <para><paramref name="stoppedMarkerPath"/> is null, empty or whitespace for the Windows service and non-compose
    /// deployments, and then nothing is written, removed or logged. When set, the previous run's marker is removed here,
    /// since a restarted container keeps its <c>/tmp</c> and would report the old verdict.</para>
    /// </summary>
    /// <param name="stoppedMarkerPath">Where to write the marker, or null for none, read from
    /// <c>DARLING_STOPPED_MARKER</c> once in <c>Program.cs</c>.</param>
    /// <param name="logger">Where a fault writing or removing the marker is logged (once, at Warning).</param>
    public CollectorRuntimeState(string? stoppedMarkerPath = null, ILogger? logger = null)
    {
        _stoppedMarkerPath = string.IsNullOrWhiteSpace(stoppedMarkerPath) ? null : stoppedMarkerPath.Trim();
        _logger = logger;

        RemoveStoppedMarker();
    }

    /// <summary>Publishes a classified-transient failure of <paramref name="step"/> that is being retried (worker only).
    /// The detail is always <see cref="FailureDetailFor"/>, and no <c>string</c> parameter exists for a caller to pass
    /// <c>ex.Message</c> (#4316). <paramref name="sustained"/> is true once the fast retry budget is spent and the loop
    /// retries slower and unbounded (#4508). <paramref name="attempts"/> is then published as zero, since the spent cap would
    /// render as "attempt 30 of 25". When sustained, <see cref="Snapshot.Detail"/> also gets the
    /// <see cref="SustainedRetryDetail"/> phrase, so a reader of the text can tell the retry is unbounded.</summary>
    public void PublishRetrying(StartupStep step, int attempt, int attempts, bool sustained = false)
    {
        var wasStopped = _current?.Phase == CollectorPhase.Stopped;

        _current = new Snapshot(
            CollectorPhase.Retrying, step,
            sustained
                ? SustainedRetryDetail(FirstLineOf(FailureDetailFor(step)), attempt)
                : FirstLineOf(FailureDetailFor(step)),
            attempt, sustained ? 0 : attempts, DateTime.UtcNow, sustained);

        if (wasStopped)
        {
            RemoveStoppedMarker();
        }
    }

    /// <summary>Publishes a terminal failure of <paramref name="step"/> (worker only), from each exception-path
    /// collection-blocking exit, after the critical log line so a throw here cannot cost the operator that line. The detail is
    /// always <see cref="FailureDetailFor"/>. <see cref="PublishConfigurationProblems"/> and
    /// <see cref="PublishManagedStoreNeedsWindows"/> are the non-exception stand-downs and publish their own detail through
    /// <see cref="PublishStoppedCore"/>.</summary>
    public void PublishStopped(StartupStep step) => PublishStoppedCore(step, FailureDetailFor(step));

    /// <summary>Publishes a terminal Configuration stand-down for a rejected <paramref name="config"/> (worker only, #2953):
    /// every <see cref="DarlingConfig.Validate"/> problem joined with <c>"; "</c>, not just the first, since a ping body naming
    /// one of several would send an operator to fix a config that still would not start. Sanitized and capped by
    /// <see cref="PublishStoppedCore"/>. It takes the config, not a string or list, so no caller has a seat for exception
    /// text (#4316).</summary>
    public void PublishConfigurationProblems(DarlingConfig config)
        => PublishStoppedCore(StartupStep.Configuration, ConfigurationProblemsDetail(config.Validate()));

    /// <summary>Every problem <see cref="DarlingConfig.Validate"/> found, joined with <c>"; "</c> (#2953).
    /// Pure, so the join is testable on its own; only <see cref="PublishConfigurationProblems"/>
    /// publishes it.</summary>
    internal static string ConfigurationProblemsDetail(IReadOnlyList<string> problems) => string.Join("; ", problems);

    /// <summary>Publishes the terminal ManagedStore stand-down for the one config combination that reaches
    /// neither a retry nor an exception: <c>postgres.managed = true</c> on a non-Windows host (worker
    /// only).</summary>
    public void PublishManagedStoreNeedsWindows()
        => PublishStoppedCore(StartupStep.ManagedStore, ManagedStoreNeedsWindowsDetail);

    /// <summary>Publishes the terminal Configuration stand-down for a credentials directory another user owns or the
    /// service's user cannot list (worker only; #8141). The detail is the refusal's sentence: a path, two user ids and a
    /// fixed command, never exception text.</summary>
    internal void PublishCredentialDirectoryRefused(ComposeCredentialDirectoryRefusal refusal)
        => PublishStoppedCore(StartupStep.Configuration, refusal.Sentence);

    /// <summary>The shared body every terminal stand-down publishes through, whatever its detail's source —
    /// an exception's fixed sentence (<see cref="PublishStopped"/>), the joined config problems
    /// (<see cref="PublishConfigurationProblems"/>), or the not-Windows sentence
    /// (<see cref="PublishManagedStoreNeedsWindows"/>).</summary>
    private void PublishStoppedCore(StartupStep step, string detail)
    {
        var stopped = new Snapshot(CollectorPhase.Stopped, step, FirstLineOf(detail), 0, 0, DateTime.UtcNow);
        _current = stopped;

        /* #4733: the marker the compose healthcheck tests for, written after the snapshot is published and
           on the one path every route to Stopped shares. It never throws, so it cannot cost the settle call
           below or the worker's return its turn. */
        WriteStoppedMarker(stopped);

        /* #3914: every one of these stand-downs comes before role provisioning, so a web or MCP host in a
           container waiting to hear whether the compose store's roles were provisioned would otherwise wait for
           a verdict that never comes. It connects with its role's credential from an earlier start instead, or as
           the owner when the service holds none, and its warning says which and why. The exception is the
           credentials-directory stand-down (#8141): there the host's unmanaged resolve (DarlingStoreLogins) logs
           the refusal sentence and returns null, so the surface stays down instead. */
        DarlingStoreLogins.SettleComposeStoreVerdict(
            $"The collector stopped before it could provision the store's roles ({step}: {FirstLineOf(detail)}).");
    }

    /// <summary>Publishes that the collection loop started (worker only; called once, where the loop logs
    /// that it began).</summary>
    public void PublishCollecting()
    {
        var wasStopped = _current?.Phase == CollectorPhase.Stopped;

        _current = new Snapshot(CollectorPhase.Collecting, null, null, 0, 0, DateTime.UtcNow);

        if (wasStopped)
        {
            RemoveStoppedMarker();
        }
    }

    /// <summary>What the marker holds: the moment collection stopped, then the snapshot's
    /// <see cref="Snapshot.Detail"/> — the text <c>/api/ping</c> already serves, so it is as safe to show
    /// here as there (#4733). Two lines, so <c>cat</c> on the file answers "since when, and why".</summary>
    internal static string StoppedMarkerText(Snapshot stopped)
        => stopped.AsOfUtc.ToString("O", CultureInfo.InvariantCulture) + Environment.NewLine
           + stopped.Detail + Environment.NewLine;

    /// <summary>Writes the stopped-collection marker (#4733). Nothing without a path; a fault is logged once
    /// and swallowed, because this runs on the worker's stand-down path and a marker that could throw would
    /// cost the operator the verdict it exists to report.</summary>
    private void WriteStoppedMarker(Snapshot stopped)
    {
        if (_stoppedMarkerPath is null)
        {
            return;
        }

        try
        {
            File.WriteAllText(_stoppedMarkerPath, StoppedMarkerText(stopped));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogMarkerFaultOnce("write", ex);
        }
    }

    /// <summary>Removes the stopped-collection marker (#4733): on creation, for the previous run's leftover,
    /// and when the phase leaves <see cref="CollectorPhase.Stopped"/>. Nothing without a path, and nothing
    /// to do when the file is not there. A fault is logged once and swallowed.</summary>
    private void RemoveStoppedMarker()
    {
        if (_stoppedMarkerPath is null)
        {
            return;
        }

        try
        {
            File.Delete(_stoppedMarkerPath);
        }
        catch (DirectoryNotFoundException)
        {
            /* No directory, so no marker. Windows reports it where Unix reports nothing; either way there is
               nothing to remove. */
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogMarkerFaultOnce("remove", ex);
        }
    }

    /// <summary>One Warning for the process, whichever direction faulted first: a path that cannot be written
    /// or removed will fault again on every publish, and the point is to say so once, not per publish.</summary>
    private void LogMarkerFaultOnce(string action, Exception ex)
    {
        if (Interlocked.Exchange(ref _markerFaultLogged, 1) != 0)
        {
            return;
        }

        _logger?.LogWarning(
            "Could not {Action} the stopped-collection marker {Path} ({Message}). The compose healthcheck tests for that file, so the container's health may not show whether collection has stopped.",
            action, _stoppedMarkerPath, ex.Message);
    }

    /// <summary>The latest published snapshot, or null when the worker has not reached a verdict yet.</summary>
    public Snapshot? Read() => _current;

    /// <summary>Whether each generic webhook destination has a signing key, and when a rotation window ends (#5998). The worker
    /// publishes it when it applies the store's configuration; the web page reads it. It holds no key text.</summary>
    public WebhookSigningStatusBoard SigningStatus { get; } = new();

    /// <summary>
    /// The first line of a failure message, CR-trimmed and length-capped, like <c>DarlingCliCommands.FirstLineOf</c> and
    /// <c>ViewerStoreUnreachableException</c>.
    /// <para><paramref name="detail"/> is never a driver or server exception message (#4316). This stays as a backstop
    /// because <c>DarlingConfig.Validate</c>'s problem list has no bound, so a config with many or long problems can be
    /// multi-line or past the cap.</para>
    /// <para>The cap bounds what leaves the process in the ping body. Truncation is marked, so a reader can tell a
    /// shortened message and go to the log.</para>
    /// </summary>
    internal static string FirstLineOf(string detail)
    {
        var line = (detail ?? string.Empty).Split('\n')[0].TrimEnd('\r');

        return line.Length <= MaxDetailLength ? line : line[..MaxDetailLength] + "…";
    }

    /// <summary>How much of a failure message travels in the ping body. Generous enough for the shapes that
    /// actually arrive — a fixed failure sentence, or a handful of joined configuration problems — and
    /// finite because the configuration-problem list <c>DarlingConfig.Validate</c> returns has no bound, so
    /// the cap stays a backstop rather than a limit this process would otherwise never reach.</summary>
    internal const int MaxDetailLength = 400;
}
