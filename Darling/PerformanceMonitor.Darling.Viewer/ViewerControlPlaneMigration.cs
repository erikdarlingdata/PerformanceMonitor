/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.Versioning;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One-time import of a pre-Stage-3b viewer's OPERATIONAL settings (alert engine, automated analysis, SMTP and Teams/Slack
/// delivery, MCP toggle) from <c>viewer-settings.json</c> (<see cref="ViewerAppSettings"/>) into the control-plane store, the
/// operational twin of <see cref="ViewerServerMigration"/>. The store is the source of truth for what the running service honors.
///
/// <para>Defaults-only, no clobber: a section is imported ONLY when the store's copy is still at the V17 seed defaults AND the
/// viewer's copy differs from them. A tuned store is never overwritten and an un-customized viewer writes nothing (no
/// <c>config_version</c> bump). A marker file guards it after a clean pass. Read-only seats and a disconnected viewer skip it,
/// and a <see cref="ViewerReadOnlyException"/> mid-pass leaves the marker unwritten so a later writable run finishes.</para>
///
/// <para>Secrets: the SMTP password comes from Windows Credential Manager and is sealed to the service's published key for the
/// host, port, SSL flag and user name it is written with (#5366). Teams/Slack URLs carry as the store's plain-text channel URLs.
/// The SMTP path is Windows-only, the alert, analysis and MCP imports are not.</para>
///
/// <para>No schedule import: the viewer never had a local collector-schedule editor, so there is nothing to carry.</para>
/// </summary>
public sealed class ViewerControlPlaneMigration
{
    private readonly ViewerAppSettings _appSettings;
    private readonly string _markerPath;

    /// <param name="appSettings">The loaded viewer app settings (the pre-Stage-3b operational values).</param>
    /// <param name="markerPath">Override the once-marker path (tests pass a temp file); null uses <see cref="DefaultMarkerPath"/>.</param>
    public ViewerControlPlaneMigration(ViewerAppSettings appSettings, string? markerPath = null)
    {
        _appSettings = appSettings ?? throw new ArgumentNullException(nameof(appSettings));
        _markerPath = markerPath ?? DefaultMarkerPath();
    }

    /// <summary>%APPDATA%\PerformanceMonitorDarling\viewer-controlplane-migrated.marker.</summary>
    public static string DefaultMarkerPath()
    {
        var directory = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData),
            "PerformanceMonitorDarling");
        return Path.Combine(directory, "viewer-controlplane-migrated.marker");
    }

    /// <summary>True once the migrate-in has completed a clean pass (the marker exists).</summary>
    public bool AlreadyMigrated => File.Exists(_markerPath);

    /// <summary>
    /// Imports every still-default store section the viewer has a customization for, then writes the marker. Returns 0 when the
    /// viewer is disconnected, read-only or already migrated, else the sections written. A <see cref="ViewerReadOnlyException"/>
    /// mid-pass stops without marking done, so a later writable run retries.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public async Task<int> MigrateAsync(ViewerDataService? dataService, CancellationToken cancellationToken = default)
    {
        if (dataService is null || dataService.IsReadOnly || AlreadyMigrated)
        {
            return 0;
        }

        /* Wait for the service to finish seeding before importing. config_service is written LAST (its presence
           marks the seed complete), so on a reachable-but-unseeded (or partially-seeded) store every section
           read returns null: importing nothing AND burning the once-marker would strand the operator's pre-3b
           settings forever, and a partial seed would drop the MCP section. Return WITHOUT the marker so a
           later, fully-seeded run carries everything across. */
        if (!await dataService.IsConfigSeededAsync(cancellationToken))
        {
            return 0;
        }

        var imported = 0;
        var deferred = false;
        try
        {
            /* Alerts + automated analysis. */
            var storeAlerts = await dataService.GetAlertSettingsAsync(cancellationToken);
            var viewerAlerts = BuildAlertRow(_appSettings);
            if (storeAlerts is not null && ShouldImportAlerts(storeAlerts, viewerAlerts))
            {
                await dataService.UpsertAlertSettingsAsync(viewerAlerts, cancellationToken);
                imported++;
            }

            /* SMTP + Teams/Slack delivery (secrets from the old vault, re-sealed for the service). */
            var storeNotify = await dataService.GetNotificationAsync(cancellationToken);
            var smtpPassword = ViewerSecretStore.GetSmtpPassword();
            var viewerNotify = BuildNotificationRow(
                _appSettings,
                ViewerSecretStore.GetTeamsWebhookUrl(),
                ViewerSecretStore.GetSlackWebhookUrl());
            if (storeNotify is not null && ShouldImportNotification(storeNotify, viewerNotify))
            {
                /* The SMTP password is sealed to the service's key for the host, port, SSL flag and user name it is
                   written with (#5366). With no key to seal with, the section waits for a later run, with the marker unwritten. */
                var sealOutcome = _appSettings.SmtpEnabled
                    ? await SealSmtpPasswordAsync(dataService, viewerNotify, smtpPassword, cancellationToken)
                    : SmtpSealOutcome.Done;
                /* The Teams and Slack URLs are sealed the same way, to the settings row's own binding. */
                if (sealOutcome != SmtpSealOutcome.NoKey)
                {
                    sealOutcome = await SealWebhookValuesAsync(dataService, viewerNotify, cancellationToken);
                }

                if (sealOutcome == SmtpSealOutcome.NoKey)
                {
                    deferred = true;
                }
                else
                {
                    await dataService.UpsertNotificationAsync(viewerNotify, cancellationToken);
                    imported++;
                }
            }

            /* MCP toggle/port (config_service, UPDATE-only; preserve the store's current capture_plans). The web
               dashboard columns (#1562) are carried through from the viewer's local settings — they default to
               the store defaults (off / 5153) for a pre-web viewer, so this is a no-op unless the operator set them. */
            var storeService = await dataService.GetServiceConfigAsync(cancellationToken);
            if (storeService is not null && ShouldImportMcp(storeService, _appSettings))
            {
                /* #2167: carry the store's current backfill flag through unchanged — this migration imports
                   MCP/web settings and must never flip an operator's backfill switch as a side effect. */
                await dataService.UpdateServiceFlagsAsync(
                    storeService.CapturePlans, _appSettings.McpEnabled, _appSettings.McpPort,
                    _appSettings.WebEnabled, _appSettings.WebPort, storeService.QueryStoreBackfillEnabled,
                    storeService.QueryStoreTextBudgetMb, storeService.MaxConcurrentSweeps, storeService.QueryStoreFetchTopN,
                    storeService.PlanContentRetentionDays, storeService.ComposeStatementTimeoutSeconds, storeService.PlanXmlCompression, cancellationToken);
                imported++;
            }
        }
        catch (ViewerReadOnlyException)
        {
            /* Grants tightened under us — leave the marker unwritten so a later writable run finishes. */
            ViewerLogger.Warn("ViewerControlPlaneMigration", "Store went read-only mid-migrate; will retry next run.");
            return imported;
        }

        if (!deferred)
        {
            WriteMarker();
        }

        return imported;
    }

    /// <summary>How sealing the SMTP password for the migration went.</summary>
    internal enum SmtpSealOutcome
    {
        /// <summary>The row carries the sealed password, or there was no password to seal.</summary>
        Done,

        /// <summary>A password needs sealing and the service's key could not be had: the section is left for a later run.</summary>
        NoKey,
    }

    /// <summary>
    /// Seals the old SMTP password into <paramref name="row"/> for the host, port, SSL flag and user name the row carries (#5366).
    /// With no window to ask in, a changed key is refused. A password that cannot be stored (invalid text) is left out and logged
    /// without its value.
    /// </summary>
    internal static async Task<SmtpSealOutcome> SealSmtpPasswordAsync(
        ViewerDataService dataService, NotificationRow row, string? smtpPassword, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(smtpPassword))
        {
            row.SmtpEncryptedPassword = null;
            return SmtpSealOutcome.Done;
        }

        var key = await ViewerPasswordKey.GetSealKeyAsync(dataService, null, cancellationToken);
        if (key.Sealer is null)
        {
            ViewerLogger.Warn("ViewerControlPlaneMigration", "The SMTP password was not moved yet: " + key.Refusal);
            return SmtpSealOutcome.NoKey;
        }

        try
        {
            row.SmtpEncryptedPassword = key.Sealer.SealSmtp(smtpPassword, row.SmtpHost, row.SmtpPort, row.SmtpUseSsl, row.SmtpUsername);
        }
        catch (ViewerPasswordRefusedException ex)
        {
            row.SmtpEncryptedPassword = null;
            ViewerLogger.Warn("ViewerControlPlaneMigration", "The SMTP password was not moved: " + ex.Message);
        }

        return SmtpSealOutcome.Done;
    }

    /// <summary>
    /// Seals the Teams and Slack webhook URLs for the settings row and each channel's proxy (#5366), with the service's key. With
    /// no key the section waits for a later run (<see cref="SmtpSealOutcome.NoKey"/>). A URL that cannot be stored is left out
    /// and logged without its value.
    /// </summary>
    internal static async Task<SmtpSealOutcome> SealWebhookValuesAsync(
        ViewerDataService dataService, NotificationRow row, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(row.TeamsUrl) && string.IsNullOrWhiteSpace(row.SlackUrl))
        {
            return SmtpSealOutcome.Done;
        }

        var key = await ViewerPasswordKey.GetSealKeyAsync(dataService, null, cancellationToken);
        if (key.Sealer is null)
        {
            ViewerLogger.Warn("ViewerControlPlaneMigration", "The webhook URLs were not moved yet: " + key.Refusal);
            return SmtpSealOutcome.NoKey;
        }

        SealWebhookValues(row, key.Sealer);
        return SmtpSealOutcome.Done;
    }

    /// <summary>Seals the row's Teams and Slack URLs with <paramref name="sealer"/> (pure). A URL that cannot be stored is
    /// emptied and logged, and does not stop the other from moving.</summary>
    internal static void SealWebhookValues(NotificationRow row, ViewerPasswordSealer sealer)
    {
        var teams = row.TeamsUrl;
        var slack = row.SlackUrl;
        try
        {
            ViewerWebhookSealing.ResolveSettingsRow(row, null, sealer, null);
        }
        catch (ViewerPasswordRefusedException)
        {
            /* One value cannot be stored: seal each on its own so a good one still moves. */
            row.TeamsUrl = SealOne(new NotificationRow { TeamsUrl = teams, TeamsProxy = row.TeamsProxy }, sealer, "Teams webhook URL")?.TeamsUrl ?? "";
            row.SlackUrl = SealOne(new NotificationRow { SlackUrl = slack, SlackProxy = row.SlackProxy }, sealer, "Slack webhook URL")?.SlackUrl ?? "";
        }
    }

    private static NotificationRow? SealOne(NotificationRow single, ViewerPasswordSealer sealer, string label)
    {
        try
        {
            ViewerWebhookSealing.ResolveSettingsRow(single, null, sealer, null);
            return single;
        }
        catch (ViewerPasswordRefusedException ex)
        {
            ViewerLogger.Warn("ViewerControlPlaneMigration", $"The {label} was not moved: {ex.Message}");
            return null;
        }
    }

    /// <summary>Projects the viewer's alert + analysis app settings onto a store row (pure — pinned by tests).</summary>
    public static AlertSettingsRow BuildAlertRow(ViewerAppSettings s)
    {
        ArgumentNullException.ThrowIfNull(s);
        return new AlertSettingsRow
        {
            Enabled = s.AlertsEnabled,
            /* V20: carry a pre-3b viewer's connection-change notify choice into the store now that the service
               honors it (was a dead knob before V20). Fresh-viewer default matches Defaults() → nothing imported. */
            NotifyConnectionChanges = s.NotifyConnectionChanges,
            CpuEnabled = s.AlertCpuEnabled,
            CpuThresholdPercent = s.AlertCpuThreshold,
            CpuMode = ViewerDataService.MapCpuModeToStore(s.AlertCpuMode),
            BlockingEnabled = s.AlertBlockingEnabled,
            BlockingCountThreshold = s.AlertBlockingThreshold,
            DeadlockEnabled = s.AlertDeadlockEnabled,
            DeadlockCountThreshold = s.AlertDeadlockThreshold,
            PoisonWaitEnabled = s.AlertPoisonWaitEnabled,
            PoisonWaitThresholdMs = s.AlertPoisonWaitThresholdMs,
            LongRunningQueryEnabled = s.AlertLongRunningQueryEnabled,
            LongRunningQueryThresholdMinutes = s.AlertLongRunningQueryThresholdMinutes,
            TempDbSpaceEnabled = s.AlertTempDbSpaceEnabled,
            TempDbSpaceThresholdPercent = s.AlertTempDbSpaceThresholdPercent,
            LowDiskEnabled = s.AlertLowDiskEnabled,
            LowDiskThresholdPercent = s.AlertLowDiskThresholdPercent,
            LowDiskThresholdGb = s.AlertLowDiskThresholdGb,
            LongRunningJobEnabled = s.AlertLongRunningJobEnabled,
            LongRunningJobMultiplier = s.AlertLongRunningJobMultiplier,
            LongRunningJobMaxMinutes = s.AlertLongRunningJobMaxMinutes,
            FailedJobEnabled = s.AlertFailedJobEnabled,
            FailedJobLookbackMinutes = s.AlertFailedJobLookbackMinutes,
            CooldownMinutes = s.AlertCooldownMinutes,
            ExcludedDatabases = new List<string>(s.AlertExcludedDatabases ?? new List<string>()),
            AnalysisEnabled = s.AnalysisEnabled,
            AnalysisIntervalMinutes = s.AnalysisIntervalMinutes,
            AnalysisNotificationsEnabled = s.AnalysisNotificationsEnabled,
            AnalysisNotifySeverity = s.AnalysisNotifySeverity,
            /* #1141/#1236: carry a pre-3b viewer's delivery customization into the store now that the service
               honors it (was a dead knob before V18). Fresh-viewer defaults match Defaults() → nothing imported. */
            DeliveryMode = (s.AlertDeliveryMode is "Summary" or "PerEvent") ? s.AlertDeliveryMode : "Summary",
            PerEventMax = s.AlertPerEventMaxPerCycle,
            /* V20: carry a pre-3b viewer's long-running-query read customization into the store now that the
               service honors it (was a dead knob before V20). Fresh-viewer defaults match Defaults() → nothing imported. */
            LongRunningQueryMaxResults = s.AlertLongRunningQueryMaxResults,
            LongRunningQueryExcludeSpServerDiagnostics = s.AlertLongRunningQueryExcludeSpServerDiagnostics,
            LongRunningQueryExcludeWaitFor = s.AlertLongRunningQueryExcludeWaitFor,
            LongRunningQueryExcludeBackups = s.AlertLongRunningQueryExcludeBackups,
            LongRunningQueryExcludeMiscWaits = s.AlertLongRunningQueryExcludeMiscWaits,
            LongRunningQueryExcludeCdc = s.AlertLongRunningQueryExcludeCdc,
        };
    }

    /// <summary>
    /// Projects the viewer's SMTP and webhook settings plus the vault secrets onto a store row (pure). A DISABLED channel writes
    /// EMPTY key fields (SMTP host/from/to, a webhook URL) because the service derives enablement from non-empty fields. The SMTP
    /// password is sealed separately by <see cref="SealSmtpPasswordAsync"/> once the row's host, port, SSL flag and user are known.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static NotificationRow BuildNotificationRow(ViewerAppSettings s, string teamsUrl, string slackUrl)
    {
        ArgumentNullException.ThrowIfNull(s);
        var row = new NotificationRow
        {
            EmailCooldownMinutes = s.EmailCooldownMinutes,
        };

        if (s.SmtpEnabled)
        {
            row.SmtpHost = s.SmtpServer ?? "";
            row.SmtpPort = s.SmtpPort;
            row.SmtpUseSsl = s.SmtpUseSsl;
            row.SmtpUsername = string.IsNullOrWhiteSpace(s.SmtpUsername) ? null : s.SmtpUsername;
            row.SmtpFromAddress = s.SmtpFromAddress ?? "";
            row.SmtpRecipients = s.SmtpRecipients ?? "";
        }

        if (s.TeamsWebhookEnabled)
        {
            row.TeamsUrl = teamsUrl ?? "";
            row.TeamsProxy = s.TeamsProxyAddress ?? "";
        }

        if (s.SlackWebhookEnabled)
        {
            row.SlackUrl = slackUrl ?? "";
            row.SlackProxy = s.SlackProxyAddress ?? "";
        }

        return row;
    }

    /// <summary>Import alerts only when the store section is untouched (defaults) AND the viewer has a real
    /// customization to carry — never clobber an operator-tuned store, never write defaults-over-defaults.</summary>
    public static bool ShouldImportAlerts(AlertSettingsRow storeRow, AlertSettingsRow viewerRow)
    {
        ArgumentNullException.ThrowIfNull(storeRow);
        ArgumentNullException.ThrowIfNull(viewerRow);
        return storeRow.ValueEquals(AlertSettingsRow.Defaults()) && !viewerRow.ValueEquals(AlertSettingsRow.Defaults());
    }

    /// <summary>Import notification config only when the store section is untouched AND the viewer differs.</summary>
    public static bool ShouldImportNotification(NotificationRow storeRow, NotificationRow viewerRow)
    {
        ArgumentNullException.ThrowIfNull(storeRow);
        ArgumentNullException.ThrowIfNull(viewerRow);
        return storeRow.ValueEquals(NotificationRow.Defaults()) && !viewerRow.ValueEquals(NotificationRow.Defaults());
    }

    /// <summary>Import the MCP toggle/port only when the store's MCP flags are still at defaults AND the viewer
    /// differs (capture_plans/paused are not viewer-local, so they don't gate this).</summary>
    public static bool ShouldImportMcp(ServiceConfigRow storeRow, ViewerAppSettings viewer)
    {
        ArgumentNullException.ThrowIfNull(storeRow);
        ArgumentNullException.ThrowIfNull(viewer);
        var storeAtMcpDefaults = !storeRow.McpEnabled && storeRow.McpPort == 5152;
        var viewerCustomized = viewer.McpEnabled || viewer.McpPort != 5152;
        return storeAtMcpDefaults && viewerCustomized;
    }

    private void WriteMarker()
    {
        try
        {
            var directory = Path.GetDirectoryName(_markerPath);
            if (!string.IsNullOrEmpty(directory))
            {
                Directory.CreateDirectory(directory);
            }

            File.WriteAllText(_markerPath, $"migrated {DateTime.UtcNow:O}");
        }
        catch (Exception ex)
        {
            /* A failed marker write only means the migrate re-runs next launch; the defaults-only guard makes
               a re-run a no-op once the store carries the imported values. Don't crash the viewer. */
            ViewerLogger.Warn("ViewerControlPlaneMigration", $"Could not write the migrate marker '{_markerPath}': {ex.Message}");
        }
    }
}
