/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The <c>postgresql_alerts</c> families in <c>get_alert_settings</c> (#12412), with names and bars read from
/// <see cref="PostgresAlertEvaluator"/> and the shared alert settings, never retyped. Most have fixed bars and only
/// <c>alerts_enabled</c> switches them, but they are listed so a fixed alert differs from an absent one. There is no
/// PostgreSQL certificate alert: the certificate alert is for the service's own web and MCP certificates.
/// </summary>
internal static class DarlingPgAlertFamilies
{
    private const string MasterKey = "alerts_enabled";
    private const string FixedNote = "Fixed bars: no setting moves them. It is on while alerts_enabled is on. Silence one alert with a mute rule on its alert name.";

    /// <summary>The families, in the order a reader meets them. <paramref name="s"/> is the one settings row the whole payload reads.</summary>
    internal static IReadOnlyList<object> Build(DarlingAlertReader.AlertSettingsReadRow s, IReadOnlyDictionary<string, int>? effective = null)
    {
        var master = s.Enabled;

        /* #12412: with a server's resolved values (override, then tag, then global, keyed by wire name) each bar below is the one the worker judges that
           server on. Without them (the global read) it is the stored global value. */
        int Bar(string wire, int global) => effective is not null && effective.TryGetValue(wire, out var value) ? value : global;

        return new object[]
        {
            Fixed(PostgresAlertEvaluator.WraparoundMetric, master, new
            {
                warning_fraction_of_freeze_max_age = PostgresAlertEvaluator.WraparoundWarningFractionOfFreezeMaxAge,
                warning_sustained_minutes = PostgresAlertEvaluator.WraparoundWarningSustainedMinutes,
                critical_multiple_of_freeze_max_age = PostgresAlertEvaluator.WraparoundCriticalMultipleOfFreezeMaxAge,
                transaction_id_ceiling = PostgresAlertEvaluator.WraparoundCeiling,
                warning_fraction_of_ceiling = PostgresAlertEvaluator.WraparoundWarningFractionOfCeiling,
                critical_fraction_of_ceiling = PostgresAlertEvaluator.WraparoundCriticalFractionOfCeiling
            }),
            Fixed(PostgresAlertEvaluator.XminHorizonMetric, master, new
            {
                xmin_age_warning_threshold = PostgresAlertEvaluator.XminAgeWarningThreshold,
                persistence_fraction = PostgresAlertEvaluator.XminPersistenceFraction,
                minimum_observations = PostgresAlertEvaluator.XminMinimumObservations
            }),
            Fixed(PostgresAlertEvaluator.SlotRetentionMetric, master, new
            {
                retained_wal_warning_bytes = PostgresAlertEvaluator.SlotRetainedWalWarningBytes
            }),
            Fixed(PostgresAlertEvaluator.SequenceExhaustionMetric, master, new
            {
                critical_percent_used = PostgresAlertEvaluator.PgSequenceCriticalPercent,
                critical_days_to_exhaustion = PostgresAlertEvaluator.PgSequenceCriticalDays
            }),
            Fixed(PostgresAlertEvaluator.WalArchivingMetric, master, new
            {
                any_failure_since_last_snapshot = true,
                backlog_ready_files = PostgresAlertEvaluator.ArchiveBacklogReadyFiles
            }),
            Tunable(PostgresAlertEvaluator.CronJobFailedMetric, "failed_job.enabled", master && s.FailedJobEnabled, new
            {
                any_failed_run = true,
                lookback_minutes = System.Math.Clamp(Bar("failed_job.lookback_minutes", s.FailedJobLookbackMinutes), 1, 1440)
            },
            ["failed_job.lookback_minutes"],
            "Shares the failed-job settings with the SQL Server Agent alert."),
            Fixed(PostgresAlertEvaluator.ConnectionSaturationMetric, master, new
            {
                warning_percent_of_usable_connections = PostgresAlertEvaluator.ConnectionWarningPercent,
                critical_percent_of_usable_connections = PostgresAlertEvaluator.ConnectionCriticalPercent,
                breach_samples = PostgresAlertEvaluator.ConnectionSaturationBreachSamples
            }),
            Fixed(PostgresAlertEvaluator.IdleInTransactionMetric, master, new
            {
                idle_minutes = PostgresAlertEvaluator.IdleInTransactionMinutes
            }),
            Fixed(PostgresAlertEvaluator.ReplicationLagMetric, master, new
            {
                lag_bytes = PostgresAlertEvaluator.ReplicationLagBytes,
                replay_lag_seconds = PostgresAlertEvaluator.ReplicationLagSeconds,
                aurora_replica_lag_seconds = PostgresAlertEvaluator.AuroraReplicaLagSeconds,
                breach_samples = PostgresAlertEvaluator.ReplicationLagBreachSamples
            }),
            Fixed(PostgresAlertEvaluator.PatroniNoLeaderMetric, master, new
            {
                breach_samples = PostgresAlertEvaluator.PatroniNoLeaderBreachSamples
            }),
            Fixed(PostgresAlertEvaluator.PatroniMemberDownMetric, master, new
            {
                breach_samples = PostgresAlertEvaluator.PatroniMemberDownBreachSamples
            }),
            Fixed(PostgresAlertEvaluator.PgBouncerWaitingMetric, master, new
            {
                wait_seconds = PostgresAlertEvaluator.PgBouncerWaitMicroseconds / 1_000_000,
                critical_wait_seconds = PostgresAlertEvaluator.PgBouncerCriticalWaitMicroseconds / 1_000_000,
                breach_samples = PostgresAlertEvaluator.PgBouncerBreachSamples
            }),
            Tunable(PostgresAlertEvaluator.StorageLowMetric, "low_disk.enabled", master && s.LowDiskEnabled, new
            {
                threshold_percent = Bar("low_disk.threshold_percent", s.LowDiskThresholdPercent),
                threshold_gb = Bar("low_disk.threshold_gb", s.LowDiskThresholdGb),
                critical_free_percent = Bar("low_disk.critical_free_percent", s.DiskCriticalFreePercent),
                critical_free_gb = Bar("low_disk.critical_free_gb", s.DiskCriticalFreeGb),
                breach_samples = PostgresAlertEvaluator.StorageBreachSamples
            },
            ["low_disk.threshold_percent", "low_disk.threshold_gb", "low_disk.critical_free_percent", "low_disk.critical_free_gb"],
            "Shares the Low Disk settings with the SQL Server alert."),
            Tunable(OpenEngineAlerts.DeadlocksDetectedMetric, "deadlocks.enabled", master && s.DeadlockEnabled, new
            {
                pg_count_threshold = Bar(DarlingThresholdKeys.PgDeadlockCount, s.PgDeadlockCountThreshold)
            },
            [DarlingThresholdKeys.PgDeadlockCount],
            "deadlocks.enabled switches the SQL Server and PostgreSQL alerts together. The PostgreSQL count has its own key."),
            Tunable(OpenEngineAlerts.BlockingDetectedMetric, "blocking.enabled", master && s.BlockingEnabled, new
            {
                pg_count_threshold = Bar(DarlingThresholdKeys.PgBlockingCount, s.PgBlockingCountThreshold),
                wait_threshold_seconds = Bar("blocking.wait_threshold_seconds", s.BlockingWaitSecondsThreshold)
            },
            [DarlingThresholdKeys.PgBlockingCount, "blocking.wait_threshold_seconds"],
            "blocking.enabled switches the SQL Server and PostgreSQL alerts together. The PostgreSQL count has its own key."),
            Tunable("Long-Running Query", "long_running_query.enabled", master && s.LongRunningQueryEnabled, new
            {
                threshold_minutes = Bar("long_running_query.threshold_minutes", s.LongRunningQueryThresholdMinutes)
            },
            ["long_running_query.threshold_minutes"],
            "Shares the long-running query settings with the SQL Server alert."),
            Tunable(PostgresAlertEvaluator.PoisonWaitMetric, "poison_wait.enabled", master && s.PoisonWaitEnabled, new
            {
                window_minutes = PostgresAlertEvaluator.PoisonWaitWindowMinutes,
                warning_average_waiters = PostgresAlertEvaluator.PoisonWaitWarningAvgWaiters,
                critical_average_waiters = PostgresAlertEvaluator.PoisonWaitCriticalAvgWaiters
            },
            [],
            "The switch is poison_wait.enabled. The bars are fixed."),
            Tunable(AlertEngine.CpuPersistenceMetric, "cpu.enabled", master && s.CpuEnabled, new
            {
                threshold_percent = Bar("cpu.threshold_percent", s.CpuThresholdPercent)
            },
            ["cpu.threshold_percent"],
            "Shares the CPU settings with the SQL Server alert."),
            Tunable(AlertEngine.PgCapacityCeilingMetric, "cpu.enabled", master && s.CpuEnabled, new
            {
                threshold_percent = Bar("cpu.threshold_percent", s.CpuThresholdPercent),
                held_samples = AlertEngine.PgCapacityCeilingSamples
            },
            ["cpu.threshold_percent"],
            "Raised only for a serverless target whose capacity holds at the CPU bar while instance CPU stays under it."),
            Tunable(AlertEngine.InstanceRestartedMetric, "instance_restarted.enabled", master && s.InstanceRestartedEnabled, new { },
            [],
            "Raised when the server's start time moves.")
        };
    }

    private static object Fixed(string alert, bool enabled, object threshold) => new
    {
        alert,
        settings_key = MasterKey,
        enabled,
        threshold,
        tunable_threshold_keys = System.Array.Empty<string>(),
        note = FixedNote
    };

    private static object Tunable(string alert, string settingsKey, bool enabled, object threshold, string[] thresholdKeys, string note) => new
    {
        alert,
        settings_key = settingsKey,
        enabled,
        threshold,
        tunable_threshold_keys = thresholdKeys,
        note
    };
}
