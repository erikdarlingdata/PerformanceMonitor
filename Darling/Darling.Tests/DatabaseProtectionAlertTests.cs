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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every live fact mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #6873: the "Backup Overdue", "Log Backup Overdue" and "CHECKDB Overdue" self-alerts, the fleet card's overdue field and the three settings
/// switches. The alerts are judged by <see cref="DatabaseProtectionBands.OverdueFacts"/> over the newest fresh capture. These tests drive the
/// evaluator with a controllable clock and a recording deliverer, and the live ones use a seeded <c>collect.database_protection</c> on a throwaway
/// PostgreSQL that each test mints for itself.
/// </summary>
public sealed class DatabaseProtectionAlertTests
{
    private const int ServerId = 515151;
    private const string Name = "PROTECTION-SRV";
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly TimeSpan Fresh = TimeSpan.FromMinutes(5);

    /// <summary>A database whose three facts were all recorded <paramref name="ago"/> before the capture. The defaults leave every fact in date.</summary>
    private static DatabaseProtectionFact Db(
        string name, DateTime capture, TimeSpan? fullAgo = null, TimeSpan? logAgo = null, TimeSpan? checkDbAgo = null,
        string platform = DatabaseProtectionCollector.PlatformNative, string state = "ONLINE", string recovery = "FULL",
        string fullState = DatabaseProtectionCollector.BackupRecorded, string logState = DatabaseProtectionCollector.BackupRecorded,
        string checkDbState = DatabaseProtectionCollector.CheckDbChecked) =>
        new(name, state, recovery, capture.AddDays(-400), null, platform,
            checkDbAgo is { } c ? capture - c : null, checkDbState,
            fullAgo is { } f ? capture - f : null, fullState,
            logAgo is { } l ? capture - l : null, logState);

    private static DatabaseProtectionFact Healthy(string name, DateTime capture) =>
        Db(name, capture, TimeSpan.FromDays(1), TimeSpan.FromMinutes(10), TimeSpan.FromDays(3));

    private static DatabaseProtectionRead Read(DateTime now, params DatabaseProtectionFact[] facts) => new(facts, now - Fresh);

    private static DatabaseProtectionRead ReadAt(DateTime now, Func<DateTime, DatabaseProtectionFact[]> facts)
    {
        var capture = now - Fresh;
        return new DatabaseProtectionRead(facts(capture), capture);
    }

    private static DarlingSelfAlertTests.Harness AllOn() =>
        new() { BackupOverdueEnabled = true, LogBackupOverdueEnabled = true, CheckDbOverdueEnabled = true };

    [Fact]
    public async Task TheAlerts_AreOffByDefault_AndFireNothingForAnOverdueDatabase_UntilTheirOwnSwitchIsOn()
    {
        var h = new DarlingSelfAlertTests.Harness();
        var read = ReadAt(h.Now, c => new[] { Db("Sales", c, TimeSpan.FromDays(30), TimeSpan.FromHours(5), TimeSpan.FromDays(60)) });

        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, read, Ct);
        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        /* Only the full backup switch on: only that alert fires. */
        h.BackupOverdueEnabled = true;
        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, read, Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Backup Overdue", fired.MetricName);
    }

    [Fact]
    public async Task AnOverdueFullBackup_FiresOnceNamingEveryOverdueDatabase_StaysQuiet_ClearsWithOneRow_AndFiresAgainWhenItReturns()
    {
        var h = AllOn();
        var e = h.Build();
        var late = ReadAt(h.Now, c => new[]
        {
            Db("Sales", c, TimeSpan.FromDays(9), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)),
            Db("Orders", c, fullAgo: null, logAgo: TimeSpan.FromMinutes(5), checkDbAgo: TimeSpan.FromDays(2), fullState: DatabaseProtectionCollector.BackupNoneInWindow),
            Healthy("Audit", c),
        });

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Backup Overdue", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Contains("Sales (9 days old)", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("Orders (no backup on record)", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Audit", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("older than 7 days", fired.DetailText, StringComparison.Ordinal);
        Assert.Equal("2 overdue", fired.CurrentValue);

        /* It stands a minute later: one send for the occurrence. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        /* A capture with every full backup in date clears it: one audit row, no send, and a second pass writes nothing more. */
        var good = ReadAt(h.Now, c => new[] { Healthy("Sales", c), Healthy("Orders", c), Healthy("Audit", c) });
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, good, Ct);
        var cleared = Assert.Single(h.History.Records);
        Assert.Equal("Backup Overdue Cleared", cleared.MetricName);
        Assert.False(cleared.AlertSent);
        Assert.Single(h.Deliverer.Outcomes);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, good, Ct);
        Assert.Single(h.History.Records);

        /* It goes overdue again: a new occurrence, a second send. */
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>#14256: a fact that can no longer be read is not a backup that ran. The alerts stay open and quiet until the alerted database is read again.</summary>
    [Fact]
    public async Task AnAlertedDatabaseThatCannotBeRead_HoldsTheClear_UntilItIsReadAgain()
    {
        var h = AllOn();
        var e = h.Build();
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[]
        {
            Db("Sales", c, TimeSpan.FromDays(30), TimeSpan.FromDays(5), TimeSpan.FromDays(60)),
            Healthy("Audit", c),
        }), Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[]
        {
            Db("Sales", c, fullState: DatabaseProtectionCollector.BackupUnavailable, logState: DatabaseProtectionCollector.BackupUnavailable,
                checkDbState: DatabaseProtectionCollector.CheckDbUnknown),
            Healthy("Audit", c),
        }), Ct);
        Assert.Empty(h.History.Records);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        var good = ReadAt(h.Now, c => new[] { Healthy("Sales", c), Healthy("Audit", c) });
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, good, Ct);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, good, Ct);
        Assert.Equal(3, h.History.Records.Count);
        Assert.Equal(3, h.History.Records.Select(r => r.MetricName).Distinct().Count());
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    /// <summary>#14256: an availability group database whose listener moved to a replica with error logs still to read has no CHECKDB answer yet.</summary>
    [Fact]
    public async Task AnAlertedDatabaseWhoseErrorLogsAreStillBeingRead_HoldsTheClear_UntilACheckIsFound()
    {
        var h = AllOn();
        var e = h.Build();
        DatabaseProtectionRead Replica(TimeSpan? checkAgo) => ReadAt(h.Now, c => new[]
        {
            Healthy("Sales", c) with
            {
                ReplicaRole = "PRIMARY", ErrorLogState = DatabaseProtectionCollector.ErrorLogRead, ErrorLogBackfillComplete = checkAgo is not null,
                ErrorLogCheckDbTime = checkAgo is { } ago ? c - ago : null, ErrorLogCheckDbErrors = checkAgo is null ? null : 0,
            },
        });
        var late = Replica(TimeSpan.FromDays(60));
        var pending = Replica(null);

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        Assert.Single(h.Deliverer.Outcomes);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, pending, Ct);
        Assert.Empty(h.History.Records);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, pending, Ct);
        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, Replica(TimeSpan.FromDays(1)), Ct);
        Assert.Equal("CHECKDB Overdue Cleared", Assert.Single(h.History.Records).MetricName);
    }

    /// <summary>#14256: a CHECKDB time can be unknown for good, so a database that was never in the alert does not hold it.</summary>
    [Fact]
    public async Task AnotherDatabaseThatCannotBeRead_DoesNotHoldTheClear()
    {
        var h = AllOn();
        var e = h.Build();
        DatabaseProtectionFact Unread(DateTime c) =>
            Db("Audit", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(10), checkDbState: DatabaseProtectionCollector.CheckDbUnknown);

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[]
        {
            Db("Sales", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(10), TimeSpan.FromDays(60)), Unread(c),
        }), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[] { Healthy("Sales", c), Unread(c) }), Ct);
        Assert.Single(h.History.Records);
    }

    /// <summary>#14256: a database that became unreadable while another one was still overdue is not forgotten, and one the server no longer has holds nothing.</summary>
    [Fact]
    public async Task AnAlertedDatabaseThatBecameUnreadableEarlier_StillHoldsTheClear_UntilItIsGone()
    {
        var h = AllOn();
        var e = h.Build();
        DatabaseProtectionFact Late(string name, DateTime c) => Db(name, c, TimeSpan.FromDays(30), TimeSpan.FromMinutes(10), TimeSpan.FromDays(3));
        DatabaseProtectionFact Unread(DateTime c) =>
            Db("Sales", c, logAgo: TimeSpan.FromMinutes(10), checkDbAgo: TimeSpan.FromDays(3), fullState: DatabaseProtectionCollector.BackupUnavailable);

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[] { Late("Sales", c), Late("Orders", c) }), Ct);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[] { Unread(c), Late("Orders", c) }), Ct);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[] { Unread(c), Healthy("Orders", c) }), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[] { Healthy("Orders", c) }), Ct);
        Assert.Single(h.History.Records);
    }

    [Fact]
    public async Task AServerWithHundredsOfOverdueDatabases_NamesTheOldestFew_AndCountsTheRest()
    {
        /* #7202: every overdue database in one flat sentence put a Teams card past its size ceiling. The ones named are the most
           overdue, not the first the read returned: 600 distinct ages, deliberately not in read order, and one never backed up. */
        var h = AllOn();
        var late = ReadAt(h.Now, c => Enumerable.Range(0, 600)
            .Select(i => Db($"Tenant_{i:D4}", c, TimeSpan.FromDays(30) + TimeSpan.FromMinutes(i * 7 % 600), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)))
            .Append(Db("Never_Backed_Up", c, fullAgo: null, logAgo: TimeSpan.FromMinutes(5), checkDbAgo: TimeSpan.FromDays(2), fullState: DatabaseProtectionCollector.BackupNoneInWindow))
            .ToArray());
        var oldest = Enumerable.Range(0, 600).OrderByDescending(i => i * 7 % 600).Select(i => $"Tenant_{i:D4}").ToArray();

        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("601 overdue", fired.CurrentValue);
        Assert.Contains("on 601 databases", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains($", and {601 - DarlingSelfAlertEvaluator.OverdueDetailDatabases} more.", fired.DetailText, StringComparison.Ordinal);
        Assert.StartsWith("Backup Overdue: 601 databases - Never_Backed_Up, " + string.Join(", ", oldest.Take(4)) + ", ...", fired.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("Never_Backed_Up (no backup on record)", fired.DetailText, StringComparison.Ordinal);
        foreach (var name in oldest.Take(DarlingSelfAlertEvaluator.OverdueDetailDatabases - 1))
        {
            Assert.Contains(name + " (", fired.DetailText, StringComparison.Ordinal);
        }

        foreach (var name in oldest.Skip(DarlingSelfAlertEvaluator.OverdueDetailDatabases))
        {
            Assert.DoesNotContain(name, fired.DetailText, StringComparison.Ordinal);
        }

        Assert.True(fired.DetailText?.Length < 1_000, "the detail stays short however many databases are overdue");
    }

    /// <summary>#8865: an AG's replicas are separate monitored servers, each judged on its own error log, so a CHECKDB overdue on both raises two alerts,
    /// one per server, each detail naming its own database state (an errors_found one says how many errors).</summary>
    [Fact]
    public async Task TwoReplicas_RaiseTwoCheckDbOverdueAlerts_EachNamingItsServer()
    {
        var h = AllOn();
        var e = h.Build();
        DatabaseProtectionFact Replica(DateTime c, TimeSpan checkAgo, int errors) => new(
            "Sales", "ONLINE", "FULL", c.AddDays(-400), "SECONDARY", DatabaseProtectionCollector.PlatformNative,
            c - TimeSpan.FromDays(1), DatabaseProtectionCollector.CheckDbChecked,
            c - TimeSpan.FromDays(1), DatabaseProtectionCollector.BackupRecorded, c - TimeSpan.FromMinutes(5), DatabaseProtectionCollector.BackupRecorded,
            ErrorLogState: DatabaseProtectionCollector.ErrorLogRead, ErrorLogBackfillComplete: true,
            ErrorLogCheckDbTime: c - checkAgo, ErrorLogCheckDbOptions: "NO_INFOMSGS", ErrorLogCheckDbErrors: errors);

        await e.ApplyDatabaseProtectionAsync(ServerId, "REPLICA-ONE", ReadAt(h.Now, c => new[] { Replica(c, TimeSpan.FromDays(20), 0) }), Ct);
        await e.ApplyDatabaseProtectionAsync(ServerId + 1, "REPLICA-TWO", ReadAt(h.Now, c => new[] { Replica(c, TimeSpan.FromDays(2), 4) }), Ct);

        var alerts = h.Deliverer.Outcomes.Where(o => o.MetricName == "CHECKDB Overdue").ToList();
        Assert.Equal(2, alerts.Count);
        var one = Assert.Single(alerts, a => a.ServerName == "REPLICA-ONE");
        var two = Assert.Single(alerts, a => a.ServerName == "REPLICA-TWO");
        Assert.Contains("Sales (20 days old)", one.DetailText, StringComparison.Ordinal);
        Assert.Contains("Sales (CHECKDB found 4 errors, 2 days old)", two.DetailText, StringComparison.Ordinal);
        Assert.Contains("CHECKDB found errors", two.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("found errors", one.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AStandingOverdue_SendsAgainAfterTheRefireInterval_AndNotBefore()
    {
        var h = AllOn();
        h.ConnectionRefireMinutes = 30;
        var e = h.Build();
        var late = ReadAt(h.Now, c => new[] { Db("Sales", c, TimeSpan.FromDays(30), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)) });

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        h.Now = h.Now.AddMinutes(29);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(2);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Contains("Still the case", h.Deliverer.Outcomes.Last().DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task EachAlert_FiresOnItsOwnFact_AndTheThreeStandAndClearIndependently()
    {
        var h = AllOn();
        var e = h.Build();
        var read = ReadAt(h.Now, c => new[]
        {
            Db("FullLate", c, TimeSpan.FromDays(8), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)),
            Db("LogLate", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(61), TimeSpan.FromDays(2)),
            Db("CheckLate", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(5), TimeSpan.FromDays(15)),
            Db("CheckNever", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(5), null, checkDbState: DatabaseProtectionCollector.CheckDbNever),
        });

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, read, Ct);

        var byMetric = h.Deliverer.Outcomes.ToDictionary(o => o.MetricName);
        Assert.Equal(3, byMetric.Count);
        Assert.Contains("FullLate (8 days old)", byMetric["Backup Overdue"].DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("LogLate", byMetric["Backup Overdue"].DetailText, StringComparison.Ordinal);
        Assert.Contains("LogLate (1 hour 1 minute old)", byMetric["Log Backup Overdue"].DetailText, StringComparison.Ordinal);
        Assert.Contains("older than 60 minutes", byMetric["Log Backup Overdue"].DetailText, StringComparison.Ordinal);
        Assert.Contains("CheckLate (15 days old)", byMetric["CHECKDB Overdue"].DetailText, StringComparison.Ordinal);
        Assert.Contains("CheckNever (never checked)", byMetric["CHECKDB Overdue"].DetailText, StringComparison.Ordinal);

        /* Only the log backup recovers: one Cleared row, for that alert alone. */
        var logFixed = ReadAt(h.Now, c => new[]
        {
            Db("FullLate", c, TimeSpan.FromDays(8), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)),
            Db("LogLate", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)),
            Db("CheckLate", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(5), TimeSpan.FromDays(15)),
            Db("CheckNever", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(5), null, checkDbState: DatabaseProtectionCollector.CheckDbNever),
        });
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, logFixed, Ct);
        Assert.Equal("Log Backup Overdue Cleared", Assert.Single(h.History.Records).MetricName);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task APlatformManagedServer_NeverFires_AndNeitherDoesADatabaseThatIsNotJudged()
    {
        var h = AllOn();
        var e = h.Build();
        var read = ReadAt(h.Now, c => new[]
        {
            /* Azure SQL Database and Managed Instance rows: ancient ages and a CHECKDB that never ran are shown, never judged. */
            Db("AzureDb", c, TimeSpan.FromDays(400), TimeSpan.FromDays(400), null, DatabaseProtectionCollector.PlatformManaged,
                checkDbState: DatabaseProtectionCollector.CheckDbNever),
            /* Amazon RDS: ancient backups are shown, never judged (#6902: its CHECKDB is, so this one was checked yesterday). */
            Db("NativeOnly", c, TimeSpan.FromDays(400), TimeSpan.FromDays(400), TimeSpan.FromDays(1), DatabaseProtectionCollector.PlatformNativeOnly),
            /* Offline and a SIMPLE-recovery log are not judged either. */
            Db("Offline", c, TimeSpan.FromDays(400), TimeSpan.FromDays(400), TimeSpan.FromDays(400), state: "OFFLINE"),
            Db("Simple", c, TimeSpan.FromDays(1), null, TimeSpan.FromDays(1), recovery: "SIMPLE", logState: DatabaseProtectionCollector.BackupNotExpected),
        });

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, read, Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task AnAmazonRdsTarget_FiresCheckDbOverdue_ButNeverTheBackupAlerts()
    {
        var h = AllOn();
        var e = h.Build();
        var read = ReadAt(h.Now, c => new[]
        {
            Db("RdsLate", c, TimeSpan.FromDays(400), TimeSpan.FromDays(400), TimeSpan.FromDays(20), DatabaseProtectionCollector.PlatformNativeOnly),
            Db("RdsNever", c, TimeSpan.FromDays(400), TimeSpan.FromDays(400), null, DatabaseProtectionCollector.PlatformNativeOnly,
                checkDbState: DatabaseProtectionCollector.CheckDbNever),
        });

        await e.ApplyDatabaseProtectionAsync(ServerId, Name, read, Ct);

        var only = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("CHECKDB Overdue", only.MetricName);
        Assert.Contains("RdsLate (20 days old)", only.DetailText, StringComparison.Ordinal);
        Assert.Contains("RdsNever (never checked)", only.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ANewDatabase_IsNotOverdueYet_ButAnOldOneWithNoBackupIs()
    {
        var h = AllOn();
        var capture = h.Now - Fresh;
        var young = Db("Young", capture, fullAgo: null, logAgo: null, checkDbAgo: null,
            fullState: DatabaseProtectionCollector.BackupNoneInWindow, logState: DatabaseProtectionCollector.BackupNoneInWindow,
            checkDbState: DatabaseProtectionCollector.CheckDbNever) with { CreateDate = capture.AddMinutes(-20) };
        var old = Db("Old", capture, fullAgo: null, logAgo: TimeSpan.FromMinutes(5), checkDbAgo: TimeSpan.FromDays(1),
            fullState: DatabaseProtectionCollector.BackupNoneInWindow);

        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, Read(h.Now, young, old), Ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Backup Overdue", fired.MetricName);
        Assert.Contains("Old (no backup on record)", fired.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Young", fired.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ALaggingFeed_NeitherFiresNorClearsAStandingAlert_AndTheMasterSwitchOffJudgesNothing()
    {
        var h = AllOn();
        var e = h.Build();
        var late = ReadAt(h.Now, c => new[] { Db("Sales", c, TimeSpan.FromDays(30), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)) });
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* No fresh capture: the standing state is untouched, so the recovery below still writes its row. */
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, null, Ct);
        Assert.Empty(h.History.Records);
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, ReadAt(h.Now, c => new[] { Healthy("Sales", c) }), Ct);
        Assert.Equal("Backup Overdue Cleared", Assert.Single(h.History.Records).MetricName);

        var off = AllOn();
        off.Settings.AlertsEnabled = false;
        await off.Build().ApplyDatabaseProtectionAsync(ServerId, Name, late, Ct);
        Assert.Empty(off.Deliverer.Outcomes);
    }

    private static DarlingFleetReader.FleetServerRow Server() => new(1, "srv", "srv", 3, "sqlserver", false);

    private static FleetServerCard Card(IReadOnlyList<FleetDatabaseProtectionOverdue>? overdue) =>
        DarlingFleetReader.BuildCard(
            Server(), default, default, default, default, default, default, default, default,
            new DateTime(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc).AddSeconds(-30), default, null,
            new DateTime(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc), TimeSpan.FromHours(1), DeadlockRateThresholds.Default,
            databaseProtectionOverdue: overdue);

    [Fact]
    public void TheFleetCard_CarriesTheOverdueFacts_AndItsBandIsTheSameWithOrWithoutThem()
    {
        var facts = new[] { new FleetDatabaseProtectionOverdue("full_backup", "Sales", "overdue", 777600, "Full backup: Sales (9 days old)") };

        var with = Card(facts);
        var without = Card(null);
        var empty = Card(Array.Empty<FleetDatabaseProtectionOverdue>());

        Assert.Equal("Sales", Assert.Single(with.DatabaseProtectionOverdue!).Database);
        Assert.Null(without.DatabaseProtectionOverdue);
        Assert.Null(empty.DatabaseProtectionOverdue);
        Assert.Equal(without.OverallMetricSeverity, with.OverallMetricSeverity);
        Assert.Equal(without.CollectorSeverity, with.CollectorSeverity);
        Assert.Equal(without.Band, with.Band);
    }

    /* ---------------- live: a seeded store ---------------- */

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");
    /* Npgsql leaves the password out of the ConnectionString read back from a data source or an opened connection, so what the body opens by connection string comes from the scratch store's own string. */
    private string _storeConnectionString = "";

    /// <summary>One capture of the given databases, every row stamped with ONE collection_time (a pass stamps one for every database).</summary>
    private static Task InsertCaptureAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, params DatabaseProtectionFact[] facts) =>
        InsertCaptureForAsync(connection, ct, ServerId, Name, at, facts);

    private static async Task InsertCaptureForAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, params DatabaseProtectionFact[] facts)
    {
        foreach (var f in facts)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.database_protection
(collection_id, collection_time, server_id, server_name, database_name, state_desc, recovery_model_desc, create_date, replica_role, platform,
 last_good_checkdb_time, checkdb_state, last_full_backup_time, full_backup_state, last_log_backup_time, log_backup_state)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, f.DatabaseName, f.StateDesc, f.RecoveryModelDesc,
                f.CreateDate is { } created ? DarlingMcpTestData.Naive(created) : null, f.ReplicaRole, f.Platform,
                f.LastGoodCheckDbTime is { } k ? DarlingMcpTestData.Naive(k) : null, f.CheckDbState,
                f.LastFullBackupTime is { } b ? DarlingMcpTestData.Naive(b) : null, f.FullBackupState,
                f.LastLogBackupTime is { } l ? DarlingMcpTestData.Naive(l) : null, f.LogBackupState);
        }
    }

    private async Task<T> WithStoreAsync<T>(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task<T>> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live database protection alert tests.");
        var ct = TestContext.Current.CancellationToken;
        /* #1776 own-store: a scratch database of its own. */
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        _storeConnectionString = scratch.ConnectionString;
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Name, ct);
        await seed(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            var result = await body(postgres, connection, ct);
            bodySucceeded = true;
            return result;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static int Count(DarlingSelfAlertTests.Harness h, string metric) => h.Deliverer.Outcomes.Count(o => o.MetricName == metric);

    [Fact]
    public async Task ASeededStore_Fires_WhenTheNewestCaptureHasAnOverdueDatabase_AndClearsWhenAFreshGoodCaptureLands()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-5);
            await InsertCaptureAsync(connection, ct, at,
                Db("Sales", at, TimeSpan.FromDays(30), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)),
                Healthy("Audit", at));
        }, async (postgres, connection, ct) =>
        {
            var h = new DarlingSelfAlertTests.Harness { BackupOverdueEnabled = true, Now = DateTime.UtcNow };
            var e = h.Build();
            await e.EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected: true, ct);
            Assert.Equal(1, Count(h, "Backup Overdue"));
            var fired = h.Deliverer.Outcomes.Single(o => o.MetricName == "Backup Overdue");
            Assert.Contains("Sales (30 days old)", fired.DetailText, StringComparison.Ordinal);
            Assert.DoesNotContain("Audit", fired.DetailText, StringComparison.Ordinal);

            /* A newer capture, all in date, clears it. Every row of a capture carries the same collection_time. */
            var later = DateTime.UtcNow.AddMinutes(-1);
            await InsertCaptureAsync(connection, ct, later, Healthy("Sales", later), Healthy("Audit", later));
            h.Now = DateTime.UtcNow;
            await e.EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected: true, ct);
            Assert.Equal(1, Count(h, "Backup Overdue"));
            Assert.Contains(h.History.Records, r => r.MetricName == "Backup Overdue Cleared");
            return 0;
        });
    }

    [Fact]
    public async Task ASeededStore_DoesNotFire_ForAStaleCapture_OrWhenTheSwitchIsOff_AndNotForAPlatformManagedServer()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            /* Four hours old is past the three-hour freshness window. */
            var old = DateTime.UtcNow.AddHours(-4);
            await InsertCaptureAsync(connection, ct, old, Db("Sales", old, TimeSpan.FromDays(30), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)));
        }, async (postgres, connection, ct) =>
        {
            var stale = new DarlingSelfAlertTests.Harness { BackupOverdueEnabled = true, Now = DateTime.UtcNow };
            await stale.Build().EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected: true, ct);
            Assert.Equal(0, Count(stale, "Backup Overdue"));

            /* A fresh overdue capture with the switches off: nothing. */
            var at = DateTime.UtcNow.AddMinutes(-2);
            await InsertCaptureAsync(connection, ct, at, Db("Sales", at, TimeSpan.FromDays(30), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)));
            var off = new DarlingSelfAlertTests.Harness { Now = DateTime.UtcNow };
            await off.Build().EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected: true, ct);
            Assert.Empty(off.Deliverer.Outcomes);

            /* The same store with the switch on fires. */
            var on = new DarlingSelfAlertTests.Harness { BackupOverdueEnabled = true, Now = DateTime.UtcNow };
            await on.Build().EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected: true, ct);
            Assert.Equal(1, Count(on, "Backup Overdue"));

            /* A newer capture of a platform-managed database (ancient times) leaves nothing to fire. */
            var managed = DateTime.UtcNow.AddMinutes(-1);
            await InsertCaptureAsync(connection, ct, managed,
                Db("AzureDb", managed, TimeSpan.FromDays(400), TimeSpan.FromDays(400), null, DatabaseProtectionCollector.PlatformManaged,
                    checkDbState: DatabaseProtectionCollector.CheckDbNever));
            var after = AllOn();
            after.Now = DateTime.UtcNow;
            await after.Build().EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected: true, ct);
            Assert.Empty(after.Deliverer.Outcomes);
            return 0;
        });
    }

    [Fact]
    public async Task TheFleetRead_ListsOverdueFactsOnlyForAServerWithAFreshCaptureThatHasThem()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-5);
            await InsertCaptureAsync(connection, ct, at,
                Db("Sales", at, TimeSpan.FromDays(30), TimeSpan.FromMinutes(90), TimeSpan.FromDays(2)),
                Healthy("Audit", at));
        }, async (postgres, connection, ct) =>
        {
            var map = await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct);
            var facts = map[ServerId];
            Assert.Equal(new[] { "full_backup", "log_backup" }, facts.Select(f => f.Kind));
            Assert.All(facts, f => Assert.Equal("Sales", f.Database));
            Assert.Contains("Full backup: Sales (30 days old)", facts[0].Text, StringComparison.Ordinal);
            Assert.Equal(30L * 24 * 3600, facts[0].AgeSeconds);

            /* A newer capture with everything in date leaves the server out. */
            var later = DateTime.UtcNow.AddMinutes(-1);
            await InsertCaptureAsync(connection, ct, later, Healthy("Sales", later), Healthy("Audit", later));
            Assert.False((await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct)).ContainsKey(ServerId));

            /* The same capture read four hours later is past the freshness window: no facts and no claim. */
            Assert.Empty(await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow.AddHours(4), ct));

            /* A platform-managed capture is never listed. */
            var managed = DateTime.UtcNow;
            await InsertCaptureAsync(connection, ct, managed,
                Db("AzureDb", managed, TimeSpan.FromDays(400), TimeSpan.FromDays(400), null, DatabaseProtectionCollector.PlatformManaged,
                    checkDbState: DatabaseProtectionCollector.CheckDbNever));
            Assert.Empty(await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow.AddSeconds(1), ct));

            /* A PostgreSQL target and a disabled server are not probed (the lateral's WHERE), so an overdue capture on either lists nothing. */
            var overdueAt = DateTime.UtcNow;
            await DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, engine_kind)
VALUES (515152, 'PROTECTION-PG', 'PROTECTION-PG', TRUE, 0, $1), (515153, 'PROTECTION-OFF', 'PROTECTION-OFF', FALSE, 0, NULL)", MonitoredEngineKind.Postgres);
            await InsertCaptureForAsync(connection, ct, 515152, "PROTECTION-PG", overdueAt, Db("Sales", overdueAt, TimeSpan.FromDays(30), TimeSpan.FromMinutes(90), TimeSpan.FromDays(2)));
            await InsertCaptureForAsync(connection, ct, 515153, "PROTECTION-OFF", overdueAt, Db("Sales", overdueAt, TimeSpan.FromDays(30), TimeSpan.FromMinutes(90), TimeSpan.FromDays(2)));
            await InsertCaptureAsync(connection, ct, overdueAt, Db("Sales", overdueAt, TimeSpan.FromDays(30), TimeSpan.FromMinutes(90), TimeSpan.FromDays(2)));
            var scoped = await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct);
            Assert.True(scoped.ContainsKey(ServerId));
            Assert.False(scoped.ContainsKey(515152));
            Assert.False(scoped.ContainsKey(515153));
            return 0;
        });
    }

    [Fact]
    public async Task TheViewerChip_ShowsTheOverdueFacts_AndNothingWhenNoneAreOverdue()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-5);
            await InsertCaptureAsync(connection, ct, at, Db("Sales", at, TimeSpan.FromDays(30), TimeSpan.FromMinutes(5), null, checkDbState: DatabaseProtectionCollector.CheckDbNever));
        }, async (postgres, connection, ct) =>
        {
            await using var viewer = new ViewerDataService(_storeConnectionString);
            var (value, detail, _) = await viewer.GetDatabaseProtectionChipAsync(ServerId, DateTime.UtcNow, ct);
            Assert.Equal("2 items on 1 database", value);
            Assert.Equal("Full backup: Sales (30 days old), CHECKDB: Sales (never checked)", detail);

            /* The Overview card itself carries the chip: the summary read fills both strings the XAML binds, so a chip read that is never
               copied onto the card (a lost initializer line) fails here rather than showing nothing. */
            var card = await viewer.GetServerSummaryAsync(ServerId, "Protection card", null, ct);
            Assert.Equal(value, card.DatabaseProtectionChipValue);
            Assert.Equal(detail, card.DatabaseProtectionChipDetail);

            var later = DateTime.UtcNow.AddMinutes(-1);
            await InsertCaptureAsync(connection, ct, later, Healthy("Sales", later));
            Assert.Equal((null, null, 0), await viewer.GetDatabaseProtectionChipAsync(ServerId, DateTime.UtcNow, ct));
            var clearCard = await viewer.GetServerSummaryAsync(ServerId, "Protection card", null, ct);
            Assert.Null(clearCard.DatabaseProtectionChipValue);
            Assert.False(clearCard.HasDatabaseProtectionOverdue);
            return 0;
        });
    }

    [Fact]
    public async Task TheSettings_ShipOff_AndRoundTripThroughTheSeed_TheStoreRead_TheTool_AndTheViewerSave()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V223 settings round trip (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            /* The seed from a default config leaves all three off. */
            var provider = new StoreConfigProvider(dataSource);
            await provider.SeedIfEmptyAsync(new DarlingConfig(), ct);
            var view = await provider.LoadViewAsync(new DarlingConfig(), ct);
            Assert.NotNull(view);
            Assert.False(view.Alerts.BackupOverdueEnabled);
            Assert.False(view.Alerts.LogBackupOverdueEnabled);
            Assert.False(view.Alerts.CheckDbOverdueEnabled);
            var held = new DarlingConfig();
            StoreConfigProvider.ApplyToConfig(held, view);
            var settings = new DarlingAlertSettings(held);
            Assert.False(settings.BackupOverdueEnabled);
            Assert.False(settings.LogBackupOverdueEnabled);
            Assert.False(settings.CheckDbOverdueEnabled);

            using (var doc = JsonDocument.Parse(await DarlingMcpAlertTools.GetAlertSettings(dataSource)))
            {
                var root = doc.RootElement.TryGetProperty("settings", out var wrapped) ? wrapped : doc.RootElement;
                Assert.False(root.GetProperty("backup_overdue").GetProperty("enabled").GetBoolean());
                Assert.False(root.GetProperty("log_backup_overdue").GetProperty("enabled").GetBoolean());
                Assert.False(root.GetProperty("checkdb_overdue").GetProperty("enabled").GetBoolean());
            }

            /* update_alert_settings turns two on; the store read and the held settings see them, the third stays off. */
            var updated = await DarlingMcpAlertTools.UpdateAlertSettings(
                dataSource, "{\"backup_overdue\":{\"enabled\":true},\"checkdb_overdue\":{\"enabled\":true}}");
            Assert.False(McpHelpers.IsErrorEnvelope(updated), updated);
            view = await provider.LoadViewAsync(new DarlingConfig(), ct);
            Assert.NotNull(view);
            Assert.True(view.Alerts.BackupOverdueEnabled);
            Assert.False(view.Alerts.LogBackupOverdueEnabled);
            Assert.True(view.Alerts.CheckDbOverdueEnabled);

            /* The Viewer reads the same row, and its Settings save writes a change the service reads back, moving no other column. */
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var row = await viewer.GetAlertSettingsAsync(ct);
            Assert.NotNull(row);
            Assert.True(row.BackupOverdueEnabled);
            Assert.False(row.LogBackupOverdueEnabled);
            Assert.True(row.CheckDbOverdueEnabled);
            var before = await viewer.GetAlertSettingsAsync(ct);
            row.BackupOverdueEnabled = false;
            row.LogBackupOverdueEnabled = true;
            await viewer.UpsertAlertSettingsAsync(row, ct);
            view = await provider.LoadViewAsync(new DarlingConfig(), ct);
            Assert.NotNull(view);
            Assert.False(view.Alerts.BackupOverdueEnabled);
            Assert.True(view.Alerts.LogBackupOverdueEnabled);
            Assert.True(view.Alerts.CheckDbOverdueEnabled);
            var after = await viewer.GetAlertSettingsAsync(ct);
            after!.BackupOverdueEnabled = before!.BackupOverdueEnabled;
            after.LogBackupOverdueEnabled = before.LogBackupOverdueEnabled;
            Assert.True(before.ValueEquals(after), "saving the database protection switches moved another column");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* ---------------- #7611: the three ages are settings, and every judgment uses the ones in force ---------------- */

    private static readonly DateTime Capture = new(2026, 11, 2, 12, 0, 0, DateTimeKind.Utc);

    private static DatabaseProtectionThresholdResolver ResolverOf(
        DatabaseProtectionGlobalThresholds global, params (string? Database, string Key, double Value)[] rows) =>
        DatabaseProtectionThresholdResolver.FromRows(global, rows);

    [Fact]
    public void ALogBackup90MinutesOld_IsNotOverdue_UnderAServerOverride_AndOnlyTheOverriddenDatabaseIs_UnderADatabaseOverride()
    {
        var dbs = new[]
        {
            Db("A", Capture, TimeSpan.FromDays(1), TimeSpan.FromMinutes(90), TimeSpan.FromDays(2)),
            Db("B", Capture, TimeSpan.FromDays(1), TimeSpan.FromMinutes(90), TimeSpan.FromDays(2)),
        };

        var shipped = DatabaseProtectionBands.OverdueFacts(dbs, Capture, ResolverOf(DatabaseProtectionGlobalThresholds.Default).ForDatabase);
        Assert.Equal(["A", "B"], shipped.Where(o => o.Kind == DatabaseProtectionBands.KindLogBackup).Select(o => o.Database).ToArray());

        var server = ResolverOf(DatabaseProtectionGlobalThresholds.Default, (null, DarlingThresholdKeys.LogBackupOverdueMinutes, 1440));
        Assert.Empty(DatabaseProtectionBands.OverdueFacts(dbs, Capture, server.ForDatabase));

        var database = ResolverOf(DatabaseProtectionGlobalThresholds.Default,
            (null, DarlingThresholdKeys.LogBackupOverdueMinutes, 1440), ("A", DarlingThresholdKeys.LogBackupOverdueMinutes, 30));
        var overdue = DatabaseProtectionBands.OverdueFacts(dbs, Capture, database.ForDatabase);
        var only = Assert.Single(overdue);
        Assert.Equal(("A", DatabaseProtectionBands.KindLogBackup, TimeSpan.FromMinutes(30)), (only.Database, only.Kind, only.Threshold!.Value));
    }

    [Fact]
    public void AGlobalFullBackupAge_Of24Hours_MakesA2DayOldBackupOverdue_AndTheOtherTwoAgesStayPut()
    {
        var dbs = new[] { Db("A", Capture, TimeSpan.FromDays(2), TimeSpan.FromMinutes(50), TimeSpan.FromDays(10)) };
        Assert.Empty(DatabaseProtectionBands.OverdueFacts(dbs, Capture, ResolverOf(DatabaseProtectionGlobalThresholds.Default).ForDatabase));

        var resolver = ResolverOf(new DatabaseProtectionGlobalThresholds(24, 60, 336));
        var overdue = Assert.Single(DatabaseProtectionBands.OverdueFacts(dbs, Capture, resolver.ForDatabase));
        Assert.Equal(DatabaseProtectionBands.KindFullBackup, overdue.Kind);
        Assert.Equal(new DatabaseProtectionThresholds(TimeSpan.FromHours(24), TimeSpan.FromMinutes(60), TimeSpan.FromDays(14)), resolver.For("A"));

        /* Independence: moving the log age alone leaves the other two where they were. */
        var log = ResolverOf(new DatabaseProtectionGlobalThresholds(168, 5, 336)).For("A");
        Assert.Equal(new DatabaseProtectionThresholds(TimeSpan.FromDays(7), TimeSpan.FromMinutes(5), TimeSpan.FromDays(14)), log);
        var checkDb = ResolverOf(DatabaseProtectionGlobalThresholds.Default, (null, DarlingThresholdKeys.CheckDbOverdueHours, 24)).For("A");
        Assert.Equal(new DatabaseProtectionThresholds(TimeSpan.FromDays(7), TimeSpan.FromMinutes(60), TimeSpan.FromHours(24)), checkDb);
    }

    [Fact]
    public void AnAgeLongerThanTheHistoryWindow_NeverTurnsNoneInWindowHealthy()
    {
        /* A log backup absent from the 60-day window of a database 100 days old stays overdue under the longest log age (86400 minutes, the window). */
        var db = Db("A", Capture, TimeSpan.FromDays(1), null, TimeSpan.FromDays(2), logState: DatabaseProtectionCollector.BackupNoneInWindow);
        var resolver = ResolverOf(new DatabaseProtectionGlobalThresholds(168, 86400, 336));
        var overdue = Assert.Single(DatabaseProtectionBands.OverdueFacts([db], Capture, resolver.ForDatabase));
        Assert.Equal((DatabaseProtectionBands.KindLogBackup, DatabaseProtectionBands.NoneInWindow), (overdue.Kind, overdue.State));
    }

    [Fact]
    public void AnOverrideOutsideItsBounds_OrNotAnInteger_IsSkipped_AndTheKeysTakeTheirBounds()
    {
        var resolver = ResolverOf(DatabaseProtectionGlobalThresholds.Default,
            (null, DarlingThresholdKeys.LogBackupOverdueMinutes, 0), (null, DarlingThresholdKeys.BackupOverdueHours, 1441),
            ("A", DarlingThresholdKeys.CheckDbOverdueHours, 1.5));
        Assert.Equal(DatabaseProtectionThresholds.Default, resolver.For("A"));
        Assert.True(DarlingThresholdKeys.TryGet(DarlingThresholdKeys.BackupOverdueHours, out var full));
        Assert.True(DarlingThresholdKeys.TryGet(DarlingThresholdKeys.LogBackupOverdueMinutes, out var log));
        Assert.True(DarlingThresholdKeys.TryGet(DarlingThresholdKeys.CheckDbOverdueHours, out var checkDb));
        Assert.Equal(((1, 1440), (1, 86400), (1, 8760)), ((full.Min, full.Max), (log.Min, log.Max), (checkDb.Min, checkDb.Max)));
        Assert.All(new[] { full, log, checkDb }, e => Assert.Equal(AlertThresholdScope.ServerAndDatabase, e.Scope));
    }

    [Fact]
    public async Task TheWorkersWiring_FeedsTheStoredGlobalAgesToTheEvaluator_InTheOrderFullLogCheckDb()
    {
        /* The worker hands the evaluator the stored ages through DarlingWorker.ProtectionThresholdsOf (#7611). Distinct values, so a swapped pair cannot pass. */
        var config = new DarlingConfig();
        config.Alerts.BackupOverdueThresholdHours = 24;
        config.Alerts.LogBackupOverdueThresholdMinutes = 90;
        config.Alerts.CheckDbOverdueThresholdHours = 500;
        var wired = DarlingWorker.ProtectionThresholdsOf(new DarlingAlertSettings(config));
        Assert.Equal(new DatabaseProtectionGlobalThresholds(24, 90, 500), wired);

        /* Through the evaluator: a full backup 30 hours old is overdue against the stored 24, where the shipped 168 would stay quiet. */
        var h = AllOn();
        h.ProtectionThresholds = () => wired;
        var read = ReadAt(h.Now, c => new[] { Db("A", c, TimeSpan.FromHours(30), TimeSpan.FromMinutes(5), TimeSpan.FromDays(2)) });
        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, read, Ct);
        var detail = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Backup Overdue").DetailText;
        Assert.Contains("older than 1 day", detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheAlertDetail_NamesEachDatabasesOwnAge_WhenTheyDiffer_AndReadsAsBefore_WhenTheyDoNot()
    {
        var h = AllOn();
        h.ResolveThreshold = (wire, serverKey, database, global) =>
            wire == DarlingThresholdKeys.LogBackupOverdueMinutes && database == "Short" ? 30 : global;
        var e = h.Build();
        var read = ReadAt(h.Now, c => new[]
        {
            Db("Short", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(45), TimeSpan.FromDays(2)),
            Db("Long", c, TimeSpan.FromDays(1), TimeSpan.FromMinutes(61), TimeSpan.FromDays(2)),
        });
        await e.ApplyDatabaseProtectionAsync(ServerId, Name, read, Ct);
        var detail = Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Log Backup Overdue").DetailText;
        Assert.Contains("Short (45 minutes old, limit 30 minutes)", detail, StringComparison.Ordinal);
        Assert.Contains("Long (1 hour 1 minute old, limit 60 minutes)", detail, StringComparison.Ordinal);

        /* A server-wide age of 1440 minutes makes both databases healthy: no alert. */
        var quiet = AllOn();
        quiet.ProtectionThresholds = () => new DatabaseProtectionGlobalThresholds(168, 1440, 336);
        await quiet.Build().ApplyDatabaseProtectionAsync(ServerId, Name, read, Ct);
        Assert.Empty(quiet.Deliverer.Outcomes);
    }

    [Fact]
    public async Task TheStore_ReadsTheDefaultsOnAFreshStore_TheToolBoundsThem_AndAnOverrideChangesTheToolsBandAndTheFleetFacts()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-5);
            await InsertCaptureAsync(connection, ct, at, Db("Sales", at, TimeSpan.FromDays(1), TimeSpan.FromMinutes(90), TimeSpan.FromDays(2)));
        }, async (postgres, connection, ct) =>
        {
            /* A fresh store holds 168, 60 and 336. */
            var provider = new StoreConfigProvider(postgres);
            await provider.SeedIfEmptyAsync(new DarlingConfig(), ct);
            using (var doc = JsonDocument.Parse(await DarlingMcpAlertTools.GetAlertSettings(postgres)))
            {
                var root = doc.RootElement.TryGetProperty("settings", out var wrapped) ? wrapped : doc.RootElement;
                Assert.Equal(168, root.GetProperty("backup_overdue").GetProperty("threshold_hours").GetInt32());
                Assert.Equal(60, root.GetProperty("log_backup_overdue").GetProperty("threshold_minutes").GetInt32());
                Assert.Equal(336, root.GetProperty("checkdb_overdue").GetProperty("threshold_hours").GetInt32());
            }

            /* The tool refuses a value outside the bounds and accepts the bounds themselves. */
            foreach (var bad in new[] { "{\"log_backup_overdue\":{\"threshold_minutes\":0}}", "{\"log_backup_overdue\":{\"threshold_minutes\":86401}}",
                         "{\"backup_overdue\":{\"threshold_hours\":1441}}", "{\"checkdb_overdue\":{\"threshold_hours\":8761}}" })
            {
                Assert.Equal("invalid", DarlingMcpTestData.StatusOf(await DarlingMcpAlertTools.UpdateAlertSettings(postgres, bad)));
            }

            var top = await DarlingMcpAlertTools.UpdateAlertSettings(postgres,
                "{\"backup_overdue\":{\"threshold_hours\":1440},\"log_backup_overdue\":{\"threshold_minutes\":86400},\"checkdb_overdue\":{\"threshold_hours\":8760}}");
            Assert.False(McpHelpers.IsErrorEnvelope(top), top);
            var low = await DarlingMcpAlertTools.UpdateAlertSettings(postgres,
                "{\"backup_overdue\":{\"threshold_hours\":1},\"log_backup_overdue\":{\"threshold_minutes\":1},\"checkdb_overdue\":{\"threshold_hours\":1}}");
            Assert.False(McpHelpers.IsErrorEnvelope(low), low);
            await DarlingMcpAlertTools.UpdateAlertSettings(postgres,
                "{\"backup_overdue\":{\"threshold_hours\":168},\"log_backup_overdue\":{\"threshold_minutes\":60},\"checkdb_overdue\":{\"threshold_hours\":336}}");

            /* 90 minutes old against the 60-minute age: overdue on the tool and in the fleet facts. */
            async Task<(bool Overdue, long Threshold)> ToolLogBand()
            {
                using var doc = JsonDocument.Parse(await DarlingMcpDatabaseProtectionTools.GetDatabaseProtection(postgres, Name));
                var log = doc.RootElement.GetProperty("databases")[0].GetProperty("log_backup");
                return (log.GetProperty("overdue").GetBoolean(), log.GetProperty("threshold_minutes").GetInt64());
            }

            Assert.Equal((true, 60L), await ToolLogBand());
            Assert.True((await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct)).ContainsKey(ServerId));

            /* A server override set through the override store moves both. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, 'protection-override', 'protection-override') ON CONFLICT DO NOTHING", ServerId);
            await using (var transaction = await connection.BeginTransactionAsync(ct))
            {
                await ThresholdOverrideStore.UpsertAsync(connection, transaction, ServerId, null, DarlingThresholdKeys.LogBackupOverdueMinutes, 1440, "test", null, ct);
                await transaction.CommitAsync(ct);
            }

            Assert.Equal((false, 1440L), await ToolLogBand());
            Assert.False((await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct)).ContainsKey(ServerId));

            /* A database override beats the server's. */
            await using (var transaction = await connection.BeginTransactionAsync(ct))
            {
                await ThresholdOverrideStore.UpsertAsync(connection, transaction, ServerId, "Sales", DarlingThresholdKeys.LogBackupOverdueMinutes, 30, "test", null, ct);
                await transaction.CommitAsync(ct);
            }

            Assert.Equal((true, 30L), await ToolLogBand());

            /* The Viewer reads the same ages. */
            await using var viewer = new ViewerDataService(_storeConnectionString);
            var row = await viewer.GetAlertSettingsAsync(ct);
            Assert.Equal((168, 60, 336), (row!.BackupOverdueThresholdHours, row.LogBackupOverdueThresholdMinutes, row.CheckDbOverdueThresholdHours));
            return 0;
        });
    }

    private static DarlingServer ProtectionServer() =>
        new(ServerId, Name, Name, true, 16, engineKind: MonitoredEngineKind.SqlServer, engineEdition: CollectorEngineCapability.UnknownEngineEdition);

    [Fact]
    public void ATagOverride_BeatsTheGlobalValue_ButNotAServerOrDatabaseOverride()
    {
        var tags = new Dictionary<string, int> { [DarlingThresholdKeys.LogBackupOverdueMinutes] = 1440 };
        var global = DatabaseProtectionGlobalThresholds.Default;

        Assert.Equal(TimeSpan.FromMinutes(1440), DatabaseProtectionThresholdResolver.FromRows(global, [], tags).For("A").LogBackup);
        Assert.Equal(TimeSpan.FromMinutes(60), DatabaseProtectionThresholdResolver.FromRows(global, []).For("A").LogBackup);

        var server = DatabaseProtectionThresholdResolver.FromRows(global, [(null, DarlingThresholdKeys.LogBackupOverdueMinutes, 120)], tags);
        Assert.Equal(TimeSpan.FromMinutes(120), server.For("A").LogBackup);
        var database = DatabaseProtectionThresholdResolver.FromRows(
            global, [(null, DarlingThresholdKeys.LogBackupOverdueMinutes, 120), ("A", DarlingThresholdKeys.LogBackupOverdueMinutes, 30)], tags);
        Assert.Equal((TimeSpan.FromMinutes(30), TimeSpan.FromMinutes(120)), (database.For("A").LogBackup, database.For("B").LogBackup));
    }

    [Fact]
    public async Task ATagOverride_OfTheServersTag_MovesTheToolTheFleetFactsAndTheViewer_AndAServerOverrideStillBeatsIt()
    {
        await WithStoreAsync(async (connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-5);
            await InsertCaptureAsync(connection, ct, at, Db("Sales", at, TimeSpan.FromDays(1), TimeSpan.FromMinutes(90), TimeSpan.FromDays(2)));
        }, async (postgres, connection, ct) =>
        {
            async Task<bool> ToolLogOverdue()
            {
                using var doc = JsonDocument.Parse(await DarlingMcpDatabaseProtectionTools.GetDatabaseProtection(postgres, Name));
                return doc.RootElement.GetProperty("databases")[0].GetProperty("log_backup").GetProperty("overdue").GetBoolean();
            }

            async Task<string> ViewerStatus()
            {
                await using var viewer = new ViewerDataService(_storeConnectionString);
                return (await viewer.ReadDatabaseProtectionAsync(ProtectionServer(), DateTime.UtcNow, cancellationToken: ct)).Status;
            }

            async Task<bool> FleetOverdue() =>
                (await DarlingFleetReader.ReadDatabaseProtectionOverdueAsync(postgres, DateTime.UtcNow, ct)).ContainsKey(ServerId);

            /* 90 minutes old against the 60-minute age is overdue everywhere. */
            Assert.True(await ToolLogOverdue());
            Assert.Equal(ViewerDatabaseProtectionRead.Overdue, await ViewerStatus());
            Assert.True(await FleetOverdue());

            /* A 1440-minute override on a tag above the server's own tag moves all three, as it moves the service's alert. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, 'protection-tag', 'protection-tag') ON CONFLICT DO NOTHING", ServerId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.server_tags (name, parent_id) VALUES ('Production', NULL), ('east', 1)");
            await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.server_tag_map (server_id, tag_id) VALUES ($1, 2)", ServerId);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_threshold_overrides (scope_tag_id, threshold_key, value, set_by) VALUES (1, $1, 1440, 'test')", DarlingThresholdKeys.LogBackupOverdueMinutes);
            Assert.False(await ToolLogOverdue());
            Assert.Equal(ViewerDatabaseProtectionRead.Ok, await ViewerStatus());
            Assert.False(await FleetOverdue());

            /* A server override of 30 minutes beats the tag's 1440. */
            await using (var transaction = await connection.BeginTransactionAsync(ct))
            {
                await ThresholdOverrideStore.UpsertAsync(connection, transaction, ServerId, null, DarlingThresholdKeys.LogBackupOverdueMinutes, 30, "test", null, ct);
                await transaction.CommitAsync(ct);
            }

            Assert.True(await ToolLogOverdue());
            Assert.Equal(ViewerDatabaseProtectionRead.Overdue, await ViewerStatus());
            Assert.True(await FleetOverdue());
            return 0;
        });
    }

    [Fact]
    public async Task AStoreUpgradedFromV244_GainsTheThreeAgesAtTheirDefaults_AndKeepsItsOtherAlertSettings()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live database protection alert tests.");
        var ct = TestContext.Current.CancellationToken;
        /* #1776 own-store: a scratch database of its own, migrated from the ladder below. */
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.config_alert_settings (id) VALUES (1) ON CONFLICT DO NOTHING");
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config.config_alert_settings SET cpu_threshold_percent = 91, backup_overdue_enabled = TRUE");

            /* The store as V244 left it: none of the three columns, and no V245 row in the version table. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, 244, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM darling_schema_version WHERE version >= 245");
            await using (var check = new NpgsqlCommand(
                "SELECT count(*) FROM pg_attribute WHERE attrelid = 'config.config_alert_settings'::regclass AND NOT attisdropped " +
                "AND attname IN ('backup_overdue_threshold_hours', 'log_backup_overdue_threshold_minutes', 'checkdb_overdue_threshold_hours')", connection))
            {
                Assert.Equal(0L, await check.ExecuteScalarAsync(ct));
            }

            await PgMigrations.MigrateAsync(connection, ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var row = await viewer.GetAlertSettingsAsync(ct);
            Assert.NotNull(row);
            Assert.Equal((168, 60, 336), (row.BackupOverdueThresholdHours, row.LogBackupOverdueThresholdMinutes, row.CheckDbOverdueThresholdHours));
            Assert.Equal(91, row.CpuThresholdPercent);
            Assert.True(row.BackupOverdueEnabled);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
