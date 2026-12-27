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
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12274: a plain RDS for PostgreSQL target reads Performance Insights rows (#12296) with no ACU figure, so its High CPU alert
/// reads <c>pg_cpu_utilization</c> and pages on the instance CPU after the persistence gate, its fleet card bands that reading and
/// says <c>cpu_source</c> is Performance Insights, and a self-hosted target still reads host stats.
/// </summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
public sealed class PgPlainRdsCpuAlertLiveTests
{
    private const string ServerName = "plain-rds-cpu-live";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly string Key = ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

    [Theory]
    [InlineData(false, false, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    public void HostStatsAreReadOnlyWhenTheTargetIsNeitherAuroraNorPlainRds(bool isAurora, bool isAwsRds, bool expected)
    {
        var target = new CollectorTargetInfo { IsAurora = isAurora, IsAwsRds = isAwsRds };

        Assert.Equal(expected, DarlingWorker.PgCpuUsesHostStats(target));
    }

    [Fact]
    public void APlainRdsCardWithNoAcuBandsItsInstanceCpu_AndNamesPerformanceInsights()
    {
        var now = new DateTime(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);
        var card = DarlingFleetReader.BuildCard(
            new DarlingFleetReader.FleetServerRow(1, "pg-1", "pg-1", null, MonitoredEngineKind.Postgres, false),
            default,
            new DarlingFleetReader.PgCpuRow(97.0, null, null),
            default, default, default, default, default, default,
            now.AddSeconds(-30), default, null, now,
            TimeSpan.FromHours(1),
            DeadlockRateThresholds.Default);

        Assert.Equal(FleetCpuSource.PerformanceInsights, card.CpuSource);
        Assert.Equal(HealthSeverity.Critical, card.CpuSeverity);
        Assert.Equal(HealthSeverity.Critical, ServerHealthClassifier.OverallMetricSeverity(card.ToHealthMetricsValue));

        /* Aurora keeps its rule: no ACU figure on a serverless instance is not measured, never a verdict. */
        var aurora = DarlingFleetReader.BuildCard(
            new DarlingFleetReader.FleetServerRow(1, "pg-1", "pg-1", null, MonitoredEngineKind.AuroraPostgres, false),
            default,
            new DarlingFleetReader.PgCpuRow(97.0, null, null),
            default, default, default, default, default, default,
            now.AddSeconds(-30), default, null, now,
            TimeSpan.FromHours(1),
            DeadlockRateThresholds.Default);
        Assert.Equal(HealthSeverity.Unknown, aurora.CpuSeverity);
    }

    [Fact]
    public void TheViewerCardAgreesWithTheFleetCardForPlainRds()
    {
        var now = new DateTime(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);
        var card = new ServerSummaryItem
        {
            ServerName = "pg-1",
            ServerId = 1,
            InstanceCpuPercent = 97.0,
            IsPostgres = true,
            IsAurora = false,
            LastCollectionTime = now.AddSeconds(-30),
        };
        card.ApplyFreshness(now);

        Assert.Equal(FleetCpuSource.PerformanceInsights, card.CpuSource);
        Assert.Equal(HealthSeverity.Critical, card.CpuSeverity);

        /* #13481: an Aurora target needs an hour of history without a capacity figure before its CPU is a verdict. */
        card.IsAurora = true;
        Assert.Equal(HealthSeverity.Unknown, card.CpuSeverity);
        card.HasHourOfHistory = true;
        Assert.Equal(HealthSeverity.Critical, card.CpuSeverity);
    }

    [Fact]
    public async Task APlainRdsTargetWithInstanceCpuAt97AndNoAcu_PagesHighCpu()
    {
        await RunAsync(async h =>
        {
            await h.SeedAsync(97, 6);
            var life = h.StartLife(isAwsRds: true);

            await life.CpuPass();

            var rows = await h.RowsAsync();
            Assert.Contains(rows, r => r.Metric == AlertEngine.CpuPersistenceMetric);
            Assert.NotEmpty(h.Endpoint.Bodies);

            /* The tier the fire wore: Critical at 97 percent, the figure the card bands, not the Warning an ungraded reading maps to (#12321 review). */
            var context = await h.ContextJsonAsync();
            Assert.Contains("\"Severity\":\"Critical\"", context, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AnAuroraServerlessTargetTheProbeCalledPlain_WithAcuHistory_PagesNothingOnAcuLessMinutes()
    {
        await RunAsync(async h =>
        {
            /* A day of ACU-bearing rows, then six minutes at 97 percent with no ACU point: the probe said "not Aurora" and the endpoint is an
               instance name, so only the stored history can say this is serverless. */
            await h.SeedAcuHistoryAsync();
            await h.SeedAsync(97, 6);
            var life = h.StartLife(isAwsRds: true);

            await life.CpuPass();

            Assert.Empty(await h.RowsAsync());
            Assert.Empty(h.Endpoint.Bodies);
        });
    }

    [Fact]
    public async Task AClusterEndpointIsAuroraWhateverTheProbeSaid_SoTheSixtyMinuteFloorStillHolds()
    {
        await RunAsync(async h =>
        {
            /* No ACU row anywhere and only six minutes of history: a plain instance pages (above), a cluster endpoint waits for the hour. */
            await h.SeedAsync(97, 6);
            var life = h.StartLife(isAwsRds: true, host: "pg-1.cluster-abc123xyz.us-east-1.rds.amazonaws.com");

            await life.CpuPass();

            Assert.Empty(await h.RowsAsync());
            Assert.Empty(h.Endpoint.Bodies);
        });
    }

    [Theory]
    [InlineData("pg-1.cluster-abc123xyz.us-east-1.rds.amazonaws.com", true)]
    [InlineData("pg-1.cluster-ro-abc123xyz.us-east-1.rds.amazonaws.com", true)]
    [InlineData("pg-1.cluster-custom-abc123xyz.us-east-1.rds.amazonaws.com", true)]
    [InlineData("pg-1.abc123xyz.us-east-1.rds.amazonaws.com", false)]
    [InlineData("db.example.com", false)]
    public void OnlyAnAuroraClusterEndpointIsRecognisedByItsName(string host, bool expected)
    {
        Assert.Equal(expected, DarlingWorker.PgHostIsRdsClusterEndpoint("Host=" + host));
    }

    [Fact]
    public async Task TheFleetCardBandsAPlainRdsOnItsInstanceCpu_ButNotATargetWithAcuHistory()
    {
        await RunAsync(async h =>
        {
            await h.SeedAsync(97, 6);
            var now = DateTime.UtcNow;
            var plain = await DarlingFleetReader.GetFleetOverviewAsync(h.Source, now.AddHours(-1), now, now, cancellationToken: h.Ct);
            Assert.Equal(HealthSeverity.Critical, plain.Cards.Single(c => c.ServerId == ServerId).CpuSeverity);

            /* The same newest row with an ACU-bearing day behind it is serverless: no capacity figure now is not measured, never a verdict. */
            await h.SeedAcuHistoryAsync();
            var serverless = await DarlingFleetReader.GetFleetOverviewAsync(h.Source, now.AddHours(-1), now, now, cancellationToken: h.Ct);
            Assert.NotEqual(HealthSeverity.Critical, serverless.Cards.Single(c => c.ServerId == ServerId).CpuSeverity);
        });
    }

    /// <summary>#13481: the alert, the fleet card and the analysis agree on an Aurora target with no capacity figure. An hour of history
    /// without one is a provisioned instance, less history is not known yet, and any capacity figure in the week is Serverless.</summary>
    [Theory]
    [InlineData(90, 1, false, true)]
    [InlineData(30, 1, false, false)]
    [InlineData(90, 1, true, false)]
    [InlineData(60, 2, false, false)]
    public async Task TheAlertTheCardAndTheAnalysis_AgreeOnAnAuroraTargetWithNoCapacityFigure(int samples, int newestMinutesAgo, bool acuHistory, bool provisioned)
    {
        await RunAsync(async h =>
        {
            await h.SeedAsync(97, samples, newestMinutesAgo);
            if (acuHistory)
            {
                await h.SeedAcuHistoryAsync();
            }

            var now = DateTime.UtcNow;
            var known = await DarlingPgCpuUtilizationReader.IsKnownProvisionedAsync(h.Source, ServerId, now, cancellationToken: h.Ct);
            var fleet = await DarlingFleetReader.GetFleetOverviewAsync(h.Source, now.AddHours(-1), now, now, cancellationToken: h.Ct);
            var cpu = Assert.Single(await h.CollectFactsAsync(), f => f.Key == PgTargetFactKeys.CpuPercent);

            Assert.Equal(provisioned, known);
            Assert.Equal(provisioned ? HealthSeverity.Critical : HealthSeverity.Unknown, fleet.Cards.Single(c => c.ServerId == ServerId).CpuSeverity);
            Assert.Equal(provisioned ? 1 : 0, cpu.Metadata[PgTargetScorer.CpuCapacityMeasuredKey]);
        }, MonitoredEngineKind.AuroraPostgres);
    }

    [Fact]
    public void ACardWithAcuHistoryButNoAcuOnItsNewestRow_IsNotBandedOnInstanceCpu()
    {
        var now = new DateTime(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);
        var card = DarlingFleetReader.BuildCard(
            new DarlingFleetReader.FleetServerRow(1, "pg-1", "pg-1", null, MonitoredEngineKind.Postgres, false),
            default,
            new DarlingFleetReader.PgCpuRow(97.0, null, null, HasCapacityHistory: true),
            default, default, default, default, default, default,
            now.AddSeconds(-30), default, null, now,
            TimeSpan.FromHours(1),
            DeadlockRateThresholds.Default);

        Assert.Equal(HealthSeverity.Unknown, card.CpuSeverity);
    }

    [Fact]
    public async Task AnalyzeServer_GradesAPlainRdsCpuFact_AndNamesPerformanceInsightsNotAcu()
    {
        await RunAsync(async h =>
        {
            await h.SeedAsync(97, 6);
            var facts = await h.CollectFactsAsync();

            var cpu = Assert.Single(facts, f => f.Key == PgTargetFactKeys.CpuPercent);
            Assert.Equal(97.0, cpu.Value);
            Assert.Equal(1, cpu.Metadata[PgTargetScorer.CpuCapacityMeasuredKey]);
            Assert.True(PgTargetScorer.ScoreBase(cpu) >= 1.0, "97 percent is past the critical bar");
            cpu.BaseSeverity = PgTargetScorer.ScoreBase(cpu);

            var block = PgTargetAdvice.Compose(PgTargetFactKeys.CpuPercent, new Dictionary<string, Fact> { [cpu.Key] = cpu })!;
            Assert.Contains("Performance Insights", block.Investigation, StringComparison.Ordinal);
            Assert.DoesNotContain("ACU", block.Headline + block.Investigation + block.Remediation, StringComparison.Ordinal);

            /* A target with ACU history stays on its capacity rule: the raw reading is reported, not graded. */
            await h.SeedAcuHistoryAsync();
            var serverless = Assert.Single(await h.CollectFactsAsync(), f => f.Key == PgTargetFactKeys.CpuPercent);
            Assert.Equal(0.0, PgTargetScorer.ScoreBase(serverless));
        });
    }

    private const string AzureResourceId =
        "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.DBforPostgreSQL/flexibleServers/pg-azure";

    [Fact]
    public async Task AnAzureTargetWithAResourceIdAt97_PagesCriticalAndNamesAzureMonitor()
    {
        await RunAsync(async h =>
        {
            await h.SeedAsync(97, 6);
            var life = h.StartLife(isAwsRds: false, isAzurePostgres: true, azureResourceId: AzureResourceId);

            await life.CpuPass();

            Assert.Contains(await h.RowsAsync(), r => r.Metric == AlertEngine.CpuPersistenceMetric);
            var body = string.Concat(h.Endpoint.Bodies);
            Assert.Contains("Azure Monitor CPU", body, StringComparison.Ordinal);
            Assert.DoesNotContain("ACU", body, StringComparison.Ordinal);
            Assert.DoesNotContain("allocated", body, StringComparison.Ordinal);
            Assert.Contains("\"Severity\":\"Critical\"", await h.ContextJsonAsync(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public void AzureAlertSourceFollowsTheResourceId_AndOnlyAnAzureReadingLeavesHostStats()
    {
        var withId = new CollectorTargetInfo { IsAzurePostgres = true, AzureResourceId = AzureResourceId };
        var noId = new CollectorTargetInfo { IsAzurePostgres = true };
        var other = new CollectorTargetInfo { AzureResourceId = AzureResourceId };

        Assert.Equal(FleetCpuSource.AzureMonitor, DarlingWorker.PgCpuSource(withId));
        Assert.Equal(FleetCpuSource.PerformanceInsights, DarlingWorker.PgCpuSource(noId));
        Assert.Equal(FleetCpuSource.PerformanceInsights, DarlingWorker.PgCpuSource(other));
        Assert.False(DarlingWorker.PgCpuUsesHostStats(withId));
        Assert.True(DarlingWorker.PgCpuUsesHostStats(noId));
        Assert.Equal(AlertSeverityLevel.Critical, DarlingWorker.GradePgCpuFire(97.0, null, FleetCpuSource.AzureMonitor));
        Assert.Equal(AlertSeverityLevel.Warning, DarlingWorker.GradePgCpuFire(97.0, null));
    }

    [Fact]
    public void TheViewerCardNamesTheAzureSources()
    {
        var now = new DateTime(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);
        var card = new ServerSummaryItem
        {
            ServerName = "pg-azure", ServerId = 2, InstanceCpuPercent = 97.0, IsPostgres = true, IsAzurePostgres = true,
            HasAzureResourceId = true, LastCollectionTime = now.AddSeconds(-30),
        };
        card.ApplyFreshness(now);
        Assert.Equal(FleetCpuSource.AzureMonitor, card.CpuSource);
        Assert.Equal(HealthSeverity.Critical, card.CpuSeverity);
        Assert.Equal("Azure Monitor", card.CpuDetail);

        var noId = new ServerSummaryItem
        {
            ServerName = "pg-azure", ServerId = 2, IsPostgres = true, IsAzurePostgres = true, LastCollectionTime = now.AddSeconds(-30),
        };
        noId.ApplyFreshness(now);
        Assert.Equal(FleetCpuSource.PreconditionAzureResourceId, noId.CpuSource);
        Assert.Equal("set the Azure resource id", noId.CpuDetail);
        Assert.Null(ServerSummaryItem.CpuSourceLabel(FleetCpuSource.PerformanceInsights));
    }

    [Fact]
    public async Task ASelfHostedTargetStillReadsHostStats_SoStrayInstanceCpuRowsPageNothing()
    {
        await RunAsync(async h =>
        {
            await h.SeedAsync(97, 6);
            var life = h.StartLife(isAwsRds: false);

            await life.CpuPass();

            Assert.Empty(await h.RowsAsync());
            Assert.Empty(h.Endpoint.Bodies);
        });
    }

    private sealed class Life
    {
        public required Func<Task> CpuPass { get; init; }
    }

    private sealed class Harness
    {
        public required NpgsqlDataSource Source { get; init; }
        public required CapturingWebhookEndpoint Endpoint { get; init; }
        public required CancellationToken Ct { get; init; }

        public Life StartLife(bool isAwsRds, string host = "unused", string? azureResourceId = null, bool isAzurePostgres = false)
        {
            var config = new DarlingConfig();
            config.Webhooks.GenericUrl = Endpoint.Url;
            config.Alerts.CpuEnabled = true;
            var settings = new DarlingAlertSettings(config);
            var history = new PgAlertHistoryStore(Source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
            var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
            var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);

            var worker = new DarlingWorker(
                NullLogger<DarlingWorker>.Instance,
                NullLoggerFactory.Instance,
                new McpRuntimeState(),
                new WebRuntimeState(),
                new MonitoredServerRegistryState(),
                new CollectorRuntimeState(),
                new WebTlsCertificateState(),
                new BaselineCache(),
                new ReadLatencyAccumulator())
            {
                StoreForTests = Source,
            };
            var flags = BindingFlags.NonPublic | BindingFlags.Instance;
            typeof(DarlingWorker).GetField("_alertDeliverer", flags)!.SetValue(worker, deliverer);

            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = ServerName },
                ConnectionString = "Host=" + host,
                Target = new CollectorTargetInfo
                {
                    IsAurora = false, IsAwsRds = isAwsRds, IsAzurePostgres = isAzurePostgres, AzureResourceId = azureResourceId,
                },
                StorageName = ServerName,
                ServerId = ServerId,
            };
            var snapshot = new AlertServerSnapshot(Key, ServerName, true, null, null, false, false, null) { ServerId = ServerId };
            var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePgCpuAsync", flags)!;
            var ct = Ct;

            return new Life { CpuPass = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })! };
        }

        /// <summary>A run of one-minute samples, the newest <paramref name="newestMinutesAgo"/> old, each at the stated instance CPU with no ACU figure.</summary>
        public async Task SeedAsync(double cpu, int samples, int newestMinutesAgo = 1)
        {
            var now = DateTime.UtcNow;
            for (var i = 0; i < samples; i++)
            {
                var at = DateTime.SpecifyKind(now.AddMinutes(1 - newestMinutesAgo - (samples - i)), DateTimeKind.Unspecified);
                await using var command = Source.CreateCommand(
                    "INSERT INTO pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent) "
                    + "VALUES ($1, $2, $3, $4, $2, $5)");
                command.Parameters.AddWithValue(CollectionIdGenerator.Next());
                command.Parameters.AddWithValue(at);
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(ServerName);
                command.Parameters.AddWithValue(cpu);
                await command.ExecuteNonQueryAsync(Ct);
            }
        }

        /// <summary>A day of ACU-bearing rows ending two hours ago: the stored signal of a Serverless v2 instance.</summary>
        public async Task SeedAcuHistoryAsync()
        {
            var now = DateTime.UtcNow;
            for (var i = 0; i < 24; i++)
            {
                var at = DateTime.SpecifyKind(now.AddHours(-2 - i), DateTimeKind.Unspecified);
                await using var command = Source.CreateCommand(
                    "INSERT INTO pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent, acu_utilization_percent, serverless_capacity_acu, max_configured_acu) "
                    + "VALUES ($1, $2, $3, $4, $2, 40, 30, 4, 12)");
                command.Parameters.AddWithValue(CollectionIdGenerator.Next());
                command.Parameters.AddWithValue(at);
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(ServerName);
                await command.ExecuteNonQueryAsync(Ct);
            }
        }

        public async Task<string> ContextJsonAsync()
        {
            await using var command = Source.CreateCommand(
                "SELECT context_json FROM config_alert_log WHERE server_id = $1 AND metric_name = $2 ORDER BY alert_time DESC LIMIT 1");
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(AlertEngine.CpuPersistenceMetric);
            return Convert.ToString(await command.ExecuteScalarAsync(Ct), System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty;
        }

        public async Task<List<Fact>> CollectFactsAsync()
        {
            var now = DateTime.UtcNow;
            var context = new AnalysisContext
            {
                ServerId = ServerId, ServerName = ServerName, TimeRangeStart = now.AddHours(-1), TimeRangeEnd = now, ServerUtcOffset = TimeSpan.Zero,
                Coverage = new WindowCoverage { NominalMs = 3_600_000, ObservedMs = 3_600_000, SampleCount = 6 },
            };
            return (await new PgTargetFactCollector(Source).CollectFactsAsync(context)).ToList();
        }

        public async Task<List<(string Metric, bool Muted, string? Detail)>> RowsAsync()
        {
            var rows = new List<(string, bool, string?)>();
            await using var command = Source.CreateCommand(
                "SELECT metric_name, muted, detail_text FROM config_alert_log WHERE server_id = $1 ORDER BY alert_time");
            command.Parameters.AddWithValue(ServerId);
            await using var reader = await command.ExecuteReaderAsync(Ct);
            while (await reader.ReadAsync(Ct))
            {
                rows.Add((reader.GetString(0), reader.GetBoolean(1), reader.IsDBNull(2) ? null : reader.GetString(2)));
            }

            return rows;
        }
    }

    private static async Task RunAsync(Func<Harness, Task> body, string engineKind = MonitoredEngineKind.Postgres)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the #12274 plain RDS High CPU tests.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var storeString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        var bodySucceeded = false;
        try
        {
            await using var source = NpgsqlDataSource.Create(storeString);
            await using (var stop = source.CreateCommand("SELECT _timescaledb_functions.stop_background_workers()"))
            {
                await stop.ExecuteNonQueryAsync(ct);
            }

            await using (var connection = new NpgsqlConnection(storeString))
            {
                await connection.OpenAsync(ct);
                await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, engineKind, 16, ct);
            }

            using var endpoint = new CapturingWebhookEndpoint();
            await body(new Harness { Source = source, Endpoint = endpoint, Ct = ct });
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
