/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
        });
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

        public Life StartLife(bool isAwsRds)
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
                ConnectionString = "Host=unused",
                Target = new CollectorTargetInfo { IsAurora = false, IsAwsRds = isAwsRds },
                StorageName = ServerName,
                ServerId = ServerId,
            };
            var snapshot = new AlertServerSnapshot(Key, ServerName, true, null, null, false, false, null) { ServerId = ServerId };
            var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePgCpuAsync", flags)!;
            var ct = Ct;

            return new Life { CpuPass = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })! };
        }

        /// <summary>A run of one-minute samples ending a minute ago, each at the stated instance CPU with no ACU figure.</summary>
        public async Task SeedAsync(double cpu, int samples)
        {
            var now = DateTime.UtcNow;
            for (var i = 0; i < samples; i++)
            {
                var at = DateTime.SpecifyKind(now.AddMinutes(-(samples - i)), DateTimeKind.Unspecified);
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

    private static async Task RunAsync(Func<Harness, Task> body)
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
                await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 16, ct);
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
