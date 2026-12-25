/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#13195: Google Cloud SQL and AlloyDB for PostgreSQL are recognised at connect, and the reads that cannot work there do not run.</summary>
[Collection("live-postgres")]
public sealed class GooglePostgresTargetTests
{
    /// <summary>A connect to a server that defines Google's setting gives that kind, and a plain server stays stock PostgreSQL.</summary>
    [Theory]
    [InlineData("cloudsql.supported_extensions", "cloudsql-postgres")]
    [InlineData("alloydb.supported_extensions", "alloydb-postgres")]
    [InlineData(null, "postgres")]
    public async Task Connect_GivesTheKindOfTheSettingTheServerDefines(string? setting, string expectedKind)
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(admin), "Set DARLING_TEST_PG to a Postgres connection string to run the Google probe test.");

        var ct = TestContext.Current.CancellationToken;
        /* Unpooled: PostgreSQL resets a custom setting to an empty string and not to NULL, so a reused session would still look like Google's. */
        await using var connection = new NpgsqlConnection(ScratchPostgres.UnpooledAdminConnectionString(admin!));
        await connection.OpenAsync(ct);
        if (setting is not null)
        {
            await using var set = new NpgsqlCommand($"SET {setting} = 'pg_cron'", connection);
            await set.ExecuteNonQueryAsync(ct);
        }

        var (isCloudSql, isAlloyDb) = await DarlingServerConnector.ProbeGooglePostgresAsync(connection, ct);
        var target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsCloudSqlPostgres = isCloudSql, IsAlloyDb = isAlloyDb };

        var kind = MonitoredEngineKind.For(target);
        Assert.Equal(expectedKind, kind);
        Assert.True(MonitoredEngineKind.IsPostgres(kind));
        Assert.Equal(setting is not null, MonitoredEngineKind.IsGooglePostgres(kind));
        Assert.All(CollectorEngineCapability.TargetsWithEngineKind(kind), t => Assert.Equal(kind, MonitoredEngineKind.For(t)));
        Assert.Equal(setting is null, CollectorEngineCapability.TargetsWithEngineKind(kind).Any(t => t.IsAwsRds));
    }
}
