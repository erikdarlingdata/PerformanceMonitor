/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12102: the <c>log_capture</c> facet of the plan-capture readiness read, run through the shipped statement on a real PostgreSQL with the
/// <c>logging_collector</c> and <c>log_destination</c> reads swapped for literals (the shared store cannot be restarted with them off) and the
/// grant judged for real, as a role that holds pg_monitor alone or as the store's superuser. The facet names every missing piece with its own fix line,
/// and it is absent on Aurora and RDS. Skips without <c>DARLING_TEST_PG</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class PgPlanCaptureReadinessLogCaptureLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string BareRole = "plc_bare_login_12102";

    private static string Sql(string collector, string destination, bool aurora = false, bool rds = false, bool azure = false, string? sessionPreload = null,
        string serverName = "target-a", string? azureResourceId = null, Dictionary<string, string?>? settings = null)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = serverName,
            CollectionTime = new DateTime(2026, 12, 19, 1, 0, 0, DateTimeKind.Unspecified),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAurora = aurora, IsAwsRds = rds, IsAzurePostgres = azure, AzureResourceId = azureResourceId },
        };

        var text = PgPlanCaptureReadinessCollector.Instance.BuildQuery(context).Text;
        foreach (var (from, to) in new[]
        {
            ("current_setting('logging_collector', true)", "'" + collector + "'::text"),
            ("current_setting('log_destination', true)", "'" + destination + "'::text"),
        })
        {
            Assert.Contains(from, text, StringComparison.Ordinal);
            text = text.Replace(from, to, StringComparison.Ordinal);
        }

        foreach (var (setting, value) in settings ?? [])
        {
            var read = $"current_setting('{setting}', true)";
            Assert.Contains(read, text, StringComparison.Ordinal);
            text = text.Replace(read, value is null ? "NULL::text" : $"'{value}'::text", StringComparison.Ordinal);
        }

        if (sessionPreload is not null)
        {
            text = text.Replace("current_setting('shared_preload_libraries', true)", "''::text", StringComparison.Ordinal)
                .Replace("current_setting('session_preload_libraries', true)", "'" + sessionPreload + "'::text", StringComparison.Ordinal);
        }

        return text;
    }

    private static async Task<Dictionary<string, (bool Satisfied, string Observed, string Detail)>> RunAsync(
        string collector, string destination, bool asBareRole = false, bool aurora = false, bool rds = false, bool withoutMonitor = false, bool azure = false, string? sessionPreload = null,
        string serverName = "target-a", string? azureResourceId = null, Dictionary<string, string?>? settings = null)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a throwaway PostgreSQL to run the live readiness test.");

        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            if (asBareRole)
            {
                /* #12102: withoutMonitor is the login that was granted pg_read_file by itself, so it holds no EXECUTE on pg_current_logfile. */
                var grant = withoutMonitor
                    ? $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_file(text, bigint, bigint) TO {BareRole}; GRANT pg_read_all_settings TO {BareRole}"
                    : $"GRANT pg_monitor TO {BareRole}";
                foreach (var statement in new[] { $"DROP ROLE IF EXISTS {BareRole}", $"CREATE ROLE {BareRole} NOLOGIN", grant, $"SET ROLE {BareRole}" })
                {
                    await using var setup = new NpgsqlCommand(statement, connection);
                    await setup.ExecuteNonQueryAsync(ct);
                }
            }

            var facets = new Dictionary<string, (bool, string, string)>();
            await using (var command = new NpgsqlCommand(Sql(collector, destination, aurora, rds, azure, sessionPreload, serverName, azureResourceId, settings), connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    facets[reader.GetString(0)] = (reader.GetBoolean(1), reader.GetString(2), reader.GetString(3));
                }
            }

            bodySucceeded = true;
            return facets;
        }
        finally
        {
            if (asBareRole)
            {
                foreach (var statement in new[] { "RESET ROLE", $"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = '{BareRole}') THEN EXECUTE 'DROP OWNED BY {BareRole}'; END IF; END $$", $"DROP ROLE IF EXISTS {BareRole}" })
                {
                    try
                    {
                        await using var cleanup = new NpgsqlCommand(statement, connection);
                        await cleanup.ExecuteNonQueryAsync(CancellationToken.None);
                    }
                    catch (PostgresException) when (!bodySucceeded)
                    {
                        /* The body's own failure is the one to report. */
                    }
                }
            }
        }
    }

    [Fact]
    public async Task ALogTheReadersCanTake_IsSatisfied_ForALoginThatCanExecutePgReadFile()
    {
        var facets = await RunAsync("on", "stderr");

        Assert.True(facets["log_capture"].Satisfied, facets["log_capture"].Detail);
    }

    [Fact]
    public async Task ACollectorThatIsOff_NamesTheAlterSystemLineAndTheRestart()
    {
        var facets = await RunAsync("off", "stderr");

        Assert.False(facets["log_capture"].Satisfied);
        Assert.Contains("ALTER SYSTEM SET logging_collector = on", facets["log_capture"].Detail, StringComparison.Ordinal);
        Assert.Contains("restart", facets["log_capture"].Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("log_destination = ", facets["log_capture"].Detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AutoExplainLoadedThroughSessionPreloadLibraries_IsLoaded()
    {
        var facets = await RunAsync("on", "stderr", sessionPreload: "auto_explain");

        Assert.True(facets["library_loaded"].Satisfied, facets["library_loaded"].Detail);
        Assert.Contains("session_preload_libraries", facets["library_loaded"].Observed, StringComparison.Ordinal);
        Assert.Contains("the monitoring login's own session", facets["library_loaded"].Detail, StringComparison.Ordinal);
    }

    private const string FlexibleId = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.DBforPostgreSQL/flexibleServers/az1";
    private const string HorizonId = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.HorizonDb/clusters/hz1";

    /// <summary>#13238: a flexible server's log row needs the resource id and the log file parameter and names what is missing. HorizonDB, told
    /// apart by its id or its host, is an engine limit.</summary>
    [Theory]
    [InlineData("target-a", FlexibleId, "on", true, false, null, null)]
    [InlineData("target-a", null, "on", false, false, "azureResourceId", "logfiles.download_enable")]
    [InlineData("target-a", FlexibleId, "off", false, false, "logfiles.download_enable", "azureResourceId")]
    [InlineData("target-a", FlexibleId, null, false, false, "logfiles.download_enable", "azureResourceId")]
    [InlineData("target-a", HorizonId, "on", false, true, null, "logfiles.download_enable")]
    [InlineData("hz1.region.horizondb.azure.com:pg", null, "on", false, true, null, "azureResourceId")]
    public async Task OnAzure_TheLogRowNeedsTheIdAndTheParameter_AndHorizonDbIsALimit(
        string server, string? resourceId, string? download, bool met, bool limit, string? names, string? doesNotName)
    {
        var facets = await RunAsync("off", "stderr,csvlog", azure: true, serverName: server, azureResourceId: resourceId, settings: new()
        {
            ["logfiles.download_enable"] = download, ["log_line_prefix"] = "%t-%c-", ["shared_preload_libraries"] = "auto_explain",
            ["auto_explain.log_verbose"] = "on", ["compute_query_id"] = "on", ["server_version_num"] = "170000",
        });

        var (satisfied, _, detail) = facets["log_capture"];
        Assert.Equal(met, satisfied);
        Assert.Equal(limit, DarlingPgPlanCaptureReadinessReader.IsEngineLimitRow("log_capture", satisfied, detail));
        Assert.Contains(names ?? string.Empty, detail, StringComparison.Ordinal);
        Assert.False(doesNotName is not null && detail.Contains(doesNotName, StringComparison.Ordinal), detail);
        Assert.DoesNotContain("ALTER SYSTEM", detail, StringComparison.Ordinal);
        if (!limit)
        {
            Assert.True(facets["log_line_prefix_readable"].Satisfied);
            Assert.Contains("%m [%p] %q%u@%d %e ", facets["log_line_prefix_readable"].Detail, StringComparison.Ordinal);
            Assert.True(facets["library_loaded"].Satisfied);
            Assert.DoesNotContain("restart", facets["library_loaded"].Detail, StringComparison.Ordinal);
            Assert.True(facets["plan_attribution"].Satisfied);
            Assert.DoesNotContain("csvlog", facets["plan_attribution"].Detail, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData("syslog")]
    [InlineData("eventlog")]
    [InlineData("syslog,eventlog")]
    public async Task ADestinationWithoutStderrCsvlogOrJsonlog_NamesTheFixLine(string destination)
    {
        var facets = await RunAsync("on", destination);

        Assert.False(facets["log_capture"].Satisfied);
        Assert.Contains("ALTER SYSTEM SET log_destination = 'stderr'", facets["log_capture"].Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER SYSTEM SET logging_collector", facets["log_capture"].Detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACsvlogOrJsonlogDestinationOnItsOwn_IsReadable()
    {
        Assert.True((await RunAsync("on", "csvlog"))["log_capture"].Satisfied);
        Assert.True((await RunAsync("on", "Syslog, JSONlog"))["log_capture"].Satisfied);
    }

    [Fact]
    public async Task ALoginWithoutPgReadFile_NamesTheGrantWithItsOwnName()
    {
        var facets = await RunAsync("on", "stderr", asBareRole: true);

        Assert.False(facets["log_capture"].Satisfied);
        Assert.Contains($"GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_file(text, bigint, bigint) TO {BareRole}.", facets["log_capture"].Detail, StringComparison.Ordinal);
        Assert.Contains("pg_read_file EXECUTE=missing", facets["log_capture"].Observed, StringComparison.Ordinal);
    }

    /// <summary>#12102: the tail falls back to the listing without the grant, so the missing EXECUTE is advice and never turns the facet unsatisfied.</summary>
    [Fact]
    public async Task ALoginWithoutPgCurrentLogfile_IsStillSatisfied_AndIsAdvisedOfTheGrant()
    {
        var facets = await RunAsync("on", "stderr", asBareRole: true, withoutMonitor: true);

        Assert.True(facets["log_capture"].Satisfied, facets["log_capture"].Detail);
        Assert.Contains($"GRANT EXECUTE ON FUNCTION pg_catalog.pg_current_logfile(text) TO {BareRole}.", facets["log_capture"].Detail, StringComparison.Ordinal);
        Assert.Contains("pg_current_logfile EXECUTE=missing", facets["log_capture"].Observed, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ALoginWithPgMonitor_IsGivenNoPgCurrentLogfileAdvice()
    {
        var facets = await RunAsync("on", "stderr", asBareRole: false);

        Assert.DoesNotContain("pg_current_logfile(text) TO", facets["log_capture"].Detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task EveryMissingPieceIsNamedInOneAnswer()
    {
        var facets = await RunAsync("off", "syslog", asBareRole: true);

        var detail = facets["log_capture"].Detail;
        Assert.False(facets["log_capture"].Satisfied);
        Assert.Contains("ALTER SYSTEM SET logging_collector = on", detail, StringComparison.Ordinal);
        Assert.Contains("ALTER SYSTEM SET log_destination = 'stderr'", detail, StringComparison.Ordinal);
        Assert.Contains("GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_file", detail, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task OnAuroraAndRds_NoLogCaptureRowIsWritten(bool aurora, bool rds)
    {
        var facets = await RunAsync("off", "syslog", aurora: aurora, rds: rds);

        Assert.DoesNotContain("log_capture", facets.Keys);
        Assert.Contains("message_locale", facets.Keys);
    }
}
