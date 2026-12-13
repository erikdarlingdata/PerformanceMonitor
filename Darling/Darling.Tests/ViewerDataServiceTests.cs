/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using System.Windows.Media;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the viewer's SQL against the Darling store contract (no live Postgres needed). (The naive-UTC →
/// display conversion moved to the mode-aware <c>ViewerTimeHelper</c>, pinned in
/// <c>ViewerTimeHelperTests</c>; the Overview trend reads + wait-category roll-up are pinned in
/// <c>ViewerTrendsTests</c>; the server VERSION label moved to <c>MonitoredEngineVersion</c> when it became
/// engine-aware at #3145, and is pinned — table, callers, and the scans that discover the render sites — in
/// <c>EngineAwareVersionLabelTests</c>.)
/// </summary>
public sealed class ViewerDataServiceTests
{
    [Fact]
    public void ServersSql_ReadsTheServerListOrderedByDisplayName()
    {
        Assert.Contains("FROM servers", ViewerDataService.ServersSql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY display_name", ViewerDataService.ServersSql, StringComparison.Ordinal);
        Assert.Contains("server_id, server_name, display_name, is_enabled, sql_major_version", ViewerDataService.ServersSql, StringComparison.Ordinal);
    }

    /* The Collection Health SQL is no longer the shell's DISTINCT-ON latest-run placeholder; W1i
       replaced it with Lite's 7-day aggregate, pinned in ViewerDailyHealthTests along with the Daily
       Summary reads. */

    /* The version-label theory that lived here pinned ViewerDataService.SqlVersionLabel, an engine-BLIND
       formatter: it mapped a SQL Server major to a product name and every caller had to remember to ask
       what engine the row was. Two of the four did not, and a PostgreSQL target — whose sql_major_version
       is 0 — was labelled "SQL Server v0" in the fleet sidebar (#3145). The table is now private inside
       MonitoredEngineVersion behind an entry point that takes the engine discriminator, so there is no
       longer an engine-blind label to pin here. Its successors, including the 11/12 arms this theory never
       covered and the whole caller population, are in EngineAwareVersionLabelTests.

       The naive-UTC → display conversion moved from ViewerDataService.ToLocalTime to the mode-aware
       ViewerTimeHelper (Server/Local/UTC); it is pinned in ViewerTimeHelperTests. */

    /* The old placeholder CollectorHealthRow record (a single latest-run snapshot with
       CollectionTimeLocal) was replaced by Lite's rich 7-day aggregate class in W1i; its HealthStatus
       banding + formatting are pinned in ViewerDailyHealthTests. */
}

/// <summary>
/// The viewer's sliver of darling.json: the service's resolution order and lenient JSON
/// (comments, trailing commas, case-insensitive names), but only the postgres section —
/// including the managed bundled-Postgres mode, whose derivation (credential path convention +
/// DPAPI entropy) is pinned against the SERVICE's DarlingSecrets/DarlingManagedPostgres here,
/// because the viewer deliberately duplicates those constants instead of referencing the
/// service project.
/// <para>In the <c>darling-config-env</c> collection because the resolution test sets the process-wide
/// <c>DARLING_CONFIG</c> variable — see <see cref="DarlingConfigEnvironmentCollection"/> for why saving
/// and restoring it in a <c>finally</c> is not enough on its own.</para>
/// </summary>
[Collection("darling-config-env")]
public sealed class ViewerSettingsTests
{
    [Fact]
    public void Parse_ManagedMode_DefaultsToAdminRole_DerivesFromTheAdminCredential()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "DPAPI requires Windows.");

        var root = Directory.CreateTempSubdirectory("darling-viewer-managed-");
        try
        {
            /* The SERVICE provisions the least-privilege roles and writes their credentials; the
               VIEWER (default connectAs = admin) must derive the connection string for the admin
               role from the admin credential (V8 security split — no longer the darling superuser). */
            var dataDirectory = Path.Combine(root.FullName, "pg");
            var adminCredential = PerformanceMonitor.Darling.Service.DarlingManagedPostgres.AdminCredentialPathFor(dataDirectory);
            File.WriteAllText(adminCredential, PerformanceMonitor.Darling.Service.DarlingSecrets.Protect("admin-pw"));

            var json = $$"""
                {
                  "postgres": {
                    "managed": true,
                    "port": 5991,
                    "dataDirectory": {{JsonSerializer.Serialize(dataDirectory)}}
                  }
                }
                """;

            var settings = ViewerSettings.Parse(json);
            /* The flag the startup diagnostics report (#1954): the string was DERIVED, so
               postgres.connectionString in the file is not consulted at all. */
            Assert.True(settings.Managed);
            var parsed = new NpgsqlConnectionStringBuilder(settings.ConnectionString);
            /* 127.0.0.1, not "localhost" — the viewer half of the managed-Host parity pair with the
               service's DarlingManagedPostgres.BuildConnectionString (darling-network-endpoints). */
            Assert.Equal("127.0.0.1", parsed.Host);
            Assert.Equal(5991, parsed.Port);
            Assert.Equal("admin", parsed.Username);
            Assert.Equal("admin-pw", parsed.Password);
            Assert.Equal("darling", parsed.Database);
            /* The bare table names resolve to the V8 collect/config schemas on every connection. */
            Assert.Equal("collect,config,public", parsed.SearchPath);
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void Parse_ManagedMode_ConnectAsViewer_DerivesFromTheViewerCredential()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "DPAPI requires Windows.");

        var root = Directory.CreateTempSubdirectory("darling-viewer-ro-");
        try
        {
            /* A locked-down deployment (connectAs = "viewer") reads the read-only viewer role's
               credential and connects as that role — the write surfaces then degrade gracefully. */
            var dataDirectory = Path.Combine(root.FullName, "pg");
            var viewerCredential = PerformanceMonitor.Darling.Service.DarlingManagedPostgres.ViewerCredentialPathFor(dataDirectory);
            File.WriteAllText(viewerCredential, PerformanceMonitor.Darling.Service.DarlingSecrets.Protect("viewer-pw"));

            var json = $$"""
                {
                  "postgres": {
                    "managed": true,
                    "port": 5991,
                    "connectAs": "viewer",
                    "dataDirectory": {{JsonSerializer.Serialize(dataDirectory)}}
                  }
                }
                """;

            var settings = ViewerSettings.Parse(json);
            var parsed = new NpgsqlConnectionStringBuilder(settings.ConnectionString);
            Assert.Equal("viewer", parsed.Username);
            Assert.Equal("viewer-pw", parsed.Password);
            Assert.Equal("collect,config,public", parsed.SearchPath);
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void Parse_ManagedMode_UnknownConnectAs_FallsBackToAdmin()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "DPAPI requires Windows.");

        var root = Directory.CreateTempSubdirectory("darling-viewer-unknown-");
        try
        {
            /* A typo'd connectAs degrades to the admin role (the DarlingConfig default), not a crash. */
            var dataDirectory = Path.Combine(root.FullName, "pg");
            var adminCredential = PerformanceMonitor.Darling.Service.DarlingManagedPostgres.AdminCredentialPathFor(dataDirectory);
            File.WriteAllText(adminCredential, PerformanceMonitor.Darling.Service.DarlingSecrets.Protect("admin-pw"));

            var json = $$"""
                {
                  "postgres": {
                    "managed": true,
                    "connectAs": "superadmin",
                    "dataDirectory": {{JsonSerializer.Serialize(dataDirectory)}}
                  }
                }
                """;

            var parsed = new NpgsqlConnectionStringBuilder(ViewerSettings.Parse(json).ConnectionString);
            Assert.Equal("admin", parsed.Username);
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void Parse_ManagedMode_MissingCredential_ThrowsAReadableFirstRunHint()
    {
        var missing = Path.Combine(Path.GetTempPath(), Path.GetRandomFileName(), "pg");
        var json = $$"""{ "postgres": { "managed": true, "dataDirectory": {{JsonSerializer.Serialize(missing)}} } }""";

        var ex = Assert.Throws<InvalidDataException>(() => ViewerSettings.Parse(json));
        Assert.Contains("service", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("Start the PerformanceMonitor Darling service once", ex.Message, StringComparison.Ordinal);
        /* #2197: even the first-run voice carries the one sentence for the operator who HAS already
           started it — this string is what the main window shows, so it cannot be a dead end either. */
        Assert.Contains("ALREADY started it", ex.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// #2197, the viewer half of the CLI's DarlingStoreBootstrapEvidence. This message is rendered by the
    /// main window, so it reaches the same operator with the same absence — and before this it gave the
    /// same first-run advice to a store whose bootstrap had already failed.
    /// </summary>
    [Fact]
    public void Parse_ManagedMode_MissingCredentialAfterAFailedBootstrap_PointsAtTheServiceLogInstead()
    {
        var root = Directory.CreateTempSubdirectory("darling-viewer-failedboot-");
        try
        {
            /* The #2185 shape: the service wrote the store's own credential immediately before initdb, and
               initdb died — so the admin role credential the viewer wants was never provisioned. */
            var dataDirectory = Path.Combine(root.FullName, "store", "pg");
            Directory.CreateDirectory(Path.Combine(root.FullName, "store"));
            var storeCredential = PerformanceMonitor.Darling.Service.DarlingManagedPostgres.CredentialPathFor(dataDirectory);
            File.WriteAllText(storeCredential, "not-a-real-credential");

            var json = $$"""{ "postgres": { "managed": true, "dataDirectory": {{JsonSerializer.Serialize(dataDirectory)}} } }""";
            var ex = Assert.Throws<InvalidDataException>(() => ViewerSettings.Parse(json));

            Assert.DoesNotContain("Start the PerformanceMonitor Darling service once", ex.Message, StringComparison.Ordinal);
            Assert.Contains("NOT a first run", ex.Message, StringComparison.Ordinal);
            Assert.Contains(storeCredential, ex.Message, StringComparison.Ordinal);
            Assert.Contains("darling-service_yyyyMMdd.log", ex.Message, StringComparison.Ordinal);
            Assert.Contains("Nothing in darling.json produces this", ex.Message, StringComparison.Ordinal);
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    /// <summary>
    /// The viewer does not reference the Service project, so the file names it probes for bootstrap evidence
    /// are DUPLICATED under the file's sliver rule — the same rule the DPAPI entropy and the role/credential
    /// names already live under. Pin them, or a rename on the service side silently turns the viewer's
    /// sharper branch off and nothing fails.
    /// </summary>
    [Fact]
    public void ManagedDerivation_BootstrapEvidenceFileNames_MatchTheServiceConstants()
    {
        var root = Directory.CreateTempSubdirectory("darling-viewer-sliver-");
        try
        {
            var dataDirectory = Path.Combine(root.FullName, "store", "pg");
            var storeFolder = Path.Combine(root.FullName, "store");
            Directory.CreateDirectory(storeFolder);

            /* Each service-side name, one at a time, must be the one the viewer's probe recognises. */
            foreach (var evidenceFile in new[]
                     {
                         PerformanceMonitor.Darling.Service.DarlingManagedPostgres.CredentialFileName,
                         PerformanceMonitor.Darling.Service.DarlingManagedPostgres.McpCredentialFileName,
                         PerformanceMonitor.Darling.Service.DarlingManagedPostgres.ServerLogFileName,
                     })
            {
                var path = Path.Combine(storeFolder, evidenceFile);
                File.WriteAllText(path, "x");

                var json = $$"""{ "postgres": { "managed": true, "dataDirectory": {{JsonSerializer.Serialize(dataDirectory)}} } }""";
                var ex = Assert.Throws<InvalidDataException>(() => ViewerSettings.Parse(json));
                Assert.Contains("NOT a first run", ex.Message, StringComparison.Ordinal);
                Assert.Contains(path, ex.Message, StringComparison.Ordinal);

                File.Delete(path);
            }
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void Parse_ReadsTheConnectionString_WithCommentsAndTrailingCommas()
    {
        var json = """
            {
              // the same file the service reads
              "Postgres": {
                "ConnectionString": "Host=localhost;Database=darling",
              },
              "servers": [ { "name": "SQL2022", "host": "SQL2022" } ],
            }
            """;

        var settings = ViewerSettings.Parse(json);

        Assert.Equal("Host=localhost;Database=darling", settings.ConnectionString);
        /* Bring-your-own: the string came out of the file verbatim, which is what the startup
           diagnostics report as postgres.managed = false (#1954). */
        Assert.False(settings.Managed);
    }

    [Fact]
    public void Parse_MissingConnectionString_Throws()
    {
        Assert.Throws<InvalidDataException>(() => ViewerSettings.Parse("{}"));
        Assert.Throws<InvalidDataException>(() => ViewerSettings.Parse("""{ "postgres": { "connectionString": "" } }"""));
    }

    [Fact]
    public void ResolveConfigPath_ExplicitPathWins()
    {
        Assert.Equal(@"C:\somewhere\darling.json", ViewerSettings.ResolveConfigPath(@"C:\somewhere\darling.json"));
    }

    /// <summary>
    /// The release-zip layout: viewer\ under the service root, darling.json beside the SERVICE
    /// exe. Beside-binary wins when present; the parent probe covers the shipped layout; when
    /// neither exists the beside-binary path comes back so the not-found hint names the
    /// viewer's own directory.
    /// </summary>
    [Fact]
    public void ResolveConfigPath_PackagedLayout_FallsBackToParentDirectory()
    {
        /* DARLING_CONFIG is resolution step 2 — ahead of BOTH probed locations — so a machine with it set
           (any developer pointing a viewer at a remote store) fails this test on the environment rather
           than on the code. Clear it for the duration and restore. The sibling explicit-path test needs no
           such guard: an explicit path is step 1 and outranks the variable. */
        var savedConfigEnvironment = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        Environment.SetEnvironmentVariable("DARLING_CONFIG", null);
        var root = Directory.CreateTempSubdirectory("darling-viewer-resolve-");
        try
        {
            var viewerDirectory = Path.Combine(root.FullName, "viewer");
            Directory.CreateDirectory(viewerDirectory);
            var missing = Path.Combine(viewerDirectory, "darling.json");

            /* Neither location has a config: report the viewer's own (missing) path. */
            Assert.Equal(missing, ViewerSettings.ResolveConfigPath(baseDirectory: viewerDirectory, installedServiceFolder: () => null));

            /* Only the service root has one — the shipped-zip case. */
            var atServiceRoot = Path.Combine(root.FullName, "darling.json");
            File.WriteAllText(atServiceRoot, "{}");
            Assert.Equal(atServiceRoot, ViewerSettings.ResolveConfigPath(baseDirectory: viewerDirectory, installedServiceFolder: () => null));

            /* Beside the viewer binary still wins over the parent when both exist. */
            File.WriteAllText(missing, "{}");
            Assert.Equal(missing, ViewerSettings.ResolveConfigPath(baseDirectory: viewerDirectory, installedServiceFolder: () => null));
        }
        finally
        {
            Environment.SetEnvironmentVariable("DARLING_CONFIG", savedConfigEnvironment);
            root.Delete(recursive: true);
        }
    }

    [Fact]
    public void TryLoad_MissingFile_ReturnsNull()
    {
        Assert.Null(ViewerSettings.TryLoad(Path.Combine(Path.GetTempPath(), Path.GetRandomFileName(), "darling.json")));
    }
}

/// <summary>Status colors: SUCCESS green, PERMISSIONS orange, ERROR red, anything else default.</summary>
public sealed class StatusToBrushConverterTests
{
    private static Color ColorFor(string? status)
    {
        var converter = new StatusToBrushConverter();
        var brush = Assert.IsType<SolidColorBrush>(converter.Convert(status, typeof(Brush), null, CultureInfo.InvariantCulture));
        return brush.Color;
    }

    [Fact]
    public void Convert_MapsTheThreeStatuses_ToDistinctColors_CaseInsensitively()
    {
        var success = ColorFor("SUCCESS");
        var permissions = ColorFor("PERMISSIONS");
        var error = ColorFor("ERROR");
        var other = ColorFor("SKIPPED");

        Assert.NotEqual(success, permissions);
        Assert.NotEqual(success, error);
        Assert.NotEqual(permissions, error);
        Assert.NotEqual(success, other);

        Assert.Equal(success, ColorFor("success"));
        Assert.Equal(error, ColorFor("Error"));
        Assert.Equal(other, ColorFor(null));
    }
}

/// <summary>
/// The viewer's read-only degradation (V8 security hardening): the authoritative capability probe
/// (has_table_privilege on a config table, resolved through search_path) and the friendly
/// read-only exception the write paths translate a Postgres 42501 into. The live admin-writes /
/// viewer-denied round-trip is in the gated <c>DarlingSecuritySplitLiveTests</c>.
/// </summary>
public sealed class ViewerReadOnlyTests
{
    [Fact]
    public void ReadOnlyProbeSql_TestsTheAlertDismissWrite()
    {
        /* has_table_privilege on config_alert_log UPDATE (the alert-dismiss write): true => writable
           (admin/owner), false => read-only viewer. The bare name resolves to config.config_alert_log via
           search_path. It probed config_mute_rules INSERT until #3450 granted the viewer ROLE exactly that
           privilege for the web dashboard's mute-rule endpoints — which would have offered a connectAs =
           "viewer" seat the dismiss buttons its writes still 42501 on — so the probe moved to a write the
           viewer role never holds, one the gated surfaces actually perform. */
        Assert.Equal("SELECT has_table_privilege('config_alert_log', 'UPDATE')", ViewerDataService.ReadOnlyProbeSql);
    }

    [Fact]
    public async System.Threading.Tasks.Task IsReadOnly_DefaultsFalse_BeforeProbing()
    {
        /* Defaults writable until DetectReadOnlyAsync runs (which fails safe to read-only). The
           constructor only creates the pooled data source; no connection is opened here. */
        await using var service = new ViewerDataService("Host=localhost;Port=1;Database=darling;Timeout=1");
        Assert.False(service.IsReadOnly);
    }

    [Fact]
    public void ViewerReadOnlyException_ExplainsHowToEnableWrites()
    {
        var ex = new ViewerReadOnlyException(new InvalidOperationException("42501"));

        Assert.Contains("read-only", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("connectAs", ex.Message, StringComparison.Ordinal);
        /* connectAs is ignored on a bring-your-own store, so that case is told where its login lives (#7077). */
        Assert.Contains("postgres.connectionString", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("mute rules", ex.Message, StringComparison.Ordinal);
        Assert.Equal("42501", ex.InnerException?.Message);
    }

    [Fact]
    public async System.Threading.Tasks.Task InvestigationInputRefusal_ShownWithoutTheParameterName()
    {
        /* The refusal is thrown before any connection is opened, so no store is needed. The window shows
           InputErrorText(ex), not ex.Message, which ends " (Parameter 'reason')" (#7077). */
        await using var service = new ViewerDataService("Host=localhost;Port=1;Database=darling;Timeout=1");
        var ex = await Assert.ThrowsAsync<ArgumentException>(
            () => service.CloseInvestigationRequestAsync(Guid.NewGuid(), "tester", ""));

        Assert.Contains("(Parameter 'reason')", ex.Message, StringComparison.Ordinal);
        var shown = ViewerDataService.InputErrorText(ex);
        Assert.DoesNotContain("Parameter", shown, StringComparison.Ordinal);
        Assert.StartsWith(ex.Message[..20], shown, StringComparison.Ordinal);
        Assert.Equal("plain failure", ViewerDataService.InputErrorText(new InvalidOperationException("plain failure")));
    }
}

/// <summary>
/// The connect-time schema-skew gate (finding B1): the viewer probes the store's effective version via
/// <c>information_schema</c> (the owner-only <c>darling_schema_version</c> table can't be read) and blocks a
/// store behind the version this build needs, instead of letting a control-plane write throw a raw 42703.
/// </summary>
public sealed class ViewerSchemaVersionGateTests
{
    /// <summary>
    /// The Collection Health tab reads the store's schema version once per session (#4767), not on every
    /// refresh. The version probe is one round trip of about 130 EXISTS arms, and the tab refreshes every 30
    /// seconds; the Query Store and trend reads already go through <c>_cachedStoreSchemaVersion</c>. There is
    /// no seam that counts probe round trips without a live store, so this pins the call shape: every call
    /// to <c>GetStoreSchemaVersionAsync</c> in the tab's read file is the cached-field form, which keeps
    /// reading again only while the result is null.
    /// </summary>
    [Fact]
    public void TheCollectionHealthTab_ReadsTheSchemaVersionThroughTheCachedField()
    {
        var path = Path.GetFullPath(Path.Combine(
            Path.GetDirectoryName(ThisFile())!, "..", "PerformanceMonitor.Darling.Viewer", "ViewerDataService.CollectionHealth.cs"));
        var code = CSharpSourceWalker.StripCommentsAndStrings(File.ReadAllText(path));

        var searchFrom = 0;
        var calls = 0;
        while (true)
        {
            var at = code.IndexOf("GetStoreSchemaVersionAsync(", searchFrom, StringComparison.Ordinal);
            if (at < 0)
            {
                break;
            }

            calls++;
            var before = code[Math.Max(0, at - 80)..at];
            Assert.EndsWith("_cachedStoreSchemaVersion ??= await ", before.TrimEnd() + " ", StringComparison.Ordinal);
            searchFrom = at + 1;
        }

        Assert.True(calls > 0, "the tab no longer reads the schema version; retire this pin with the read");
    }

    /// <summary>
    /// A build that reads the run-time column V160 added refuses a store without it at connect (#4938). The Collector Schedules
    /// read and save name that column, so a store below V160 would answer them with a raw "column does not exist" error. It never
    /// gets that far: the connect gate in <c>MainWindow</c> reads the probed version, and a store below the build's version
    /// stops the load with a message that says to update or restart the service, before any tab or editor loads. That is why
    /// the viewer's schedule read has no older-store fallback of its own, the way the CLI's read-back has one (the CLI works
    /// against a store older than its binary and the viewer does not). This pins the gate that stops on a store below the required
    /// version (the probe's sentinel and the map are pinned by <c>MigrationProbeLadderTests</c>). Relaxing the gate to
    /// open an older store fails this, and the read then needs the fallback.
    ///
    /// <para>The probe is the one thing that can fail open: a probe that throws returns no version and the gate does not block
    /// (a healthy store is never refused for a probe hiccup). That path is not covered here, and a store below V160 on it
    /// meets the write executors' skew translation.</para>
    /// </summary>
    [Fact]
    public void ABuildThatReadsTheRunTimeColumn_RefusesAStoreWithoutIt_AtConnect()
    {
        /* The schedule read and save never name the run time (the schedule Save deletes and re-inserts a scope's rows, so a column
           there would be cleared), and the run-time read and write name the table the V160 rung created. */
        Assert.DoesNotContain("run_at_minute", ViewerDataService.CollectorSchedulesSelectSql, StringComparison.Ordinal);
        Assert.DoesNotContain("run_at_minute", ViewerDataService.CollectorScheduleFleetUpsertSql, StringComparison.Ordinal);
        Assert.DoesNotContain("run_at_minute", ViewerDataService.CollectorScheduleServerUpsertSql, StringComparison.Ordinal);
        Assert.Contains("FROM config.config_collector_run_times", ViewerDataService.CollectorRunTimesSelectSql, StringComparison.Ordinal);
        Assert.Contains("INTO config.config_collector_run_times", ViewerDataService.CollectorRunTimeServerUpsertSql, StringComparison.Ordinal);

        /* The gate: a probed version below the required one shows the failure and returns, and it does so before the first tab
           loads from the store. */
        var main = CSharpSourceWalker.StripCommentsAndStrings(
            RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Viewer", "MainWindow.xaml.cs"));
        var gate = System.Text.RegularExpressions.Regex.Match(
            main,
            @"version < ViewerDataService\.RequiredStoreSchemaVersion\)\s*\{.*?ShowConnectionFailure\(.*?\);\s*return;\s*\}",
            System.Text.RegularExpressions.RegexOptions.Singleline);
        Assert.True(gate.Success, "MainWindow no longer refuses a store below the required version at connect");

        var firstTabLoad = main.IndexOf("AlertsHistoryContent.Initialize(", StringComparison.Ordinal);
        Assert.True(firstTabLoad > gate.Index, "the version gate must come before the first tab loads from the store");
    }

    private static string ThisFile([System.Runtime.CompilerServices.CallerFilePath] string path = "") => path;

    [Fact]
    public void StoreSchemaProbeSql_ProbesInformationSchema_ForTheV17ToV25Sentinels()
    {
        var sql = ViewerDataService.StoreSchemaProbeSql;

        /* Reads information_schema (visible to every role) — not the owner-only darling_schema_version. */
        Assert.Contains("information_schema.tables", sql, StringComparison.Ordinal);
        Assert.Contains("information_schema.columns", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("darling_schema_version", sql, StringComparison.Ordinal);

        /* The version sentinels: V17 config control plane, V18 delivery-override column, V19 marker,
           V20 tuning knobs, V21 default_trace_events, V22 idx_index_object_stats_latest. */
        Assert.Contains("config_monitored_servers", sql, StringComparison.Ordinal);
        Assert.Contains("alert_delivery_mode_override", sql, StringComparison.Ordinal);
        Assert.Contains("analysis_state", sql, StringComparison.Ordinal);
        Assert.Contains("config_alert_settings", sql, StringComparison.Ordinal);
        Assert.Contains("notify_connection_changes", sql, StringComparison.Ordinal);
        Assert.Contains("default_trace_events", sql, StringComparison.Ordinal);
        /* V22's sentinel is an INDEX — Postgres has no index listing in information_schema, so the probe reads
           the world-readable pg_indexes catalog for it. */
        Assert.Contains("pg_indexes", sql, StringComparison.Ordinal);
        Assert.Contains("idx_index_object_stats_latest", sql, StringComparison.Ordinal);

        /* V23's sentinel is collection_log-IS-a-hypertable OR no-timescaledb. It MUST stay plain-PostgreSQL-safe:
           it reads the core pg_inherits catalog for collection_log's chunk children (TimescaleDB 2.x links chunks
           to the hypertable root via inheritance; NOT timescaledb_information.hypertables, which does not exist
           without the extension and would make the whole probe throw on plain PG — and NOT the ts_insert_blocker
           trigger, which TimescaleDB 2.x no longer creates), OR'd with a pg_extension check so a plain-PG store at
           V23 (an object-invisible no-op there) isn't gated. */
        Assert.Contains("pg_inherits", sql, StringComparison.Ordinal);
        Assert.Contains("inhparent", sql, StringComparison.Ordinal);
        Assert.Contains("collection_log", sql, StringComparison.Ordinal);
        Assert.Contains("pg_extension", sql, StringComparison.Ordinal);
        Assert.Contains("timescaledb", sql, StringComparison.Ordinal);
        /* Never the extension-only view — that would throw on plain PG and take the whole probe (and gate) down. */
        Assert.DoesNotContain("timescaledb_information", sql, StringComparison.Ordinal);

        /* V24/V25 (#1433): job_history + agent_status table-existence sentinels (engine-agnostic). */
        Assert.Contains("job_history", sql, StringComparison.Ordinal);
        Assert.Contains("agent_status", sql, StringComparison.Ordinal);

        /* V26 (#1506): the generic webhook's generic_url column on config_notification. */
        Assert.Contains("generic_url", sql, StringComparison.Ordinal);

        /* V27 (#1535): the Azure per-database watermark key on deadlocks. */
        Assert.Contains("database_name", sql, StringComparison.Ordinal);
        Assert.Contains("deadlocks", sql, StringComparison.Ordinal);

        /* V30 (#1562) web dashboard toggle + V31 (#1563) custom_views — the two newest sentinels. */
        Assert.Contains("web_enabled", sql, StringComparison.Ordinal);
        Assert.Contains("custom_views", sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, 32)]  // fully migrated V32 (config.server_tags, fleet tags)
    [InlineData(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, false, 31)]  // V31: config.custom_views present, server_tags not yet (#1563)
    [InlineData(true, true, true, true, true, true, true, true, true, true, true, true, true, true, false, false, 30)]  // V30: config_service web_enabled present, custom_views not yet (#1562)
    [InlineData(true, true, true, true, true, true, true, true, true, true, true, true, true, false, false, false, 29)]  // V29: long_query_completions present, web config not yet (#1496)
    [InlineData(true, true, true, true, true, true, true, true, true, true, true, true, false, false, false, false, 28)]  // V28: query_store_stats replica_role present, long_query_completions not yet (#1546)
    [InlineData(true, true, true, true, true, true, true, true, true, true, true, false, false, false, false, false, 27)] // V27: deadlocks database_name present, replica_role not yet (#1535)
    [InlineData(true, true, true, true, true, true, true, true, true, true, false, false, false, false, false, false, 26)] // V26: generic webhook present, deadlocks column not yet
    [InlineData(true, true, true, true, true, true, true, true, true, false, false, false, false, false, false, false, 25)] // V25: agent_status present, generic webhook not yet
    [InlineData(true, true, true, true, true, true, true, true, false, false, false, false, false, false, false, false, 24)] // V24: job_history present, agent_status not yet
    [InlineData(true, true, true, true, true, true, true, false, false, false, false, false, false, false, false, false, 23)]    // V23 (collection_log hypertable, or plain-PG at V23)
    [InlineData(true, true, true, true, true, true, false, false, false, false, false, false, false, false, false, false, 22)]   // Timescale store still at V22 (index present, collection_log not yet a hypertable)
    [InlineData(true, true, true, true, true, false, false, false, false, false, false, false, false, false, false, false, 21)]  // pre-V22: has default_trace_events, no V22 index
    [InlineData(true, true, true, true, false, false, false, false, false, false, false, false, false, false, false, false, 20)] // pre-V21: no default_trace_events
    [InlineData(true, true, true, false, false, false, false, false, false, false, false, false, false, false, false, false, 19)]// pre-V20: no alert-tuning knobs
    [InlineData(true, true, false, false, false, false, false, false, false, false, false, false, false, false, false, false, 18)]// pre-V19: no analysis_state
    [InlineData(true, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, 17)]// pre-V18: no delivery-override column
    [InlineData(false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, false, 16)]// pre-V17: no config control plane at all
    public void MapProbedSchemaVersion_TakesTheHighestSatisfiedSentinel(
        bool hasConfigControlPlane, bool hasAlertDeliveryOverride, bool hasAnalysisState, bool hasAlertTuningKnobs, bool hasDefaultTraceEvents, bool hasIndexObjectStatsLatestIndex, bool hasCollectionLogHypertableOrPlainPg, bool hasJobHistory, bool hasAgentStatus, bool hasGenericWebhook, bool hasDeadlocksDatabaseName, bool hasQueryStoreReplicaRole, bool hasLongQueryCompletions, bool hasWebDashboardConfig, bool hasCustomViews, bool hasServerTags, int expected)
    {
        Assert.Equal(expected, ViewerDataService.MapProbedSchemaVersion(
            hasConfigControlPlane, hasAlertDeliveryOverride, hasAnalysisState, hasAlertTuningKnobs, hasDefaultTraceEvents, hasIndexObjectStatsLatestIndex, hasCollectionLogHypertableOrPlainPg, hasJobHistory, hasAgentStatus, hasGenericWebhook, hasDeadlocksDatabaseName, hasQueryStoreReplicaRole, hasLongQueryCompletions, hasWebDashboardConfig, hasCustomViews, hasServerTags));
    }

    /// <summary>An upgraded store mid-state: fleet tags present (V32) but the #1659 knobs not yet — the
    /// probe reports 32, not 33, so the gate correctly blocks a V33 viewer until the service migrates.</summary>
    [Fact]
    public void MapProbedSchemaVersion_V33KnobsAbsent_CapsAt32() =>
        Assert.Equal(32, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>The next rung: the #1659 knobs present (V33) but neither #991 sentinel yet — the probe reports
    /// 33, so the gate blocks a V34/V35 viewer until the service migrates.</summary>
    [Fact]
    public void MapProbedSchemaVersion_AgSentinelsAbsent_CapsAt33() =>
        Assert.Equal(33, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>The rung that only exists because #991 shipped as two stacked migrations: the AG collector
    /// TABLES are present (V34) but the AG ALERT knobs are not (V35). The probe must report 34, not 35 — a
    /// store that took the collector migration and not the alert one is genuinely mid-upgrade, and reporting
    /// 35 would let a V35 viewer open against a store whose config_alert_settings has no notify_ag_health.</summary>
    [Fact]
    public void MapProbedSchemaVersion_AgCollectorsPresentButAlertKnobsAbsent_CapsAt34() =>
        Assert.Equal(34, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>The #1767 rung: every sentinel through V37 present but query_plan_dim absent — the probe must
    /// report 37, so the gate blocks a V38 viewer until the service migrates. Gating this matters more than
    /// most: at V38 the collectors stop writing query_text/query_plan_xml inline, so a viewer that opened
    /// against a store it thought was current would read NULL for every new row's text and plan and show
    /// nothing, with no error to explain it.</summary>
    [Fact]
    public void MapProbedSchemaVersion_PayloadDimensionsAbsent_CapsAt37() =>
        Assert.Equal(37, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>The #1839 rung: every sentinel through V39 present but blocking_wait_seconds_threshold absent —
    /// the probe must report 39, so the gate blocks a V40 viewer until the service migrates. Gating matters
    /// here because the viewer's Settings window names that column in both its alert-settings SELECT and its
    /// upsert: against a V39 store the read would fail outright with 42703 rather than degrade.</summary>
    [Fact]
    public void MapProbedSchemaVersion_BlockingWaitThresholdAbsent_CapsAt39() =>
        Assert.Equal(39, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    [Fact]
    public void MapProbedSchemaVersion_V23CompositeIsGatedBehindV22_NotAStandaloneTopArm()
    {
        /* A plain-PG store BELOW V22 has the no-extension arm TRUE (so hasCollectionLogHypertableOrPlainPg=true)
           but must NOT be reported as 23 — the composite only counts once the engine-agnostic V22 index is
           present. Here: pre-V22 (no index) with the composite true still maps to 21 (its real V21 sentinel),
           proving the composite is gated behind V22 rather than treated as a newest-first arm. */
        Assert.Equal(21, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, false, true, false, false, false, false, false, false, false, false, false));
    }

    /// <summary>The #1962 rung: every sentinel through V43 present but collector_state absent — the probe
    /// must report 43, so a V43 store is correctly seen as one migration behind. This rung is unusual in
    /// that the viewer never reads collector_state (service-only state, no view, no viewer query), so
    /// nothing here is about a failing read: it exists so a FULLY-migrated store maps to 44 instead of
    /// capping at 43, which is what would make the connect-time gate refuse every healthy store.</summary>
    [Fact]
    public void MapProbedSchemaVersion_CollectorStateAbsent_CapsAt43() =>
        Assert.Equal(43, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>V46 (#1952) rung: plan_correction absent means the store stops at the V44 rung. Unlike the
    /// V44 arm above, the viewer DOES read this table (the Plan Corrections and Automatic Tuning grids), so a
    /// store below V46 genuinely cannot serve those reads — the cap is a real gate here, not only a
    /// don't-under-report guard. Note the permanent V45 gap: 45 is not a rung and never will be (#1951 was
    /// renumbered to 47), so no store can carry one.</summary>
    [Fact]
    public void MapProbedSchemaVersion_PlanCorrectionAbsent_CapsAt44() =>
        Assert.Equal(44, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>V47 (#1951) rung: pvs_stats absent means the store stops at the V46 rung. The viewer READS
    /// this table (the FinOps Version Store grid names it), so a store below V47 would fail 42P01 rather
    /// than degrade — the cap is a real gate here too.</summary>
    [Fact]
    public void MapProbedSchemaVersion_PvsStatsAbsent_CapsAt46() =>
        Assert.Equal(46, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>V48 (#1984) rung: every sentinel through V47 present but pvs_enabled absent — the probe
    /// must report 47, so the gate blocks a V48 viewer until the service migrates. Gating matters for the
    /// same reason as the V40 rung: the Settings window names all three PVS-pressure columns in its
    /// alert-settings SELECT and upsert, so against a V47 store the read would fail outright with 42703
    /// rather than degrade.</summary>
    [Fact]
    public void MapProbedSchemaVersion_PvsPressureKnobsAbsent_CapsAt47() =>
        Assert.Equal(47, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>V50 (#2008 2a) rung: every sentinel through V49 present but the server_tags.colour column
    /// absent — the probe must report 49, so a store one migration behind maps to 49 not 50. The viewer names
    /// the colour column in its tag SELECT, so the cap is a real gate: a V49 store would fail 42703.</summary>
    [Fact]
    public void MapProbedSchemaVersion_ServerTagColourAbsent_CapsAt49() =>
        Assert.Equal(49, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    /// <summary>V53 (#2068) rung: every sentinel through V52 present but collect.store_metrics absent — the
    /// probe must report 52, so a store one migration behind maps to 52 not 53. Like the V44 rung the viewer
    /// never reads this table (the service's own hourly capacity series, surfaced over MCP/REST), so the arm
    /// is the don't-under-report guard, not a failing-read gate.</summary>
    [Fact]
    public void MapProbedSchemaVersion_StoreMetricsAbsent_CapsAt52() =>
        Assert.Equal(52, ViewerDataService.MapProbedSchemaVersion(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true));

    [Fact]
    public void RequiredStoreSchemaVersion_TracksTheBuildSchemaVersion_AndTheProbeCoversIt()
    {
        /* The gate compares against the build's known schema version. */
        Assert.Equal(StorageVersion.SchemaVersion, ViewerDataService.RequiredStoreSchemaVersion);

        /* Pin: a fully-migrated store (all sentinels present) must map to exactly the required version. If a
           future migration bumps StorageVersion, this fails until a matching sentinel + map arm is added —
           the guard against the probe silently under-reporting a newer store as skewed, which would make
           the connect-time gate refuse to open the viewer against a perfectly healthy store.

           Built by REFLECTION so the call's arity tracks the signature: the literal-true form silently
           defaults every newly added sentinel parameter to false, maps one version low, and fails this test
           on every probe extension — it broke on the V61 bump and again on the V61+V62 merge. All-true IS
           the contract here (a fully-migrated store has every sentinel), so the arity is the only thing the
           literals ever expressed. */
        var map = typeof(ViewerDataService).GetMethod(
            nameof(ViewerDataService.MapProbedSchemaVersion),
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!;
        var allTrue = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        Assert.Equal(ViewerDataService.RequiredStoreSchemaVersion, (int)map.Invoke(null, allTrue)!);

        /* #11516: the V361 sentinel (collect.plan_content and the stamp table's content_day) is the last parameter, so a store that has every sentinel but that one is a V360 store and maps to
           360, not 361. Every sentinel below shifts one more place from the end. */
        var allButV361 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV361[^1] = false;
        Assert.Equal("hasRoutedPlanContent", map.GetParameters()[^1].Name);
        Assert.Equal(360, (int)map.Invoke(null, allButV361)!);

        /* #11516: a store that has V361's mark but lacks V360's is not past V360, so it maps by the arms below: with every other mark present, to V359. */
        var v361WithoutV360 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v361WithoutV360[^2] = false;
        Assert.Equal("hasPlanRegressionDailyPartitioned", map.GetParameters()[^2].Name);
        Assert.Equal(359, (int)map.Invoke(null, v361WithoutV360)!);

        /* #11220: the V360 sentinel (collect.plan_regression_daily is a partitioned table) is second from the end now that V361's follows it, so a store that has every sentinel but that one is a V359 store and maps to
           359, not 360 (and not 361: the V361 arm needs V360's mark). Every sentinel below shifts one more place from the end. */
        var allButV360 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV360[^2] = false;
        Assert.Equal("hasPlanRegressionDailyPartitioned", map.GetParameters()[^2].Name);
        Assert.Equal(359, (int)map.Invoke(null, allButV360)!);

        /* #11220: the V360 arm needs V359's mark too, so a store that is partitioned but has no stored per-day collection log counts table maps to 358. */
        var v360WithoutV359 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v360WithoutV359[^3] = false;
        Assert.Equal("hasCollectionLogDaily", map.GetParameters()[^3].Name);
        Assert.Equal(358, (int)map.Invoke(null, v360WithoutV359)!);

        /* #11247: the V359 sentinel (the stored per-day collection log counts table) is second from the end now that V360's follows it, so a store that has every sentinel but that one is a V358 store and maps to
           358, not 359. Every sentinel below shifts one more place from the end. */
        var allButV359 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV359[^3] = false;
        Assert.Equal("hasCollectionLogDaily", map.GetParameters()[^3].Name);
        Assert.Equal(358, (int)map.Invoke(null, allButV359)!);

        /* #11247: the V359 arm needs V358's mark too, so a store that has the table but not the io daily count table maps to 357. */
        var v359WithoutV358 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v359WithoutV358[^4] = false;
        Assert.Equal("hasQueryStatsIoDailyCount", map.GetParameters()[^4].Name);
        Assert.Equal(357, (int)map.Invoke(null, v359WithoutV358)!);

        /* #11247: the V358 sentinel (the stored per-day count table) is second from the end now that V359's follows it, so a store that has every sentinel but that one is a V357 store and maps to
           357, not 358. Every sentinel below shifts one more place from the end. */
        var allButV358 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV358[^4] = false;
        Assert.Equal("hasQueryStatsIoDailyCount", map.GetParameters()[^4].Name);
        Assert.Equal(357, (int)map.Invoke(null, allButV358)!);

        /* #11247: the V358 arm needs V357's mark too, so a store that has the table but not the pick rollup maps to 356. */
        var v358WithoutV357 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v358WithoutV357[^5] = false;
        Assert.Equal("hasPickHourlyRollup", map.GetParameters()[^5].Name);
        Assert.Equal(356, (int)map.Invoke(null, v358WithoutV357)!);

        /* #11213: the V357 sentinel (the pick hourly rollup) is second from the end now that V358's follows it, so a store that has every sentinel but that one is a V356 store and maps to
           356, not 357. Every sentinel below shifts one more place from the end. */
        var allButV357 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV357[^5] = false;
        Assert.Equal("hasPickHourlyRollup", map.GetParameters()[^5].Name);
        Assert.Equal(356, (int)map.Invoke(null, allButV357)!);

        /* #11213: the V357 arm needs V356's mark too, so a store that has the rollup but not the plan fetch's columns maps to 355. */
        var v357WithoutV356 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v357WithoutV356[^6] = false;
        Assert.Equal("hasPlanFetchPending", map.GetParameters()[^6].Name);
        Assert.Equal(355, (int)map.Invoke(null, v357WithoutV356)!);


        /* #11334: the V356 sentinel (the plan fetch's pending columns on collection_log) is the last parameter, so a store that has every sentinel but that one is a V355 store and maps to
           355, not 356. Every sentinel below shifts one more place from the end. */
        var allButV356 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV356[^6] = false;
        Assert.Equal("hasPlanFetchPending", map.GetParameters()[^6].Name);
        Assert.Equal(355, (int)map.Invoke(null, allButV356)!);

        /* #11334: the V356 arm needs V355's mark too, so a store that has the columns but not the covering index maps to 354. */
        var v356WithoutV355 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v356WithoutV355[^7] = false;
        Assert.Equal("hasQueryStatsCollectionCoveringIndex", map.GetParameters()[^7].Name);
        Assert.Equal(354, (int)map.Invoke(null, v356WithoutV355)!);

        /* #11275: the V355 sentinel (the per-collection summary's key index with its INCLUDE columns) is the last parameter, so a store that has every sentinel but that one is a V354 store and
           maps to 354, not 355. Every sentinel below shifts one more place from the end. */
        var allButV355 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV355[^7] = false;
        Assert.Equal("hasQueryStatsCollectionCoveringIndex", map.GetParameters()[^7].Name);
        Assert.Equal(354, (int)map.Invoke(null, allButV355)!);

        /* #11275: the V355 arm needs V354's mark too, so a store that has the covering index but not the grant rollup maps to 353. */
        var v355WithoutV354 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v355WithoutV354[^8] = false;
        Assert.Equal("hasGrantHourlyRollup", map.GetParameters()[^8].Name);
        Assert.Equal(353, (int)map.Invoke(null, v355WithoutV354)!);

        /* #11213: the V354 sentinel (the grant-only hourly rollup) is the second parameter from the end now that V355's follows it, so a store that has every sentinel but that one is a V353 store and maps to 353, not 354.
           Every sentinel below shifts one more place from the end. */
        var allButV354 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV354[^8] = false;
        Assert.Equal("hasGrantHourlyRollup", map.GetParameters()[^8].Name);
        Assert.Equal(353, (int)map.Invoke(null, allButV354)!);

        /* #11213: the V354 arm needs V353's mark too, so a store that has the rollup but not the io rollups' covering indexes maps to 352. */
        var v354WithoutV353 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v354WithoutV353[^9] = false;
        Assert.Equal("hasIoHashBucketCoveringIndexes", map.GetParameters()[^9].Name);
        Assert.Equal(352, (int)map.Invoke(null, v354WithoutV353)!);

        /* #11206: the V353 sentinel (the io rollups' plan_risk covering indexes) is the second parameter from the end now that V354's follows it, so a store that has every sentinel but that one is a
           V352 store and maps to 352, not 353. Every sentinel below shifts one more place from the end. */
        var allButV353 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV353[^9] = false;
        Assert.Equal("hasIoHashBucketCoveringIndexes", map.GetParameters()[^9].Name);
        Assert.Equal(352, (int)map.Invoke(null, allButV353)!);

        /* #11206: the V353 arm needs V352's mark too, so a store that has the indexes but not the alert settings column maps to 351. */
        var v353WithoutV352 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v353WithoutV352[^10] = false;
        Assert.Equal("hasLongRunningJobMaxMinutes", map.GetParameters()[^10].Name);
        Assert.Equal(351, (int)map.Invoke(null, v353WithoutV352)!);

        /* #10165: the V352 sentinel (the alert settings' long_running_job_max_minutes column) is the second parameter from the end now that V353's follows it, so a store that has every
           sentinel but that one is a V351 store and maps to 351, not 352. Every sentinel below shifts one more place from the end. */
        var allButV352 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV352[^10] = false;
        Assert.Equal("hasLongRunningJobMaxMinutes", map.GetParameters()[^10].Name);
        Assert.Equal(351, (int)map.Invoke(null, allButV352)!);

        /* #10165: the V352 arm needs V351's mark too, so a store that has the new column but not the slicer's per-hour rollup maps to 350. */
        var v352WithoutV351 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v352WithoutV351[^11] = false;
        Assert.Equal("hasQueryStoreSlicerHourRollup", map.GetParameters()[^11].Name);
        Assert.Equal(350, (int)map.Invoke(null, v352WithoutV351)!);

        /* #11061: the V351 sentinel (the slicer's per-hour rollup table and the built table's stamp column) is the second parameter from the end now that V352's follows it, so a store that
           has every sentinel but that one is a V350 store and maps to 350, not 351. Every sentinel below shifts one more place from the end. */
        var allButV351 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV351[^11] = false;
        Assert.Equal("hasQueryStoreSlicerHourRollup", map.GetParameters()[^11].Name);
        Assert.Equal(350, (int)map.Invoke(null, allButV351)!);

        /* #11061: the V351 arm needs V350's mark too, so a store that has the per-hour rollup but not the query_snapshots command column maps to 349. */
        var v351WithoutV350 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v351WithoutV350[^12] = false;
        Assert.Equal("hasQuerySnapshotCommand", map.GetParameters()[^12].Name);
        Assert.Equal(349, (int)map.Invoke(null, v351WithoutV350)!);

        /* #10165: the V350 sentinel (the query_snapshots command column) is the second parameter from the end now that V351's follows it, so a store
           that has every sentinel but that one is a V349 store and maps to 349, not 350. */
        var allButV350 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV350[^12] = false;
        Assert.Equal("hasQuerySnapshotCommand", map.GetParameters()[^12].Name);
        Assert.Equal(349, (int)map.Invoke(null, allButV350)!);

        /* #11042: the V349 sentinel (the resource_governor_stats request_max_memory_grant_percent column) is the third parameter from the end now that
           V350's and V351's follow it, so a store that has every sentinel but that one is a V348 store and maps to 348, not 349. */
        var allButV349 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV349[^13] = false;
        Assert.Equal("hasResourceGovernorGrantPercent", map.GetParameters()[^13].Name);
        Assert.Equal(348, (int)map.Invoke(null, allButV349)!);

        /* #11042: the V349 arm needs V348's mark too, so a store that has the grant percent column but not the spills index maps to 347. */
        var v349WithoutV348 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v349WithoutV348[^14] = false;
        Assert.Equal("hasQueryStatsSpillsIndex", map.GetParameters()[^14].Name);
        Assert.Equal(347, (int)map.Invoke(null, v349WithoutV348)!);

        /* #11050: the V348 sentinel (the query_stats spills index) is the second parameter from the end now that #11042 added V349's after it, so a
           store that has every sentinel but that one is a V347 store and maps to 347, not 348. */
        var allButV348 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV348[^14] = false;
        Assert.Equal("hasQueryStatsSpillsIndex", map.GetParameters()[^14].Name);
        Assert.Equal(347, (int)map.Invoke(null, allButV348)!);

        /* #11050: the V348 arm needs V347's mark too, so a store that has the spills index but not the database guid columns maps to 346. */
        var v348WithoutV347 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v348WithoutV347[^15] = false;
        Assert.Equal("hasDatabaseGuidFacts", map.GetParameters()[^15].Name);
        Assert.Equal(346, (int)map.Invoke(null, v348WithoutV347)!);

        /* #10935: the V347 sentinel (the database_size_stats database guid column) is the second parameter from the end now that #11050 added V348's
           after it, so a store that has every sentinel but that one is a V346 store and maps to 346, not 347. */
        var allButV347 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV347[^15] = false;
        Assert.Equal("hasDatabaseGuidFacts", map.GetParameters()[^15].Name);
        Assert.Equal(346, (int)map.Invoke(null, allButV347)!);

        /* #10935: the V347 arm needs V346's mark too, so a store that has the guid columns but not the PerfCast applied changes table maps to 345. */
        var v347WithoutV346 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v347WithoutV346[^16] = false;
        Assert.Equal("hasPerfCastAppliedChanges", map.GetParameters()[^16].Name);
        Assert.Equal(345, (int)map.Invoke(null, v347WithoutV346)!);

        /* #10536: the V346 sentinel (the PerfCast applied changes table) is the second parameter from the end now that #10935 added V347's after it, so a store that has every sentinel but that one is a
           V345 store and maps to 345, not 346. Every sentinel below shifts one more place from the end. */
        var allButV346 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV346[^16] = false;
        Assert.Equal("hasPerfCastAppliedChanges", map.GetParameters()[^16].Name);
        Assert.Equal(345, (int)map.Invoke(null, allButV346)!);

        /* #10536: the V346 arm needs V345's mark too, so a store that has the applied changes table but not the ledger's top_start_built_seq column maps to 344. */
        var v346WithoutV345 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v346WithoutV345[^17] = false;
        Assert.Equal("hasQueryStoreTopStartHour", map.GetParameters()[^17].Name);
        Assert.Equal(344, (int)map.Invoke(null, v346WithoutV345)!);

        /* #10929: the V345 sentinel (the ledger's top_start_built_seq column) is the third parameter from the end now that #10536 and #10935 added V346's and V347's after it, so a store that has every sentinel but that one is a
           V344 store and maps to 344, not 345. Every sentinel below shifts one more place from the end. */
        var allButV345 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV345[^17] = false;
        Assert.Equal("hasQueryStoreTopStartHour", map.GetParameters()[^17].Name);
        Assert.Equal(344, (int)map.Invoke(null, allButV345)!);

        /* #10929: the V345 arm needs V344's mark too, so a store that has the new column but not the Resource Governor table maps to 343. */
        var v345WithoutV344 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v345WithoutV344[^18] = false;
        Assert.Equal("hasResourceGovernorStats", map.GetParameters()[^18].Name);
        Assert.Equal(343, (int)map.Invoke(null, v345WithoutV344)!);

        /* #10539: the V344 sentinel (the resource_governor_stats table) is the fourth parameter from the end, so a store that has every sentinel but that one is a
           V343 store and maps to 343, not 344. Every sentinel below shifts one more place from the end. */
        var allButV344 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV344[^18] = false;
        Assert.Equal("hasResourceGovernorStats", map.GetParameters()[^18].Name);
        Assert.Equal(343, (int)map.Invoke(null, allButV344)!);

        /* #10539: the V344 arm needs V343's mark too, so a store that has the table but not the size columns maps to 342. */
        var v344WithoutV343 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v344WithoutV343[^19] = false;
        Assert.Equal("hasDatabaseSizeStatsObjective", map.GetParameters()[^19].Name);
        Assert.Equal(342, (int)map.Invoke(null, v344WithoutV343)!);

        /* #10597: the V343 arm needs V342's mark too, so a store that has the size columns but not the Wait Pile-up column maps to 341. */
        var v343WithoutV342 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v343WithoutV342[^18] = false;
        v343WithoutV342[^20] = false;
        Assert.Equal("hasWaitPileupAlertSettings", map.GetParameters()[^20].Name);
        Assert.Equal(341, (int)map.Invoke(null, v343WithoutV342)!);

        /* #10153: the V342 sentinel (the Wait Pile-up switch column on the alert settings), so a store that has every sentinel but that one and the two
           above it is a V341 store and maps to 341, not 342. Every sentinel below shifts one more place from the end. */
        var allButV342 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV342[^18] = false;
        allButV342[^19] = false;
        allButV342[^20] = false;
        Assert.Equal("hasWaitPileupAlertSettings", map.GetParameters()[^20].Name);
        Assert.Equal(341, (int)map.Invoke(null, allButV342)!);

        /* #10153: the V342 arm needs V341's mark too, so a store that has the Wait Pile-up column but not the server_properties columns maps to 340. */
        var v342WithoutV341 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v342WithoutV341[^21] = false;
        Assert.Equal("hasServerPropertiesHostFacts", map.GetParameters()[^21].Name);
        Assert.Equal(340, (int)map.Invoke(null, v342WithoutV341)!);

        /* #10573: the V341 sentinel (the server_properties database_name column) is the second parameter from the end now that #10153 added V342's after it,
           so a store that has every sentinel but that one is a V340 store and maps to 340, not 341. Every sentinel below shifts one more place from the end. */
        var allButV341 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV341[^21] = false;
        Assert.Equal("hasServerPropertiesHostFacts", map.GetParameters()[^21].Name);
        Assert.Equal(340, (int)map.Invoke(null, allButV341)!);

        /* #10573: the V341 arm needs V340's mark too, so a store that has the two columns but not the projection checks table maps to 339. */
        var v341WithoutV340 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v341WithoutV340[^22] = false;
        Assert.Equal("hasPerfCastProjectionChecks", map.GetParameters()[^22].Name);
        Assert.Equal(339, (int)map.Invoke(null, v341WithoutV340)!);

        /* #10531: the V340 sentinel (the PerfCast projection checks table) is the third parameter from the end now that #10573 and #10153 added V341's and V342's after it,
           so a store that has every sentinel but that one is a V339 store and maps to 339, not 340 (the V341 arm needs it too). Every sentinel below
           shifts one more place from the end. */
        var allButV340 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV340[^22] = false;
        Assert.Equal("hasPerfCastProjectionChecks", map.GetParameters()[^22].Name);
        Assert.Equal(339, (int)map.Invoke(null, allButV340)!);

        /* #10531: the V340 arm needs V339's mark too, so a store that has the checks table but not the maintenance job tags table maps to 338. */
        var v340WithoutV339 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v340WithoutV339[^23] = false;
        Assert.Equal("hasPerfCastMaintenanceJobs", map.GetParameters()[^23].Name);
        Assert.Equal(338, (int)map.Invoke(null, v340WithoutV339)!);

        /* #10527: the V339 sentinel (the PerfCast maintenance job tags table) is the second parameter from the end now that #10531 added V340's after it, so a store that has every sentinel but that one is a
           V338 store and maps to 338, not 339. Every sentinel below shifts one more place from the end. */
        var allButV339 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV339[^23] = false;
        Assert.Equal("hasPerfCastMaintenanceJobs", map.GetParameters()[^23].Name);
        Assert.Equal(338, (int)map.Invoke(null, allButV339)!);

        /* #10527: the V339 arm needs V338's mark too, so a store that has the maintenance job tags table but not the saved projections table maps to 337. */
        var v339WithoutV338 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v339WithoutV338[^24] = false;
        Assert.Equal("hasPerfCastSavedProjections", map.GetParameters()[^24].Name);
        Assert.Equal(337, (int)map.Invoke(null, v339WithoutV338)!);

        /* #10531: the V338 sentinel (the saved PerfCast projections table) is the second parameter from the end now that #10527 added V339's after it, so
           a store that has every sentinel but that one is a V337 store and maps to 337, not 338 (the V339 arm needs it too). Every sentinel below shifts one
           more place from the end. */
        var allButV338 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV338[^24] = false;
        Assert.Equal("hasPerfCastSavedProjections", map.GetParameters()[^24].Name);
        Assert.Equal(337, (int)map.Invoke(null, allButV338)!);

        /* #10531: the V338 arm needs V337's mark too, so a store that has the saved projections table but not the CPU rollups maps to 336. */
        var v338WithoutV337 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v338WithoutV337[^25] = false;
        Assert.Equal("hasCpuHourlyRollup", map.GetParameters()[^25].Name);
        Assert.Equal(336, (int)map.Invoke(null, v338WithoutV337)!);

        /* #10530: the V337 sentinel (the two hourly CPU rollups) is the second parameter from the end now that #10531 added V338's after it, so a store
           that has every sentinel but that one is a V336 store and maps to 336, not 337 (the V338 arm needs it too). */
        var allButV337 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV337[^25] = false;
        Assert.Equal("hasCpuHourlyRollup", map.GetParameters()[^25].Name);
        Assert.Equal(336, (int)map.Invoke(null, allButV337)!);

        /* #10530: the V337 arm needs V336's mark too, so a store that has the CPU rollups but not the exclusions table maps to 335. */
        var v337WithoutV336 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v337WithoutV336[^26] = false;
        Assert.Equal("hasIdentityCapacityExclusions", map.GetParameters()[^26].Name);
        Assert.Equal(335, (int)map.Invoke(null, v337WithoutV336)!);

        /* #10154: the V336 sentinel (the Identity Capacity exclusions table) is the second parameter from the end now that #10530 added V337's after it,
           so a store that has every sentinel but that one is a V335 store and maps to 335 (the V337 arm needs it too). Each sentinel below shifts one more place. */
        var allButV336 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV336[^26] = false;
        Assert.Equal("hasIdentityCapacityExclusions", map.GetParameters()[^26].Name);
        Assert.Equal(335, (int)map.Invoke(null, allButV336)!);

        /* #10154: the V336 arm needs V335's mark too, so a store that has the exclusions table but not the locator's state table maps to 334. */
        var v336WithoutV335 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v336WithoutV335[^27] = false;
        Assert.Equal("hasProcedurePlanLocator", map.GetParameters()[^27].Name);
        Assert.Equal(334, (int)map.Invoke(null, v336WithoutV335)!);

        /* #10442: the V335 sentinel (the procedure plan locator's state table) is the second parameter from the end now that #10154 added V336's after it,
           so a store that has every sentinel but that one is a V334 store and maps to 334 (the V336 arm needs it too). Each sentinel below shifts one more place. */
        var allButV335 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV335[^27] = false;
        Assert.Equal("hasProcedurePlanLocator", map.GetParameters()[^27].Name);
        Assert.Equal(334, (int)map.Invoke(null, allButV335)!);

        /* #10442: the V335 arm needs V334's mark too, so a store that has the locator's state table but not the Overview baseline table maps to 333. */
        var v335WithoutV334 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v335WithoutV334[^28] = false;
        Assert.Equal("hasOverviewBaselineEntries", map.GetParameters()[^28].Name);
        Assert.Equal(333, (int)map.Invoke(null, v335WithoutV334)!);

        /* #10435: the V334 sentinel (the Overview baseline table) is the last parameter, so a store that has every sentinel but that one is a V333 store
           and maps to 333, not 334. Each sentinel below shifts one place from the end. */
        var allButV334 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV334[^28] = false;
        Assert.Equal("hasOverviewBaselineEntries", map.GetParameters()[^28].Name);
        Assert.Equal(333, (int)map.Invoke(null, allButV334)!);

        /* #10435: the V334 arm needs V333's mark too, so a store that has the Overview baseline table but not log_reuse_wait_desc maps to 332. */
        var v334WithoutV333 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v334WithoutV333[^29] = false;
        Assert.Equal("hasDatabaseStateLogReuseWait", map.GetParameters()[^29].Name);
        Assert.Equal(332, (int)map.Invoke(null, v334WithoutV333)!);

        /* #10354: the V333 sentinel (log_reuse_wait_desc on collect.database_states) is the second parameter from the end, so a store that has every sentinel but that one
           (and V334's, which needs it) is a V332 store and maps to 332, not 333. */
        var allButV333 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV333[^28] = false;
        allButV333[^29] = false;
        Assert.Equal("hasDatabaseStateLogReuseWait", map.GetParameters()[^29].Name);
        Assert.Equal(332, (int)map.Invoke(null, allButV333)!);

        /* #10354: the V333 arm needs V332's mark too, so a store that has log_reuse_wait_desc but not the corrections table maps to 331. */
        var v333WithoutV332 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v333WithoutV332[^30] = false;
        Assert.Equal("hasInvestigationReportCorrections", map.GetParameters()[^30].Name);
        Assert.Equal(331, (int)map.Invoke(null, v333WithoutV332)!);

        /* #10245: the V332 sentinel (the table of dated report corrections) is the last parameter, so a store that has every sentinel but that one is a V331 store
           and maps to 331, not 332. Each sentinel below shifts one place from the end. */
        var allButV332 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV332[^30] = false;
        Assert.Equal("hasInvestigationReportCorrections", map.GetParameters()[^30].Name);
        Assert.Equal(331, (int)map.Invoke(null, allButV332)!);

        /* #10245: the V332 arm needs V331's mark too, so a store that has the corrections table but not the io hourly children maps to 330. */
        var v332WithoutV331 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v332WithoutV331[^31] = false;
        Assert.Equal("hasIoHourlySampleCounts", map.GetParameters()[^31].Name);
        Assert.Equal(330, (int)map.Invoke(null, v332WithoutV331)!);

        /* #10226: the V331 sentinel (the hourly sample-count children of the two io hourlies) is the last parameter, so a store that has every sentinel but that one is a V330 store and
           maps to 330, not 331. Each sentinel below shifts one place from the end. */
        var allButV331 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV331[^31] = false;
        Assert.Equal("hasIoHourlySampleCounts", map.GetParameters()[^31].Name);
        Assert.Equal(330, (int)map.Invoke(null, allButV331)!);

        /* #10226: the V331 arm needs V330's mark too, so a store that has the io children but not V330's statement hash column maps to 329. */
        var v331WithoutV330 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v331WithoutV330[^32] = false;
        Assert.Equal("hasPlanRegressionDailyQueryHash", map.GetParameters()[^32].Name);
        Assert.Equal(329, (int)map.Invoke(null, v331WithoutV330)!);

        /* #10262: the V330 sentinel (the statement hash on the PLAN_REGRESSION per-day totals) is the one before the last parameter, so a store that has every sentinel but that one
           and V331's is a V329 store and maps to 329, not 330. */
        var allButV330 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV330[^31] = false;
        allButV330[^32] = false;
        Assert.Equal("hasPlanRegressionDailyQueryHash", map.GetParameters()[^32].Name);
        Assert.Equal(329, (int)map.Invoke(null, allButV330)!);

        /* #10262: the V330 arm needs V329's mark too, so a store that has the statement hash column but not V329's identity column maps to 328. */
        var v330WithoutV329 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v330WithoutV329[^33] = false;
        Assert.Equal("hasDatabaseProtectionGroupDatabaseId", map.GetParameters()[^33].Name);
        Assert.Equal(328, (int)map.Invoke(null, v330WithoutV329)!);

        /* #10163: the V329 sentinel (the Availability Group database identity on the database protection rows) is the one before the last parameter, so a store that has every
           sentinel but that one is a V328 store and maps to 328, not 329, whatever V330's mark says, since the V330 arm needs V329's. */
        var allButV329 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV329[^33] = false;
        Assert.Equal("hasDatabaseProtectionGroupDatabaseId", map.GetParameters()[^33].Name);
        Assert.Equal(328, (int)map.Invoke(null, allButV329)!);

        /* #10163: the V329 arm needs V328's mark too, so a store that has the identity column but not V328's switch column maps to 327. */
        var v329WithoutV328 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v329WithoutV328[^34] = false;
        Assert.Equal("hasSevereErrorAlertSwitch", map.GetParameters()[^34].Name);
        Assert.Equal(327, (int)map.Invoke(null, v329WithoutV328)!);

        /* #8890: the V328 sentinel (the Severe Error switch on the alert settings) is the one before the last parameter, so a store that has every sentinel but that one and V329's is a V327 store and
           maps to 327, not 328. Each sentinel below shifts one place from the end, and each case below leaves this one out. */
        var allButV328 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV328[^33] = false;
        allButV328[^34] = false;
        Assert.Equal("hasSevereErrorAlertSwitch", map.GetParameters()[^34].Name);
        Assert.Equal(327, (int)map.Invoke(null, allButV328)!);

        /* #8890: the V328 arm needs V327's marks too, so a store that has the switch column but not the V327 stamp table maps to 326. */
        var v328WithoutV327 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v328WithoutV327[^33] = false;
        v328WithoutV327[^35] = false;
        Assert.Equal(326, (int)map.Invoke(null, v328WithoutV327)!);

        /* #10099: the V327 sentinel (the stamp table of the query-tag sightings) is the last parameter, so a store that has every sentinel but that one is a V326 store and
           maps to 326, not 327. Each sentinel below shifts one place from the end, and each case below leaves this one out. */
        var allButV327 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV327[^33] = false;
        allButV327[^34] = false;
        allButV327[^35] = false;
        Assert.Equal("hasQueryTagSightingStamps", map.GetParameters()[^35].Name);
        Assert.Equal(326, (int)map.Invoke(null, allButV327)!);

        /* #10099: the V327 arm needs V326's marks too, so a store that has the stamp table and holds a foreign key again (V326's mark unset) maps to 325. */
        var v327WithKeyBack = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v327WithKeyBack[^33] = false;
        v327WithKeyBack[^34] = false;
        v327WithKeyBack[^36] = false;
        Assert.Equal("hasPayloadDimensionSeenForeignKeyDropped", map.GetParameters()[^36].Name);
        Assert.Equal(325, (int)map.Invoke(null, v327WithKeyBack)!);

        /* #10099: the V327 arm also needs V325's sentinel, so a store that has the stamp table and V326's mark without V325's maps to 324. */
        var v327WithoutV325 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v327WithoutV325[^33] = false;
        v327WithoutV325[^34] = false;
        v327WithoutV325[^37] = false;
        Assert.Equal("hasQueryHeatmapHourly", map.GetParameters()[^37].Name);
        Assert.Equal(324, (int)map.Invoke(null, v327WithoutV325)!);

        /* #10099: the V327 arm also needs V322's marks, so a store that has the stamp table whose V322 index was put back by hand maps to 321. */
        var v327WithoutV322 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v327WithoutV322[^33] = false;
        v327WithoutV322[^34] = false;
        v327WithoutV322[^40] = false;
        Assert.Equal("hasHostHourlyHashIndexDropped", map.GetParameters()[^40].Name);
        Assert.Equal(321, (int)map.Invoke(null, v327WithoutV322)!);

        /* #9043: the V281 sentinel (the Query Store text liveness table) is the one before the last, so a store that has every sentinel but
           that one and V282's is a V280 store and maps to 280, not 281. #8570: the V280 sentinel (the plan_correction recommendation index) is the one
           before it, so a store without it (and without V281's) is a V279 store. The V279 sentinel (the aggregate compression order history) is the one before it,
           so a store without it (and without V280's) is a V278 store. #8865: the V278 sentinel (the error-log facts on the database protection rows) is
           the one before it, so a store without it (and without V279's) is a V277 store. #8967: the V277 sentinel (the progress table of the attention_events
           copy) is the one before that, so a store without it (and without the two above) is a V276 store. #9000: the V276 sentinel (the Store Growth
           settings on the alert settings) is the one before that, #8737: the V275 sentinel (the personal token table) the one before that,
           and #8978: the V274 sentinel the one before that. */
        /* #9110: the V282 sentinel (the job outcome daily rollup's tables) is the one before V283's, so a store that has every sentinel but
           that one and the five above it is a V281 store and maps to 281, not 282. */
        /* #9164: the V287 sentinel (the hourly host rollup's tables) is the one before the last, so a store that has every sentinel but that one and V288's is a
           V286 store and maps to 286, not 287. #9147: the V286 sentinel (the query_stats per-collection summary table) is the one before it, so a
           store without it (and without V287's) is a V285 store. #9148: the V285 sentinel (the Query Store clutter rollups' tables) is the one before it,
           so a store without it (and without V286's) is a V284 store. #9149: the V284 sentinel (the covering hash index on the interval hourly plan
           cache rollup) is the one before that, so a store without it (and without the two above) is a V283 store. #9111: the V283 sentinel (the Query
           Store closed-day rollups' tables) is the one before that. Each sentinel below shifts one place from the end. */
        /* #9151: the V288 sentinel (the covering index on the collector log's watermark index) is the one before the last, so a store that has every sentinel but
           that one and V289's is a V287 store and maps to 287, not 288. Each sentinel below shifts one place from the end. */
        /* #9173: the V289 sentinel (the hourly Query Store clutter rollups' tables) is the one before the last, so a store that has every sentinel but
           that one and V290's is a V288 store and maps to 288, not 289. Each sentinel below shifts one place from the end. */
        /* #9223: the V292 sentinel (the covering hash index on the corrected daily Query Store rollup) is the one before the last, so a store that has every
           sentinel but that one and V293's, V294's and V295's is a V291 store and maps to 291, not 292. Each sentinel below shifts one place from the end. */
        /* #10007: the V324 sentinel (the outcome index on the compression order history) is the last parameter, so a store that has every sentinel but that one
           is a V323 store and maps to 323, not 324. Each sentinel below shifts one place from the end. */
        /* #10025: the V326 sentinel (the stamp tables' foreign keys are gone) is the last parameter, so a store that has every sentinel but that one is a V325 store and
           maps to 325, not 326. Each sentinel below shifts one place from the end. */
        var allButV326 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV326[^33] = false;
        allButV326[^34] = false;
        allButV326[^35] = false;
        allButV326[^36] = false;
        Assert.Equal("hasPayloadDimensionSeenForeignKeyDropped", map.GetParameters()[^36].Name);
        Assert.Equal(325, (int)map.Invoke(null, allButV326)!);

        /* #10025: the V326 mark is an absence a store from V298 to V325 shows once its keys are dropped by hand, so the V326 arm also needs V325's sentinel. A store with the
           V326 mark and no V325 sentinel maps to 324. */
        var v326WithoutV325 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v326WithoutV325[^33] = false;
        v326WithoutV325[^34] = false;
        v326WithoutV325[^35] = false;
        v326WithoutV325[^37] = false;
        Assert.Equal("hasQueryHeatmapHourly", map.GetParameters()[^37].Name);
        Assert.Equal(324, (int)map.Invoke(null, v326WithoutV325)!);

        /* #10025: the V326 arm also needs V322's marks, as V325's does, so a store with the V326 mark whose V322 index was put back by hand maps to 321. */
        var v326WithoutV322 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v326WithoutV322[^33] = false;
        v326WithoutV322[^34] = false;
        v326WithoutV322[^35] = false;
        v326WithoutV322[^40] = false;
        Assert.Equal("hasHostHourlyHashIndexDropped", map.GetParameters()[^40].Name);
        Assert.Equal(321, (int)map.Invoke(null, v326WithoutV322)!);

        /* #9993: the V325 sentinel (the Query Heatmap's hourly built table) is the one before the last, so a store that has every sentinel but that one is a V324 store and
           maps to 324, not 325 (V326's mark is left set, and its arm needs this one). Each sentinel below shifts one place from the end. */
        var allButV325 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV325[^33] = false;
        allButV325[^34] = false;
        allButV325[^35] = false;
        allButV325[^37] = false;
        Assert.Equal("hasQueryHeatmapHourly", map.GetParameters()[^37].Name);
        Assert.Equal(324, (int)map.Invoke(null, allButV325)!);

        /* #9993: the V325 arm also needs V322's marks, so a store with the V325 sentinel whose V322 index was put back by hand maps to 321. */
        var v325WithoutV322 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v325WithoutV322[^33] = false;
        v325WithoutV322[^34] = false;
        v325WithoutV322[^35] = false;
        v325WithoutV322[^40] = false;
        Assert.Equal("hasHostHourlyHashIndexDropped", map.GetParameters()[^40].Name);
        Assert.Equal(321, (int)map.Invoke(null, v325WithoutV322)!);

        var allButV324 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV324[^33] = false;
        allButV324[^34] = false;

        allButV324[^35] = false;
        allButV324[^37] = false;
        allButV324[^38] = false;
        Assert.Equal("hasPlanCacheDailyHashOrder", map.GetParameters()[^38].Name);
        Assert.Equal(323, (int)map.Invoke(null, allButV324)!);

        /* #10007: the V324 arm also needs V322's marks, so a store with the V324 sentinel whose V322 index was put back by hand maps to 321. */
        var v324WithoutV322 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        v324WithoutV322[^33] = false;
        v324WithoutV322[^34] = false;
        v324WithoutV322[^35] = false;
        v324WithoutV322[^37] = false;
        v324WithoutV322[^40] = false;
        Assert.Equal("hasHostHourlyHashIndexDropped", map.GetParameters()[^40].Name);
        Assert.Equal(321, (int)map.Invoke(null, v324WithoutV322)!);

        /* #9960: the V323 sentinel (the hourly sample-count children, or no parent rollup) is the one before the last, so a store that has every sentinel but that one
           is a V322 store and maps to 322, not 323. Each sentinel below shifts one place from the end. */
        var allButV323 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV323[^33] = false;
        allButV323[^34] = false;
        allButV323[^35] = false;
        allButV323[^37] = false;
        allButV323[^38] = false;
        allButV323[^39] = false;
        Assert.Equal("hasIntervalHourlySampleCounts", map.GetParameters()[^39].Name);
        Assert.Equal(322, (int)map.Invoke(null, allButV323)!);

        /* #9960: a store without TimescaleDB shows the V323 sentinel at any version, so the V323 arm also needs V322's sentinels. A store with the V323 sentinel
           and every sentinel below V322's maps to 321. */
        var withoutV322 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        withoutV322[^33] = false;
        withoutV322[^34] = false;
        withoutV322[^35] = false;
        withoutV322[^37] = false;
        withoutV322[^38] = false;
        withoutV322[^40] = false;
        Assert.Equal("hasHostHourlyHashIndexDropped", map.GetParameters()[^40].Name);
        Assert.Equal(321, (int)map.Invoke(null, withoutV322)!);

        /* #9863: the V322 sentinel (the hourly host rollup's hash index is gone) is the one before the last, so a store that has every sentinel but that one and V323's is a V321 store
           and maps to 321, not 322. Each sentinel below shifts one place from the end. */
        var allButV322 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV322[^33] = false;
        allButV322[^34] = false;
        allButV322[^35] = false;
        allButV322[^37] = false;
        allButV322[^38] = false;
        allButV322[^39] = false;
        allButV322[^40] = false;
        Assert.Equal("hasHostHourlyHashIndexDropped", map.GetParameters()[^40].Name);
        Assert.Equal(321, (int)map.Invoke(null, allButV322)!);

        /* #9863: an index dropped by hand shows the V322 sentinel on a store that never ran V321, so the V322 arm also needs V321's sentinel. A store with the V322 sentinel
           and every sentinel below V321's maps to 320, and a store with both maps to 322. */
        var withoutV321 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        withoutV321[^33] = false;
        withoutV321[^34] = false;
        withoutV321[^35] = false;
        withoutV321[^37] = false;
        withoutV321[^38] = false;
        var v321Ordinal = Array.FindIndex(map.GetParameters(), p => p.Name == "hasSlowReadConnectionOpens");
        Assert.True(v321Ordinal >= 0);
        withoutV321[v321Ordinal] = false;
        Assert.Equal(320, (int)map.Invoke(null, withoutV321)!);
        Assert.Equal(ViewerDataService.RequiredStoreSchemaVersion, (int)map.Invoke(null, Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray())!);

        /* #9923: the V321 sentinel (the connection open columns on the slow read record) is the one before the last, so a store that has every sentinel but that one and V322's is a V320 store
           and maps to 320, not 321. Each sentinel below shifts one place from the end. */
        var allButV321 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV321[^33] = false;
        allButV321[^34] = false;
        allButV321[^35] = false;
        allButV321[^37] = false;
        allButV321[^38] = false;
        allButV321[^39] = false;
        allButV321[^40] = false;
        allButV321[^41] = false;
        Assert.Equal("hasSlowReadConnectionOpens", map.GetParameters()[^41].Name);
        Assert.Equal(320, (int)map.Invoke(null, allButV321)!);

        /* #9705: the V320 sentinel (the slim query-tag sightings table) is the last parameter, so a store that has every sentinel but that one is a V319 store
           and maps to 319, not 320. Each sentinel below shifts one place from the end. */
        var allButV320 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV320[^33] = false;
        allButV320[^34] = false;
        allButV320[^35] = false;
        allButV320[^37] = false;
        allButV320[^38] = false;
        allButV320[^39] = false;
        allButV320[^40] = false;
        allButV320[^41] = false;
        allButV320[^42] = false;
        Assert.Equal(319, (int)map.Invoke(null, allButV320)!);

        /* #9662: the V319 sentinel (the three argument advanced web access setter) is the last parameter, so a store that has every sentinel but that one is a V318 store
           and maps to 318, not 319. Each sentinel below shifts one place from the end. */
        var allButV319 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV319[^33] = false;
        allButV319[^34] = false;
        allButV319[^35] = false;
        allButV319[^37] = false;
        allButV319[^38] = false;
        allButV319[^39] = false;
        allButV319[^40] = false;
        allButV319[^41] = false;
        allButV319[^42] = false;
        allButV319[^43] = false;
        Assert.Equal("hasWebAccessAdvancedActor", map.GetParameters()[^43].Name);
        Assert.Equal(318, (int)map.Invoke(null, allButV319)!);

        /* #9485: the V318 sentinel (the planned change windows table) is the last parameter, so a store that has every sentinel but that one is a V317 store
           and maps to 317, not 318. Each sentinel below shifts one place from the end. */
        var allButV318 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV318[^33] = false;
        allButV318[^34] = false;
        allButV318[^35] = false;
        allButV318[^37] = false;
        allButV318[^38] = false;
        allButV318[^39] = false;
        allButV318[^40] = false;
        allButV318[^41] = false;
        allButV318[^42] = false;
        Assert.Equal("hasInvestigationChangeWindows", map.GetParameters()[^44].Name);
        allButV318[^42] = false;
        allButV318[^43] = false;
        allButV318[^44] = false;
        Assert.Equal(317, (int)map.Invoke(null, allButV318)!);

        /* #9433: the V317 sentinel (the reply size columns) is the last parameter, so a store that has every sentinel but that one is a V316 store
           and maps to 316, not 317. Each sentinel below shifts one place from the end. */
        var allButV317 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV317[^33] = false;
        allButV317[^34] = false;
        allButV317[^35] = false;
        allButV317[^37] = false;
        allButV317[^38] = false;
        allButV317[^39] = false;
        allButV317[^40] = false;
        allButV317[^41] = false;
        allButV317[^42] = false;
        allButV317[^43] = false;
        Assert.Equal("hasReadReplyBytes", map.GetParameters()[^45].Name);
        allButV317[^43] = false;
        allButV317[^44] = false;
        allButV317[^45] = false;
        Assert.Equal(316, (int)map.Invoke(null, allButV317)!);

        /* #9439: the V316 sentinel (the lock waits table) is the last parameter, so a store that has every sentinel but that one is a V315 store
           and maps to 315, not 316. Each sentinel below shifts one place from the end. */
        var allButV316 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV316[^33] = false;
        allButV316[^34] = false;
        allButV316[^35] = false;
        allButV316[^37] = false;
        allButV316[^38] = false;
        allButV316[^39] = false;
        allButV316[^40] = false;
        allButV316[^41] = false;
        allButV316[^42] = false;
        allButV316[^43] = false;
        allButV316[^44] = false;
        Assert.Equal("hasStoreLockWaits", map.GetParameters()[^46].Name);
        allButV316[^44] = false;
        allButV316[^45] = false;
        allButV316[^46] = false;
        Assert.Equal(315, (int)map.Invoke(null, allButV316)!);

        /* #9434: the V315 sentinel (the read_latency unique key index) is the last parameter, so a store that has every sentinel but that one is a V314 store
           and maps to 314, not 315. Each sentinel below shifts one place from the end. */
        var allButV315 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV315[^33] = false;
        allButV315[^34] = false;
        allButV315[^35] = false;
        allButV315[^37] = false;
        allButV315[^38] = false;
        allButV315[^39] = false;
        allButV315[^40] = false;
        allButV315[^41] = false;
        allButV315[^42] = false;
        allButV315[^43] = false;
        allButV315[^44] = false;
        allButV315[^45] = false;
        Assert.Equal("hasReadLatencyProcessStart", map.GetParameters()[^47].Name);
        allButV315[^45] = false;
        allButV315[^46] = false;
        allButV315[^47] = false;
        Assert.Equal(314, (int)map.Invoke(null, allButV315)!);

        /* #9437: the V314 sentinel (the two store connection tables) is the last parameter, so a store that has every sentinel but that one is a V313 store
           and maps to 313, not 314. Each sentinel below shifts one place from the end. */
        var allButV314 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV314[^33] = false;
        allButV314[^34] = false;
        allButV314[^35] = false;
        allButV314[^37] = false;
        allButV314[^38] = false;
        allButV314[^39] = false;
        allButV314[^40] = false;
        allButV314[^41] = false;
        allButV314[^42] = false;
        allButV314[^43] = false;
        allButV314[^44] = false;
        allButV314[^45] = false;
        allButV314[^46] = false;
        Assert.Equal("hasStoreConnectionSamples", map.GetParameters()[^48].Name);
        allButV314[^46] = false;
        allButV314[^47] = false;
        allButV314[^48] = false;
        Assert.Equal(313, (int)map.Invoke(null, allButV314)!);

        /* #9427: the V313 sentinel (the store setting state and changes tables) is the last parameter, so a store that has every sentinel but that one is a V312 store
           and maps to 312, not 313. Each sentinel below shifts one place from the end. */
        var allButV313 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV313[^33] = false;
        allButV313[^34] = false;
        allButV313[^35] = false;
        allButV313[^37] = false;
        allButV313[^38] = false;
        allButV313[^39] = false;
        allButV313[^40] = false;
        allButV313[^41] = false;
        allButV313[^42] = false;
        allButV313[^43] = false;
        allButV313[^44] = false;
        allButV313[^45] = false;
        allButV313[^46] = false;
        allButV313[^47] = false;
        Assert.Equal("hasStoreSettingChanges", map.GetParameters()[^49].Name);
        allButV313[^47] = false;
        allButV313[^48] = false;
        allButV313[^49] = false;
        Assert.Equal(312, (int)map.Invoke(null, allButV313)!);

        /* #9432: the V312 sentinel (the upgrade run table) is the last parameter, so a store that has every sentinel but that one is a V311 store
           and maps to 311, not 312. Each sentinel below shifts one place from the end. */
        var allButV312 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV312[^33] = false;
        allButV312[^34] = false;
        allButV312[^35] = false;
        allButV312[^37] = false;
        allButV312[^38] = false;
        allButV312[^39] = false;
        allButV312[^40] = false;
        allButV312[^41] = false;
        allButV312[^42] = false;
        allButV312[^43] = false;
        allButV312[^44] = false;
        allButV312[^45] = false;
        allButV312[^46] = false;
        allButV312[^47] = false;
        allButV312[^48] = false;
        Assert.Equal("hasUpgradeRuns", map.GetParameters()[^50].Name);
        allButV312[^48] = false;
        allButV312[^49] = false;
        allButV312[^50] = false;
        Assert.Equal(311, (int)map.Invoke(null, allButV312)!);

        /* #9438: the V311 sentinel (the migration rung object table) is the last parameter, so a store that has every sentinel but that one is a V310 store
           and maps to 310, not 311. Each sentinel below shifts one place from the end. */
        var allButV311 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV311[^33] = false;
        allButV311[^34] = false;
        allButV311[^35] = false;
        allButV311[^37] = false;
        allButV311[^38] = false;
        allButV311[^39] = false;
        allButV311[^40] = false;
        allButV311[^41] = false;
        allButV311[^42] = false;
        allButV311[^43] = false;
        allButV311[^44] = false;
        allButV311[^45] = false;
        allButV311[^46] = false;
        allButV311[^47] = false;
        allButV311[^48] = false;
        allButV311[^49] = false;
        Assert.Equal("hasServiceStartRungObjects", map.GetParameters()[^51].Name);
        allButV311[^49] = false;
        allButV311[^50] = false;
        allButV311[^51] = false;
        Assert.Equal(310, (int)map.Invoke(null, allButV311)!);

        /* #9452: the V310 sentinel (the partial index of the oversized-plan backlog's pending rows) is the last parameter, so a store that has every sentinel but that
           one is a V309 store and maps to 309, not 310. Each sentinel below shifts one place from the end. */
        var allButV310 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV310[^33] = false;
        allButV310[^34] = false;
        allButV310[^35] = false;
        allButV310[^37] = false;
        allButV310[^38] = false;
        allButV310[^39] = false;
        allButV310[^40] = false;
        allButV310[^41] = false;
        allButV310[^42] = false;
        allButV310[^43] = false;
        allButV310[^44] = false;
        allButV310[^45] = false;
        allButV310[^46] = false;
        allButV310[^47] = false;
        allButV310[^48] = false;
        allButV310[^49] = false;
        allButV310[^50] = false;
        Assert.Equal("hasOversizedPlanBacklogPendingIndex", map.GetParameters()[^52].Name);
        allButV310[^50] = false;
        allButV310[^51] = false;
        allButV310[^52] = false;
        Assert.Equal(309, (int)map.Invoke(null, allButV310)!);

        /* #9414: the V309 sentinel (the store checkpoint rows' table) is the one before the last, so a store that has every sentinel but that one and V310's is a V308 store
           and maps to 308, not 309. Each sentinel below shifts one place from the end. */
        var allButV309 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV309[^33] = false;
        allButV309[^34] = false;
        allButV309[^35] = false;
        allButV309[^37] = false;
        allButV309[^38] = false;
        allButV309[^39] = false;
        allButV309[^40] = false;
        allButV309[^41] = false;
        allButV309[^42] = false;
        allButV309[^43] = false;
        allButV309[^44] = false;
        allButV309[^45] = false;
        allButV309[^46] = false;
        allButV309[^47] = false;
        allButV309[^48] = false;
        allButV309[^49] = false;
        allButV309[^50] = false;
        allButV309[^51] = false;
        Assert.Equal("hasStoreCheckpoints", map.GetParameters()[^53].Name);
        allButV309[^51] = false;
        allButV309[^52] = false;
        allButV309[^53] = false;
        Assert.Equal(308, (int)map.Invoke(null, allButV309)!);

        /* #9413: the V308 sentinel (the per-table activity tables) is the last parameter, so a store that has every sentinel but that one is a V307 store
           and maps to 307, not 308. Each sentinel below shifts one place from the end. */
        var allButV308 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV308[^33] = false;
        allButV308[^34] = false;
        allButV308[^35] = false;
        allButV308[^37] = false;
        allButV308[^38] = false;
        allButV308[^39] = false;
        allButV308[^40] = false;
        allButV308[^41] = false;
        allButV308[^42] = false;
        allButV308[^43] = false;
        allButV308[^44] = false;
        allButV308[^45] = false;
        allButV308[^46] = false;
        allButV308[^47] = false;
        allButV308[^48] = false;
        allButV308[^49] = false;
        allButV308[^50] = false;
        allButV308[^51] = false;
        allButV308[^52] = false;
        Assert.Equal("hasStoreTableActivity", map.GetParameters()[^54].Name);
        allButV308[^52] = false;
        allButV308[^53] = false;
        allButV308[^54] = false;
        Assert.Equal(307, (int)map.Invoke(null, allButV308)!);

        /* #9415: the V307 sentinel (the service start history's tables) is the last parameter, so a store that has every sentinel but that one is a V306 store
           and maps to 306, not 307. Each sentinel below shifts one place from the end. */
        var allButV307 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV307[^33] = false;
        allButV307[^34] = false;
        allButV307[^35] = false;
        allButV307[^37] = false;
        allButV307[^38] = false;
        allButV307[^39] = false;
        allButV307[^40] = false;
        allButV307[^41] = false;
        allButV307[^42] = false;
        allButV307[^43] = false;
        allButV307[^44] = false;
        allButV307[^45] = false;
        allButV307[^46] = false;
        allButV307[^47] = false;
        allButV307[^48] = false;
        allButV307[^49] = false;
        allButV307[^50] = false;
        allButV307[^51] = false;
        allButV307[^52] = false;
        allButV307[^53] = false;
        Assert.Equal("hasServiceStartHistory", map.GetParameters()[^55].Name);
        allButV307[^53] = false;
        allButV307[^54] = false;
        allButV307[^55] = false;
        Assert.Equal(306, (int)map.Invoke(null, allButV307)!);

        /* #9411: the V306 sentinel (the background pass step history table) is the last parameter, so a store that has every sentinel but that one is a V305 store
           and maps to 305, not 306. Each sentinel below shifts one place from the end. */
        var allButV306 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV306[^33] = false;
        allButV306[^34] = false;
        allButV306[^35] = false;
        allButV306[^37] = false;
        allButV306[^38] = false;
        allButV306[^39] = false;
        allButV306[^40] = false;
        allButV306[^41] = false;
        allButV306[^42] = false;
        allButV306[^43] = false;
        allButV306[^44] = false;
        allButV306[^45] = false;
        allButV306[^46] = false;
        allButV306[^47] = false;
        allButV306[^48] = false;
        allButV306[^49] = false;
        allButV306[^50] = false;
        allButV306[^51] = false;
        allButV306[^52] = false;
        allButV306[^53] = false;
        allButV306[^54] = false;
        Assert.Equal("hasStorePassSteps", map.GetParameters()[^56].Name);
        allButV306[^54] = false;
        allButV306[^55] = false;
        allButV306[^56] = false;
        Assert.Equal(305, (int)map.Invoke(null, allButV306)!);

        /* #9419: the V305 sentinel (the WAL columns on the store metrics table) is the last parameter, so a store that has every sentinel but that one is a V304
           store and maps to 304, not 305. Each sentinel below shifts one place from the end. */
        var allButV305 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV305[^33] = false;
        allButV305[^34] = false;
        allButV305[^35] = false;
        allButV305[^37] = false;
        allButV305[^38] = false;
        allButV305[^39] = false;
        allButV305[^40] = false;
        allButV305[^41] = false;
        allButV305[^42] = false;
        allButV305[^43] = false;
        allButV305[^44] = false;
        allButV305[^45] = false;
        allButV305[^46] = false;
        allButV305[^47] = false;
        allButV305[^48] = false;
        allButV305[^49] = false;
        allButV305[^50] = false;
        allButV305[^51] = false;
        allButV305[^52] = false;
        allButV305[^53] = false;
        allButV305[^54] = false;
        allButV305[^55] = false;
        Assert.Equal("hasStoreWalFigures", map.GetParameters()[^57].Name);
        allButV305[^55] = false;
        allButV305[^56] = false;
        allButV305[^57] = false;
        Assert.Equal(304, (int)map.Invoke(null, allButV305)!);

        /* #9410: the V304 sentinel (the statement history's write counters) is the last parameter, so a store that has every sentinel but that one is a V303 store
           and maps to 303, not 304. Each sentinel below shifts one place from the end. */
        var allButV304 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV304[^33] = false;
        allButV304[^34] = false;
        allButV304[^35] = false;
        allButV304[^37] = false;
        allButV304[^38] = false;
        allButV304[^39] = false;
        allButV304[^40] = false;
        allButV304[^41] = false;
        allButV304[^42] = false;
        allButV304[^43] = false;
        allButV304[^44] = false;
        allButV304[^45] = false;
        allButV304[^46] = false;
        allButV304[^47] = false;
        allButV304[^48] = false;
        allButV304[^49] = false;
        allButV304[^50] = false;
        allButV304[^51] = false;
        allButV304[^52] = false;
        allButV304[^53] = false;
        allButV304[^54] = false;
        allButV304[^55] = false;
        allButV304[^56] = false;
        Assert.Equal("hasStatementHistoryWriteCounters", map.GetParameters()[^58].Name);
        allButV304[^56] = false;
        allButV304[^57] = false;
        allButV304[^58] = false;
        Assert.Equal(303, (int)map.Invoke(null, allButV304)!);

        /* #9384: the V303 sentinel (the clutter-day stamp table) is the last parameter, so a store that has every sentinel but that one is a V302 store
           and maps to 302, not 303. Each sentinel below shifts one place from the end. */
        var allButV303 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV303[^33] = false;
        allButV303[^34] = false;
        allButV303[^35] = false;
        allButV303[^37] = false;
        allButV303[^38] = false;
        allButV303[^39] = false;
        allButV303[^40] = false;
        allButV303[^41] = false;
        allButV303[^42] = false;
        allButV303[^43] = false;
        allButV303[^44] = false;
        allButV303[^45] = false;
        allButV303[^46] = false;
        allButV303[^47] = false;
        allButV303[^48] = false;
        allButV303[^49] = false;
        allButV303[^50] = false;
        allButV303[^51] = false;
        allButV303[^52] = false;
        allButV303[^53] = false;
        allButV303[^54] = false;
        allButV303[^55] = false;
        allButV303[^56] = false;
        allButV303[^57] = false;
        Assert.Equal("hasClutterDayBuilt", map.GetParameters()[^59].Name);
        allButV303[^57] = false;
        allButV303[^58] = false;
        allButV303[^59] = false;
        Assert.Equal(302, (int)map.Invoke(null, allButV303)!);

        /* #8570: the V302 sentinel (the partial index of failed Agent job outcomes on job_history) is the last parameter, so a store that has every sentinel
           but that one is a V301 store and maps to 301, not 302. Each sentinel below shifts one place from the end. */
        var allButV302 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV302[^33] = false;
        allButV302[^34] = false;
        allButV302[^35] = false;
        allButV302[^37] = false;
        allButV302[^38] = false;
        allButV302[^39] = false;
        allButV302[^40] = false;
        allButV302[^41] = false;
        allButV302[^42] = false;
        allButV302[^43] = false;
        allButV302[^44] = false;
        allButV302[^45] = false;
        allButV302[^46] = false;
        allButV302[^47] = false;
        allButV302[^48] = false;
        allButV302[^49] = false;
        allButV302[^50] = false;
        allButV302[^51] = false;
        allButV302[^52] = false;
        allButV302[^53] = false;
        allButV302[^54] = false;
        allButV302[^55] = false;
        allButV302[^56] = false;
        allButV302[^57] = false;
        allButV302[^58] = false;
        Assert.Equal("hasJobHistoryFailedIndex", map.GetParameters()[^60].Name);
        allButV302[^58] = false;
        allButV302[^59] = false;
        allButV302[^60] = false;
        Assert.Equal(301, (int)map.Invoke(null, allButV302)!);

        /* #9374: the V301 sentinel (the last measured relation sizes and their measured time) is the last parameter, so a store that has every sentinel but
           that one is a V300 store and maps to 300, not 301. Each sentinel below shifts one place from the end. */
        var allButV301 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV301[^33] = false;
        allButV301[^34] = false;
        allButV301[^35] = false;
        allButV301[^37] = false;
        allButV301[^38] = false;
        allButV301[^39] = false;
        allButV301[^40] = false;
        allButV301[^41] = false;
        allButV301[^42] = false;
        allButV301[^43] = false;
        allButV301[^44] = false;
        allButV301[^45] = false;
        allButV301[^46] = false;
        allButV301[^47] = false;
        allButV301[^48] = false;
        allButV301[^49] = false;
        allButV301[^50] = false;
        allButV301[^51] = false;
        allButV301[^52] = false;
        allButV301[^53] = false;
        allButV301[^54] = false;
        allButV301[^55] = false;
        allButV301[^56] = false;
        allButV301[^57] = false;
        allButV301[^58] = false;
        allButV301[^59] = false;
        allButV301[^60] = false;
        allButV301[^61] = false;
        Assert.Equal(300, (int)map.Invoke(null, allButV301)!);

        /* #9357: the V300 sentinel (the procedure_stats hour ledger's tables) is the one before the last, so a store that has every sentinel but that one
           and V301's is a V299 store and maps to 299, not 300. Each sentinel below shifts one place from the end. */
        var allButV300 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV300[^33] = false;
        allButV300[^34] = false;
        allButV300[^35] = false;
        allButV300[^37] = false;
        allButV300[^38] = false;
        allButV300[^39] = false;
        allButV300[^40] = false;
        allButV300[^41] = false;
        allButV300[^42] = false;
        allButV300[^43] = false;
        allButV300[^44] = false;
        allButV300[^45] = false;
        allButV300[^46] = false;
        allButV300[^47] = false;
        allButV300[^48] = false;
        allButV300[^49] = false;
        allButV300[^50] = false;
        allButV300[^51] = false;
        allButV300[^52] = false;
        allButV300[^53] = false;
        allButV300[^54] = false;
        allButV300[^55] = false;
        allButV300[^56] = false;
        allButV300[^57] = false;
        allButV300[^58] = false;
        allButV300[^59] = false;
        allButV300[^60] = false;
        allButV300[^61] = false;
        allButV300[^62] = false;
        Assert.Equal(299, (int)map.Invoke(null, allButV300)!);

        /* #9349: the V299 sentinel (the object usage chain's tables) is the last parameter, so a store that has every sentinel but that one
           is a V298 store and maps to 298, not 299. Each sentinel below shifts one place from the end. */
        var allButV299 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV299[^33] = false;
        allButV299[^34] = false;
        allButV299[^35] = false;
        allButV299[^37] = false;
        allButV299[^38] = false;
        allButV299[^39] = false;
        allButV299[^40] = false;
        allButV299[^41] = false;
        allButV299[^42] = false;
        allButV299[^43] = false;
        allButV299[^44] = false;
        allButV299[^45] = false;
        allButV299[^46] = false;
        allButV299[^47] = false;
        allButV299[^48] = false;
        allButV299[^49] = false;
        allButV299[^50] = false;
        allButV299[^51] = false;
        allButV299[^52] = false;
        allButV299[^53] = false;
        allButV299[^54] = false;
        allButV299[^55] = false;
        allButV299[^56] = false;
        allButV299[^57] = false;
        allButV299[^58] = false;
        allButV299[^59] = false;
        allButV299[^60] = false;
        allButV299[^61] = false;
        allButV299[^62] = false;
        allButV299[^63] = false;
        Assert.Equal(298, (int)map.Invoke(null, allButV299)!);

        /* #9304: the V298 sentinel (the payload dimension tables' stamp tables) is the last parameter, so a store that has every sentinel but that one
           is a V297 store and maps to 297, not 298. Each sentinel below shifts one place from the end. */
        var allButV298 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV298[^33] = false;
        allButV298[^34] = false;
        allButV298[^35] = false;
        allButV298[^37] = false;
        allButV298[^38] = false;
        allButV298[^39] = false;
        allButV298[^40] = false;
        allButV298[^41] = false;
        allButV298[^42] = false;
        allButV298[^43] = false;
        allButV298[^44] = false;
        allButV298[^45] = false;
        allButV298[^46] = false;
        allButV298[^47] = false;
        allButV298[^48] = false;
        allButV298[^49] = false;
        allButV298[^50] = false;
        allButV298[^51] = false;
        allButV298[^52] = false;
        allButV298[^53] = false;
        allButV298[^54] = false;
        allButV298[^55] = false;
        allButV298[^56] = false;
        allButV298[^57] = false;
        allButV298[^58] = false;
        allButV298[^59] = false;
        allButV298[^60] = false;
        allButV298[^61] = false;
        allButV298[^62] = false;
        allButV298[^63] = false;
        allButV298[^64] = false;
        Assert.Equal(297, (int)map.Invoke(null, allButV298)!);

        /* #8784 part 2: the V297 sentinel (the dependency list and the per-day referenced-names summary) is the last parameter, so a store that has
           every sentinel but that one is a V296 store and maps to 296, not 297. Each sentinel below shifts one place from the end. */
        var allButV297 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV297[^33] = false;
        allButV297[^34] = false;
        allButV297[^35] = false;
        allButV297[^37] = false;
        allButV297[^38] = false;
        allButV297[^39] = false;
        allButV297[^40] = false;
        allButV297[^41] = false;
        allButV297[^42] = false;
        allButV297[^43] = false;
        allButV297[^44] = false;
        allButV297[^45] = false;
        allButV297[^46] = false;
        allButV297[^47] = false;
        allButV297[^48] = false;
        allButV297[^49] = false;
        allButV297[^50] = false;
        allButV297[^51] = false;
        allButV297[^52] = false;
        allButV297[^53] = false;
        allButV297[^54] = false;
        allButV297[^55] = false;
        allButV297[^56] = false;
        allButV297[^57] = false;
        allButV297[^58] = false;
        allButV297[^59] = false;
        allButV297[^60] = false;
        allButV297[^61] = false;
        allButV297[^62] = false;
        allButV297[^63] = false;
        allButV297[^64] = false;
        allButV297[^65] = false;
        Assert.Equal(296, (int)map.Invoke(null, allButV297)!);

        /* #9280: the V296 sentinel (the hourly Query Store summary's index) is the one before the last, so a store that has every sentinel but that
           one and V297's is a V295 store and maps to 295, not 296. Each sentinel below shifts one place from the end. */
        var allButV296 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV296[^33] = false;
        allButV296[^34] = false;
        allButV296[^35] = false;
        allButV296[^37] = false;
        allButV296[^38] = false;
        allButV296[^39] = false;
        allButV296[^40] = false;
        allButV296[^41] = false;
        allButV296[^42] = false;
        allButV296[^43] = false;
        allButV296[^44] = false;
        allButV296[^45] = false;
        allButV296[^46] = false;
        allButV296[^47] = false;
        allButV296[^48] = false;
        allButV296[^49] = false;
        allButV296[^50] = false;
        allButV296[^51] = false;
        allButV296[^52] = false;
        allButV296[^53] = false;
        allButV296[^54] = false;
        allButV296[^55] = false;
        allButV296[^56] = false;
        allButV296[^57] = false;
        allButV296[^58] = false;
        allButV296[^59] = false;
        allButV296[^60] = false;
        allButV296[^61] = false;
        allButV296[^62] = false;
        allButV296[^63] = false;
        allButV296[^64] = false;
        allButV296[^65] = false;
        allButV296[^66] = false;
        Assert.Equal(295, (int)map.Invoke(null, allButV296)!);

        /* #9225: the V295 sentinel (the plan regression block tables) is the one before the last, so a store that has every sentinel but that one and V296's
           is a V294 store and maps to 294, not 295. Each sentinel below shifts one place from the end. */
        var allButV295 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV295[^33] = false;
        allButV295[^34] = false;
        allButV295[^35] = false;
        allButV295[^37] = false;
        allButV295[^38] = false;
        allButV295[^39] = false;
        allButV295[^40] = false;
        allButV295[^41] = false;
        allButV295[^42] = false;
        allButV295[^43] = false;
        allButV295[^44] = false;
        allButV295[^45] = false;
        allButV295[^46] = false;
        allButV295[^47] = false;
        allButV295[^48] = false;
        allButV295[^49] = false;
        allButV295[^50] = false;
        allButV295[^51] = false;
        allButV295[^52] = false;
        allButV295[^53] = false;
        allButV295[^54] = false;
        allButV295[^55] = false;
        allButV295[^56] = false;
        allButV295[^57] = false;
        allButV295[^58] = false;
        allButV295[^59] = false;
        allButV295[^60] = false;
        allButV295[^61] = false;
        allButV295[^62] = false;
        allButV295[^63] = false;
        allButV295[^64] = false;
        allButV295[^65] = false;
        allButV295[^66] = false;
        allButV295[^67] = false;
        Assert.Equal(294, (int)map.Invoke(null, allButV295)!);

        /* #9284: the V294 sentinel (the view-and-time index on the aggregate compression order history) is the one before V295's, so a store that has every
           sentinel but that one and V295's and V296's is a V293 store and maps to 293, not 294. Each sentinel below shifts one place from the end. */
        var allButV294 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV294[^33] = false;
        allButV294[^34] = false;
        allButV294[^35] = false;
        allButV294[^37] = false;
        allButV294[^38] = false;
        allButV294[^39] = false;
        allButV294[^40] = false;
        allButV294[^41] = false;
        allButV294[^42] = false;
        allButV294[^43] = false;
        allButV294[^44] = false;
        allButV294[^45] = false;
        allButV294[^46] = false;
        allButV294[^47] = false;
        allButV294[^48] = false;
        allButV294[^49] = false;
        allButV294[^50] = false;
        allButV294[^51] = false;
        allButV294[^52] = false;
        allButV294[^53] = false;
        allButV294[^54] = false;
        allButV294[^55] = false;
        allButV294[^56] = false;
        allButV294[^57] = false;
        allButV294[^58] = false;
        allButV294[^59] = false;
        allButV294[^60] = false;
        allButV294[^61] = false;
        allButV294[^62] = false;
        allButV294[^63] = false;
        allButV294[^64] = false;
        allButV294[^65] = false;
        allButV294[^66] = false;
        allButV294[^67] = false;
        allButV294[^68] = false;
        Assert.Equal(293, (int)map.Invoke(null, allButV294)!);

        /* #9277: the V293 sentinel (the partial counter-row index on attention_events) is the one before the last, so a store that has every
           sentinel but that one is a V292 store and maps to 292, not 293. Each sentinel below shifts one place from the end. */
        var allButV293 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV293[^33] = false;
        allButV293[^34] = false;
        allButV293[^35] = false;
        allButV293[^37] = false;
        allButV293[^38] = false;
        allButV293[^39] = false;
        allButV293[^40] = false;
        allButV293[^41] = false;
        allButV293[^42] = false;
        allButV293[^43] = false;
        allButV293[^44] = false;
        allButV293[^45] = false;
        allButV293[^46] = false;
        allButV293[^47] = false;
        allButV293[^48] = false;
        allButV293[^49] = false;
        allButV293[^50] = false;
        allButV293[^51] = false;
        allButV293[^52] = false;
        allButV293[^53] = false;
        allButV293[^54] = false;
        allButV293[^55] = false;
        allButV293[^56] = false;
        allButV293[^57] = false;
        allButV293[^58] = false;
        allButV293[^59] = false;
        allButV293[^60] = false;
        allButV293[^61] = false;
        allButV293[^62] = false;
        allButV293[^63] = false;
        allButV293[^64] = false;
        allButV293[^65] = false;
        allButV293[^66] = false;
        allButV293[^67] = false;
        allButV293[^68] = false;
        allButV293[^69] = false;
        Assert.Equal(292, (int)map.Invoke(null, allButV293)!);

        var allButV292 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV292[^33] = false;
        allButV292[^34] = false;

        allButV292[^35] = false;
        allButV292[^37] = false;
        allButV292[^38] = false;
        allButV292[^39] = false;
        allButV292[^40] = false;
        allButV292[^41] = false;
        allButV292[^42] = false;
        allButV292[^43] = false;
        allButV292[^44] = false;
        allButV292[^45] = false;
        allButV292[^46] = false;
        allButV292[^47] = false;
        allButV292[^48] = false;
        allButV292[^49] = false;
        allButV292[^50] = false;
        allButV292[^51] = false;
        allButV292[^52] = false;
        allButV292[^53] = false;
        allButV292[^54] = false;
        allButV292[^55] = false;
        allButV292[^56] = false;
        allButV292[^57] = false;
        allButV292[^58] = false;
        allButV292[^59] = false;
        allButV292[^60] = false;
        allButV292[^61] = false;
        allButV292[^62] = false;
        allButV292[^63] = false;
        allButV292[^64] = false;
        allButV292[^65] = false;
        allButV292[^66] = false;
        allButV292[^67] = false;
        allButV292[^68] = false;
        allButV292[^69] = false;
        allButV292[^70] = false;
        Assert.Equal(291, (int)map.Invoke(null, allButV292)!);

        /* #9215: the V291 sentinel (the covering server index on the corrected hourly Query Store rollup) is the one before the last, so a store that has every
           sentinel but that one is a V290 store and maps to 290, not 291. Each sentinel below shifts one place from the end. */
        var allButV291 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV291[^33] = false;
        allButV291[^34] = false;
        allButV291[^35] = false;
        allButV291[^37] = false;
        allButV291[^38] = false;
        allButV291[^39] = false;
        allButV291[^40] = false;
        allButV291[^41] = false;
        allButV291[^42] = false;
        allButV291[^43] = false;
        allButV291[^44] = false;
        allButV291[^45] = false;
        allButV291[^46] = false;
        allButV291[^47] = false;
        allButV291[^48] = false;
        allButV291[^49] = false;
        allButV291[^50] = false;
        allButV291[^51] = false;
        allButV291[^52] = false;
        allButV291[^53] = false;
        allButV291[^54] = false;
        allButV291[^55] = false;
        allButV291[^56] = false;
        allButV291[^57] = false;
        allButV291[^58] = false;
        allButV291[^59] = false;
        allButV291[^60] = false;
        allButV291[^61] = false;
        allButV291[^62] = false;
        allButV291[^63] = false;
        allButV291[^64] = false;
        allButV291[^65] = false;
        allButV291[^66] = false;
        allButV291[^67] = false;
        allButV291[^68] = false;
        allButV291[^69] = false;
        allButV291[^70] = false;
        allButV291[^71] = false;
        Assert.Equal(290, (int)map.Invoke(null, allButV291)!);

        /* #9193: the V290 sentinel (the query_stats summary floor table) is the third from the end, so a store that has every sentinel but that one
           and V291's and V292's is a V289 store and maps to 289, not 290. Each sentinel below shifts one place from the end. */
        var allButV290 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV290[^33] = false;
        allButV290[^34] = false;
        allButV290[^35] = false;
        allButV290[^37] = false;
        allButV290[^38] = false;
        allButV290[^39] = false;
        allButV290[^40] = false;
        allButV290[^41] = false;
        allButV290[^42] = false;
        allButV290[^43] = false;
        allButV290[^44] = false;
        allButV290[^45] = false;
        allButV290[^46] = false;
        allButV290[^47] = false;
        allButV290[^48] = false;
        allButV290[^49] = false;
        allButV290[^50] = false;
        allButV290[^51] = false;
        allButV290[^52] = false;
        allButV290[^53] = false;
        allButV290[^54] = false;
        allButV290[^55] = false;
        allButV290[^56] = false;
        allButV290[^57] = false;
        allButV290[^58] = false;
        allButV290[^59] = false;
        allButV290[^60] = false;
        allButV290[^61] = false;
        allButV290[^62] = false;
        allButV290[^63] = false;
        allButV290[^64] = false;
        allButV290[^65] = false;
        allButV290[^66] = false;
        allButV290[^67] = false;
        allButV290[^68] = false;
        allButV290[^69] = false;
        allButV290[^70] = false;
        allButV290[^71] = false;
        allButV290[^72] = false;
        Assert.Equal(289, (int)map.Invoke(null, allButV290)!);

        var allButV289 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV289[^33] = false;
        allButV289[^34] = false;

        allButV289[^35] = false;
        allButV289[^37] = false;
        allButV289[^38] = false;
        allButV289[^39] = false;
        allButV289[^40] = false;
        allButV289[^41] = false;
        allButV289[^42] = false;
        allButV289[^43] = false;
        allButV289[^44] = false;
        allButV289[^45] = false;
        allButV289[^46] = false;
        allButV289[^47] = false;
        allButV289[^48] = false;
        allButV289[^49] = false;
        allButV289[^50] = false;
        allButV289[^51] = false;
        allButV289[^52] = false;
        allButV289[^53] = false;
        allButV289[^54] = false;
        allButV289[^55] = false;
        allButV289[^56] = false;
        allButV289[^57] = false;
        allButV289[^58] = false;
        allButV289[^59] = false;
        allButV289[^60] = false;
        allButV289[^61] = false;
        allButV289[^62] = false;
        allButV289[^63] = false;
        allButV289[^64] = false;
        allButV289[^65] = false;
        allButV289[^66] = false;
        allButV289[^67] = false;
        allButV289[^68] = false;
        allButV289[^69] = false;
        allButV289[^70] = false;
        allButV289[^71] = false;
        allButV289[^72] = false;
        allButV289[^73] = false;
        Assert.Equal(288, (int)map.Invoke(null, allButV289)!);

        var allButV288 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV288[^33] = false;
        allButV288[^34] = false;

        allButV288[^35] = false;
        allButV288[^37] = false;
        allButV288[^38] = false;
        allButV288[^39] = false;
        allButV288[^40] = false;
        allButV288[^41] = false;
        allButV288[^42] = false;
        allButV288[^43] = false;
        allButV288[^44] = false;
        allButV288[^45] = false;
        allButV288[^46] = false;
        allButV288[^47] = false;
        allButV288[^48] = false;
        allButV288[^49] = false;
        allButV288[^50] = false;
        allButV288[^51] = false;
        allButV288[^52] = false;
        allButV288[^53] = false;
        allButV288[^54] = false;
        allButV288[^55] = false;
        allButV288[^56] = false;
        allButV288[^57] = false;
        allButV288[^58] = false;
        allButV288[^59] = false;
        allButV288[^60] = false;
        allButV288[^61] = false;
        allButV288[^62] = false;
        allButV288[^63] = false;
        allButV288[^64] = false;
        allButV288[^65] = false;
        allButV288[^66] = false;
        allButV288[^67] = false;
        allButV288[^68] = false;
        allButV288[^69] = false;
        allButV288[^70] = false;
        allButV288[^71] = false;
        allButV288[^72] = false;
        allButV288[^73] = false;
        allButV288[^74] = false;
        Assert.Equal(287, (int)map.Invoke(null, allButV288)!);

        var allButV287 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV287[^33] = false;
        allButV287[^34] = false;

        allButV287[^35] = false;
        allButV287[^37] = false;
        allButV287[^38] = false;
        allButV287[^39] = false;
        allButV287[^40] = false;
        allButV287[^41] = false;
        allButV287[^42] = false;
        allButV287[^43] = false;
        allButV287[^44] = false;
        allButV287[^45] = false;
        allButV287[^46] = false;
        allButV287[^47] = false;
        allButV287[^48] = false;
        allButV287[^49] = false;
        allButV287[^50] = false;
        allButV287[^51] = false;
        allButV287[^52] = false;
        allButV287[^53] = false;
        allButV287[^54] = false;
        allButV287[^55] = false;
        allButV287[^56] = false;
        allButV287[^57] = false;
        allButV287[^58] = false;
        allButV287[^59] = false;
        allButV287[^60] = false;
        allButV287[^61] = false;
        allButV287[^62] = false;
        allButV287[^63] = false;
        allButV287[^64] = false;
        allButV287[^65] = false;
        allButV287[^66] = false;
        allButV287[^67] = false;
        allButV287[^68] = false;
        allButV287[^69] = false;
        allButV287[^70] = false;
        allButV287[^71] = false;
        allButV287[^72] = false;
        allButV287[^73] = false;
        allButV287[^74] = false;
        allButV287[^75] = false;
        Assert.Equal(286, (int)map.Invoke(null, allButV287)!);

        var allButV286 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV286[^33] = false;
        allButV286[^34] = false;

        allButV286[^35] = false;
        allButV286[^37] = false;
        allButV286[^38] = false;
        allButV286[^39] = false;
        allButV286[^40] = false;
        allButV286[^41] = false;
        allButV286[^42] = false;
        allButV286[^43] = false;
        allButV286[^44] = false;
        allButV286[^45] = false;
        allButV286[^46] = false;
        allButV286[^47] = false;
        allButV286[^48] = false;
        allButV286[^49] = false;
        allButV286[^50] = false;
        allButV286[^51] = false;
        allButV286[^52] = false;
        allButV286[^53] = false;
        allButV286[^54] = false;
        allButV286[^55] = false;
        allButV286[^56] = false;
        allButV286[^57] = false;
        allButV286[^58] = false;
        allButV286[^59] = false;
        allButV286[^60] = false;
        allButV286[^61] = false;
        allButV286[^62] = false;
        allButV286[^63] = false;
        allButV286[^64] = false;
        allButV286[^65] = false;
        allButV286[^66] = false;
        allButV286[^67] = false;
        allButV286[^68] = false;
        allButV286[^69] = false;
        allButV286[^70] = false;
        allButV286[^71] = false;
        allButV286[^72] = false;
        allButV286[^73] = false;
        allButV286[^74] = false;
        allButV286[^75] = false;
        allButV286[^76] = false;
        Assert.Equal(285, (int)map.Invoke(null, allButV286)!);

        var allButV285 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV285[^33] = false;
        allButV285[^34] = false;

        allButV285[^35] = false;
        allButV285[^37] = false;
        allButV285[^38] = false;
        allButV285[^39] = false;
        allButV285[^40] = false;
        allButV285[^41] = false;
        allButV285[^42] = false;
        allButV285[^43] = false;
        allButV285[^44] = false;
        allButV285[^45] = false;
        allButV285[^46] = false;
        allButV285[^47] = false;
        allButV285[^48] = false;
        allButV285[^49] = false;
        allButV285[^50] = false;
        allButV285[^51] = false;
        allButV285[^52] = false;
        allButV285[^53] = false;
        allButV285[^54] = false;
        allButV285[^55] = false;
        allButV285[^56] = false;
        allButV285[^57] = false;
        allButV285[^58] = false;
        allButV285[^59] = false;
        allButV285[^60] = false;
        allButV285[^61] = false;
        allButV285[^62] = false;
        allButV285[^63] = false;
        allButV285[^64] = false;
        allButV285[^65] = false;
        allButV285[^66] = false;
        allButV285[^67] = false;
        allButV285[^68] = false;
        allButV285[^69] = false;
        allButV285[^70] = false;
        allButV285[^71] = false;
        allButV285[^72] = false;
        allButV285[^73] = false;
        allButV285[^74] = false;
        allButV285[^75] = false;
        allButV285[^76] = false;
        allButV285[^77] = false;
        Assert.Equal(284, (int)map.Invoke(null, allButV285)!);

        var allButV284 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV284[^33] = false;
        allButV284[^34] = false;

        allButV284[^35] = false;
        allButV284[^37] = false;
        allButV284[^38] = false;
        allButV284[^39] = false;
        allButV284[^40] = false;
        allButV284[^41] = false;
        allButV284[^42] = false;
        allButV284[^43] = false;
        allButV284[^44] = false;
        allButV284[^45] = false;
        allButV284[^46] = false;
        allButV284[^47] = false;
        allButV284[^48] = false;
        allButV284[^49] = false;
        allButV284[^50] = false;
        allButV284[^51] = false;
        allButV284[^52] = false;
        allButV284[^53] = false;
        allButV284[^54] = false;
        allButV284[^55] = false;
        allButV284[^56] = false;
        allButV284[^57] = false;
        allButV284[^58] = false;
        allButV284[^59] = false;
        allButV284[^60] = false;
        allButV284[^61] = false;
        allButV284[^62] = false;
        allButV284[^63] = false;
        allButV284[^64] = false;
        allButV284[^65] = false;
        allButV284[^66] = false;
        allButV284[^67] = false;
        allButV284[^68] = false;
        allButV284[^69] = false;
        allButV284[^70] = false;
        allButV284[^71] = false;
        allButV284[^72] = false;
        allButV284[^73] = false;
        allButV284[^74] = false;
        allButV284[^75] = false;
        allButV284[^76] = false;
        allButV284[^77] = false;
        allButV284[^78] = false;
        Assert.Equal(283, (int)map.Invoke(null, allButV284)!);

        var allButV283 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV283[^33] = false;
        allButV283[^34] = false;

        allButV283[^35] = false;
        allButV283[^37] = false;
        allButV283[^38] = false;
        allButV283[^39] = false;
        allButV283[^40] = false;
        allButV283[^41] = false;
        allButV283[^42] = false;
        allButV283[^43] = false;
        allButV283[^44] = false;
        allButV283[^45] = false;
        allButV283[^46] = false;
        allButV283[^47] = false;
        allButV283[^48] = false;
        allButV283[^49] = false;
        allButV283[^50] = false;
        allButV283[^51] = false;
        allButV283[^52] = false;
        allButV283[^53] = false;
        allButV283[^54] = false;
        allButV283[^55] = false;
        allButV283[^56] = false;
        allButV283[^57] = false;
        allButV283[^58] = false;
        allButV283[^59] = false;
        allButV283[^60] = false;
        allButV283[^61] = false;
        allButV283[^62] = false;
        allButV283[^63] = false;
        allButV283[^64] = false;
        allButV283[^65] = false;
        allButV283[^66] = false;
        allButV283[^67] = false;
        allButV283[^68] = false;
        allButV283[^69] = false;
        allButV283[^70] = false;
        allButV283[^71] = false;
        allButV283[^72] = false;
        allButV283[^73] = false;
        allButV283[^74] = false;
        allButV283[^75] = false;
        allButV283[^76] = false;
        allButV283[^77] = false;
        allButV283[^78] = false;
        allButV283[^79] = false;
        Assert.Equal(282, (int)map.Invoke(null, allButV283)!);

        var allButV282 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV282[^33] = false;
        allButV282[^34] = false;

        allButV282[^35] = false;
        allButV282[^37] = false;
        allButV282[^38] = false;
        allButV282[^39] = false;
        allButV282[^40] = false;
        allButV282[^41] = false;
        allButV282[^42] = false;
        allButV282[^43] = false;
        allButV282[^44] = false;
        allButV282[^45] = false;
        allButV282[^46] = false;
        allButV282[^47] = false;
        allButV282[^48] = false;
        allButV282[^49] = false;
        allButV282[^50] = false;
        allButV282[^51] = false;
        allButV282[^52] = false;
        allButV282[^53] = false;
        allButV282[^54] = false;
        allButV282[^55] = false;
        allButV282[^56] = false;
        allButV282[^57] = false;
        allButV282[^58] = false;
        allButV282[^59] = false;
        allButV282[^60] = false;
        allButV282[^61] = false;
        allButV282[^62] = false;
        allButV282[^63] = false;
        allButV282[^64] = false;
        allButV282[^65] = false;
        allButV282[^66] = false;
        allButV282[^67] = false;
        allButV282[^68] = false;
        allButV282[^69] = false;
        allButV282[^70] = false;
        allButV282[^71] = false;
        allButV282[^72] = false;
        allButV282[^73] = false;
        allButV282[^74] = false;
        allButV282[^75] = false;
        allButV282[^76] = false;
        allButV282[^77] = false;
        allButV282[^78] = false;
        allButV282[^79] = false;
        allButV282[^80] = false;
        Assert.Equal(281, (int)map.Invoke(null, allButV282)!);

        var allButV281 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV281[^33] = false;
        allButV281[^34] = false;

        allButV281[^35] = false;
        allButV281[^37] = false;
        allButV281[^38] = false;
        allButV281[^39] = false;
        allButV281[^40] = false;
        allButV281[^41] = false;
        allButV281[^42] = false;
        allButV281[^43] = false;
        allButV281[^44] = false;
        allButV281[^45] = false;
        allButV281[^46] = false;
        allButV281[^47] = false;
        allButV281[^48] = false;
        allButV281[^49] = false;
        allButV281[^50] = false;
        allButV281[^51] = false;
        allButV281[^52] = false;
        allButV281[^53] = false;
        allButV281[^54] = false;
        allButV281[^55] = false;
        allButV281[^56] = false;
        allButV281[^57] = false;
        allButV281[^58] = false;
        allButV281[^59] = false;
        allButV281[^60] = false;
        allButV281[^61] = false;
        allButV281[^62] = false;
        allButV281[^63] = false;
        allButV281[^64] = false;
        allButV281[^65] = false;
        allButV281[^66] = false;
        allButV281[^67] = false;
        allButV281[^68] = false;
        allButV281[^69] = false;
        allButV281[^70] = false;
        allButV281[^71] = false;
        allButV281[^72] = false;
        allButV281[^73] = false;
        allButV281[^74] = false;
        allButV281[^75] = false;
        allButV281[^76] = false;
        allButV281[^77] = false;
        allButV281[^78] = false;
        allButV281[^79] = false;
        allButV281[^80] = false;
        allButV281[^81] = false;
        Assert.Equal(280, (int)map.Invoke(null, allButV281)!);

        var allButV280 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV280[^33] = false;
        allButV280[^34] = false;

        allButV280[^35] = false;
        allButV280[^37] = false;
        allButV280[^38] = false;
        allButV280[^39] = false;
        allButV280[^40] = false;
        allButV280[^41] = false;
        allButV280[^42] = false;
        allButV280[^43] = false;
        allButV280[^44] = false;
        allButV280[^45] = false;
        allButV280[^46] = false;
        allButV280[^47] = false;
        allButV280[^48] = false;
        allButV280[^49] = false;
        allButV280[^50] = false;
        allButV280[^51] = false;
        allButV280[^52] = false;
        allButV280[^53] = false;
        allButV280[^54] = false;
        allButV280[^55] = false;
        allButV280[^56] = false;
        allButV280[^57] = false;
        allButV280[^58] = false;
        allButV280[^59] = false;
        allButV280[^60] = false;
        allButV280[^61] = false;
        allButV280[^62] = false;
        allButV280[^63] = false;
        allButV280[^64] = false;
        allButV280[^65] = false;
        allButV280[^66] = false;
        allButV280[^67] = false;
        allButV280[^68] = false;
        allButV280[^69] = false;
        allButV280[^70] = false;
        allButV280[^71] = false;
        allButV280[^72] = false;
        allButV280[^73] = false;
        allButV280[^74] = false;
        allButV280[^75] = false;
        allButV280[^76] = false;
        allButV280[^77] = false;
        allButV280[^78] = false;
        allButV280[^79] = false;
        allButV280[^80] = false;
        allButV280[^81] = false;
        allButV280[^82] = false;
        Assert.Equal(279, (int)map.Invoke(null, allButV280)!);

        var allButV279 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV279[^33] = false;
        allButV279[^34] = false;

        allButV279[^35] = false;
        allButV279[^37] = false;
        allButV279[^38] = false;
        allButV279[^39] = false;
        allButV279[^40] = false;
        allButV279[^41] = false;
        allButV279[^42] = false;
        allButV279[^43] = false;
        allButV279[^44] = false;
        allButV279[^45] = false;
        allButV279[^46] = false;
        allButV279[^47] = false;
        allButV279[^48] = false;
        allButV279[^49] = false;
        allButV279[^50] = false;
        allButV279[^51] = false;
        allButV279[^52] = false;
        allButV279[^53] = false;
        allButV279[^54] = false;
        allButV279[^55] = false;
        allButV279[^56] = false;
        allButV279[^57] = false;
        allButV279[^58] = false;
        allButV279[^59] = false;
        allButV279[^60] = false;
        allButV279[^61] = false;
        allButV279[^62] = false;
        allButV279[^63] = false;
        allButV279[^64] = false;
        allButV279[^65] = false;
        allButV279[^66] = false;
        allButV279[^67] = false;
        allButV279[^68] = false;
        allButV279[^69] = false;
        allButV279[^70] = false;
        allButV279[^71] = false;
        allButV279[^72] = false;
        allButV279[^73] = false;
        allButV279[^74] = false;
        allButV279[^75] = false;
        allButV279[^76] = false;
        allButV279[^77] = false;
        allButV279[^78] = false;
        allButV279[^79] = false;
        allButV279[^80] = false;
        allButV279[^81] = false;
        allButV279[^82] = false;
        allButV279[^83] = false;
        Assert.Equal(278, (int)map.Invoke(null, allButV279)!);

        var allButV278 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV278[^33] = false;
        allButV278[^34] = false;

        allButV278[^35] = false;
        allButV278[^37] = false;
        allButV278[^38] = false;
        allButV278[^39] = false;
        allButV278[^40] = false;
        allButV278[^41] = false;
        allButV278[^42] = false;
        allButV278[^43] = false;
        allButV278[^44] = false;
        allButV278[^45] = false;
        allButV278[^46] = false;
        allButV278[^47] = false;
        allButV278[^48] = false;
        allButV278[^49] = false;
        allButV278[^50] = false;
        allButV278[^51] = false;
        allButV278[^52] = false;
        allButV278[^53] = false;
        allButV278[^54] = false;
        allButV278[^55] = false;
        allButV278[^56] = false;
        allButV278[^57] = false;
        allButV278[^58] = false;
        allButV278[^59] = false;
        allButV278[^60] = false;
        allButV278[^61] = false;
        allButV278[^62] = false;
        allButV278[^63] = false;
        allButV278[^64] = false;
        allButV278[^65] = false;
        allButV278[^66] = false;
        allButV278[^67] = false;
        allButV278[^68] = false;
        allButV278[^69] = false;
        allButV278[^70] = false;
        allButV278[^71] = false;
        allButV278[^72] = false;
        allButV278[^73] = false;
        allButV278[^74] = false;
        allButV278[^75] = false;
        allButV278[^76] = false;
        allButV278[^77] = false;
        allButV278[^78] = false;
        allButV278[^79] = false;
        allButV278[^80] = false;
        allButV278[^81] = false;
        allButV278[^82] = false;
        allButV278[^83] = false;
        allButV278[^84] = false;
        Assert.Equal(277, (int)map.Invoke(null, allButV278)!);

        var allButV277 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV277[^33] = false;
        allButV277[^34] = false;

        allButV277[^35] = false;
        allButV277[^37] = false;
        allButV277[^38] = false;
        allButV277[^39] = false;
        allButV277[^40] = false;
        allButV277[^41] = false;
        allButV277[^42] = false;
        allButV277[^43] = false;
        allButV277[^44] = false;
        allButV277[^45] = false;
        allButV277[^46] = false;
        allButV277[^47] = false;
        allButV277[^48] = false;
        allButV277[^49] = false;
        allButV277[^50] = false;
        allButV277[^51] = false;
        allButV277[^52] = false;
        allButV277[^53] = false;
        allButV277[^54] = false;
        allButV277[^55] = false;
        allButV277[^56] = false;
        allButV277[^57] = false;
        allButV277[^58] = false;
        allButV277[^59] = false;
        allButV277[^60] = false;
        allButV277[^61] = false;
        allButV277[^62] = false;
        allButV277[^63] = false;
        allButV277[^64] = false;
        allButV277[^65] = false;
        allButV277[^66] = false;
        allButV277[^67] = false;
        allButV277[^68] = false;
        allButV277[^69] = false;
        allButV277[^70] = false;
        allButV277[^71] = false;
        allButV277[^72] = false;
        allButV277[^73] = false;
        allButV277[^74] = false;
        allButV277[^75] = false;
        allButV277[^76] = false;
        allButV277[^77] = false;
        allButV277[^78] = false;
        allButV277[^79] = false;
        allButV277[^80] = false;
        allButV277[^81] = false;
        allButV277[^82] = false;
        allButV277[^83] = false;
        allButV277[^84] = false;
        allButV277[^85] = false;
        Assert.Equal(276, (int)map.Invoke(null, allButV277)!);

        var allButV276 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV276[^33] = false;
        allButV276[^34] = false;

        allButV276[^35] = false;
        allButV276[^37] = false;
        allButV276[^38] = false;
        allButV276[^39] = false;
        allButV276[^40] = false;
        allButV276[^41] = false;
        allButV276[^42] = false;
        allButV276[^43] = false;
        allButV276[^44] = false;
        allButV276[^45] = false;
        allButV276[^46] = false;
        allButV276[^47] = false;
        allButV276[^48] = false;
        allButV276[^49] = false;
        allButV276[^50] = false;
        allButV276[^51] = false;
        allButV276[^52] = false;
        allButV276[^53] = false;
        allButV276[^54] = false;
        allButV276[^55] = false;
        allButV276[^56] = false;
        allButV276[^57] = false;
        allButV276[^58] = false;
        allButV276[^59] = false;
        allButV276[^60] = false;
        allButV276[^61] = false;
        allButV276[^62] = false;
        allButV276[^63] = false;
        allButV276[^64] = false;
        allButV276[^65] = false;
        allButV276[^66] = false;
        allButV276[^67] = false;
        allButV276[^68] = false;
        allButV276[^69] = false;
        allButV276[^70] = false;
        allButV276[^71] = false;
        allButV276[^72] = false;
        allButV276[^73] = false;
        allButV276[^74] = false;
        allButV276[^75] = false;
        allButV276[^76] = false;
        allButV276[^77] = false;
        allButV276[^78] = false;
        allButV276[^79] = false;
        allButV276[^80] = false;
        allButV276[^81] = false;
        allButV276[^82] = false;
        allButV276[^83] = false;
        allButV276[^84] = false;
        allButV276[^85] = false;
        allButV276[^86] = false;
        Assert.Equal(275, (int)map.Invoke(null, allButV276)!);

        var allButV275 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV275[^33] = false;
        allButV275[^34] = false;

        allButV275[^35] = false;
        allButV275[^37] = false;
        allButV275[^38] = false;
        allButV275[^39] = false;
        allButV275[^40] = false;
        allButV275[^41] = false;
        allButV275[^42] = false;
        allButV275[^43] = false;
        allButV275[^44] = false;
        allButV275[^45] = false;
        allButV275[^46] = false;
        allButV275[^47] = false;
        allButV275[^48] = false;
        allButV275[^49] = false;
        allButV275[^50] = false;
        allButV275[^51] = false;
        allButV275[^52] = false;
        allButV275[^53] = false;
        allButV275[^54] = false;
        allButV275[^55] = false;
        allButV275[^56] = false;
        allButV275[^57] = false;
        allButV275[^58] = false;
        allButV275[^59] = false;
        allButV275[^60] = false;
        allButV275[^61] = false;
        allButV275[^62] = false;
        allButV275[^63] = false;
        allButV275[^64] = false;
        allButV275[^65] = false;
        allButV275[^66] = false;
        allButV275[^67] = false;
        allButV275[^68] = false;
        allButV275[^69] = false;
        allButV275[^70] = false;
        allButV275[^71] = false;
        allButV275[^72] = false;
        allButV275[^73] = false;
        allButV275[^74] = false;
        allButV275[^75] = false;
        allButV275[^76] = false;
        allButV275[^77] = false;
        allButV275[^78] = false;
        allButV275[^79] = false;
        allButV275[^80] = false;
        allButV275[^81] = false;
        allButV275[^82] = false;
        allButV275[^83] = false;
        allButV275[^84] = false;
        allButV275[^85] = false;
        allButV275[^86] = false;
        allButV275[^87] = false;
        Assert.Equal(274, (int)map.Invoke(null, allButV275)!);

        var allButV274 = Enumerable.Repeat((object)true, map.GetParameters().Length).ToArray();
        allButV274[^33] = false;
        allButV274[^34] = false;

        allButV274[^35] = false;
        allButV274[^37] = false;
        allButV274[^38] = false;
        allButV274[^39] = false;
        allButV274[^40] = false;
        allButV274[^41] = false;
        allButV274[^42] = false;
        allButV274[^43] = false;
        allButV274[^44] = false;
        allButV274[^45] = false;
        allButV274[^46] = false;
        allButV274[^47] = false;
        allButV274[^48] = false;
        allButV274[^49] = false;
        allButV274[^50] = false;
        allButV274[^51] = false;
        allButV274[^52] = false;
        allButV274[^53] = false;
        allButV274[^54] = false;
        allButV274[^55] = false;
        allButV274[^56] = false;
        allButV274[^57] = false;
        allButV274[^58] = false;
        allButV274[^59] = false;
        allButV274[^60] = false;
        allButV274[^61] = false;
        allButV274[^62] = false;
        allButV274[^63] = false;
        allButV274[^64] = false;
        allButV274[^65] = false;
        allButV274[^66] = false;
        allButV274[^67] = false;
        allButV274[^68] = false;
        allButV274[^69] = false;
        allButV274[^70] = false;
        allButV274[^71] = false;
        allButV274[^72] = false;
        allButV274[^73] = false;
        allButV274[^74] = false;
        allButV274[^75] = false;
        allButV274[^76] = false;
        allButV274[^77] = false;
        allButV274[^78] = false;
        allButV274[^79] = false;
        allButV274[^80] = false;
        allButV274[^81] = false;
        allButV274[^82] = false;
        allButV274[^83] = false;
        allButV274[^84] = false;
        allButV274[^85] = false;
        allButV274[^86] = false;
        allButV274[^87] = false;
        allButV274[^88] = false;
        Assert.Equal(273, (int)map.Invoke(null, allButV274)!);

        /* Probe row width vs mapper arity is not checked HERE, and the reason it was left to the live probes
           was that one ordinal is legitimately a compound (two EXISTS OR-ed), so counting the token EXISTS
           lies — it reads one high. That is true of token counting and not of the seam: counting top-level
           select items by PAREN DEPTH is immune to the compound, because the nested EXISTS sit inside
           parentheses. StoreSchemaProbe_ColumnCount_MatchesTheMapArity below does that, so the seam is now
           pinned at build time rather than only on a real store. */
    }

    /// <summary>
    /// The probe SQL's column count must equal <see cref="ViewerDataService.MapProbedSchemaVersion"/>'s
    /// parameter count, because <c>GetStoreSchemaVersionAsync</c> reads them positionally.
    ///
    /// <para><b>Nothing else catches this.</b> Add a sentinel to the SQL and forget the parameter and the
    /// last column is silently ignored — a fully-migrated store reports one rung short and the viewer refuses
    /// a healthy store. Add the parameter and forget the SQL column and
    /// <c>reader.GetBoolean(n)</c> throws IndexOutOfRange at connect time. Both are runtime-only against a
    /// live store, both are invisible to every other test here (the arity test above builds its arguments
    /// from the signature, so it agrees with itself either way), and the second one is the same class of
    /// ordinal-drift defect that a live-target review had to find by hand.</para>
    ///
    /// <para>Top-level select items are counted by paren depth rather than by counting the string
    /// <c>EXISTS</c>: the V22/V23 composite column contains two nested <c>EXISTS</c> of its own, so a naive
    /// substring count reads one HIGHER than the select list actually is. Paren depth is immune, because the
    /// nested pair sits inside parentheses — which is why this can be pinned at build time at all.</para>
    ///
    /// <para><b><c>/* */</c> comments are stripped before counting, and that is load-bearing.</b> A comma
    /// inside a comment sits at paren depth zero and is indistinguishable from a select-item separator, so
    /// one explanatory sentence in the probe SQL silently inflates the count and fails this test for a
    /// reason that has nothing to do with the arity it exists to protect. V95 (#2599) hit exactly that.
    /// The sentinels are the part worth commenting — the test must not tax anyone for doing it.</para>
    /// </summary>
    [Fact]
    public void StoreSchemaProbe_ColumnCount_MatchesTheMapArity()
    {
        var sql = System.Text.RegularExpressions.Regex.Replace(
            ViewerDataService.StoreSchemaProbeSql,
            @"/\*.*?\*/",
            " ",
            System.Text.RegularExpressions.RegexOptions.Singleline);

        var selectAt = sql.IndexOf("SELECT", StringComparison.Ordinal);
        Assert.True(selectAt >= 0, "the probe must be a SELECT");

        var depth = 0;
        var columns = 1;
        foreach (var c in sql.AsSpan(selectAt + "SELECT".Length))
        {
            if (c == '(') depth++;
            else if (c == ')') depth--;
            else if (c == ',' && depth == 0) columns++;
        }

        var parameters = typeof(ViewerDataService)
            .GetMethod(
                nameof(ViewerDataService.MapProbedSchemaVersion),
                System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic
                | System.Reflection.BindingFlags.Public)!
            .GetParameters().Length;

        Assert.Equal(parameters, columns);
    }
}

/// <summary>
/// The write-executor schema-skew translation (finding B2): a control-plane write against a lagging store
/// throws Postgres 42703 (undefined_column) / 42P01 (undefined_table); the executors translate both into a
/// <see cref="ViewerSchemaSkewException"/> the callers surface like the read-only exception, instead of a raw
/// "column ... does not exist" error.
/// </summary>
public sealed class ViewerSchemaSkewTests
{
    [Fact]
    public void SchemaSkewSqlStates_AreTheUndefinedColumnAndTableStates()
    {
        Assert.Equal("42703", ViewerDataService.UndefinedColumnSqlState);
        Assert.Equal("42P01", ViewerDataService.UndefinedTableSqlState);
    }

    [Fact]
    public void ViewerSchemaSkewException_NamesTheRequiredVersion_AndTheServiceRemedy()
    {
        var ex = new ViewerSchemaSkewException(new InvalidOperationException("42703"));

        Assert.Contains($"v{ViewerDataService.RequiredStoreSchemaVersion}", ex.Message, StringComparison.Ordinal);
        Assert.Contains("Darling service", ex.Message, StringComparison.Ordinal);
        Assert.Contains("migrate", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal("42703", ex.InnerException?.Message);
    }
}

/// <summary>
/// Distinguishing an unreachable store from a read-only seat (finding B3): a connection-level failure
/// (service down, wrong host/port) is a <see cref="ViewerStoreUnreachableException"/> with its own message,
/// NOT a false read-only verdict; a server error RESPONSE (a PostgresException) means the store is reachable.
/// </summary>
public sealed class ViewerStoreUnreachableTests
{
    [Fact]
    public void ViewerStoreUnreachableException_AsksWhetherTheServiceIsRunning_AndNamesDarlingJson()
    {
        var ex = new ViewerStoreUnreachableException(new InvalidOperationException("connection refused"));

        Assert.Contains("Darling service", ex.Message, StringComparison.Ordinal);
        Assert.Contains("darling.json", ex.Message, StringComparison.Ordinal);
        Assert.Equal("connection refused", ex.InnerException?.Message);

        /* #2117 finding 2: the message itself carries the underlying error's first line — the swallowed
           detail cost a field operator hours, and the fixed prose alone reads identically for a TLS chain
           rejection, a wrong password, a pg_hba refusal, and a dead host. */
        Assert.Contains("Underlying error: connection refused", ex.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The surfaced first line is trimmed of the CR a CRLF-raised exception leaves behind (Windows is
    /// exactly where this fix is aimed), and only the FIRST line is taken — a multi-line inner message
    /// must not flood the one-line status surface.
    /// </summary>
    [Fact]
    public void ViewerStoreUnreachableException_SurfacesTheFirstLineOnly_WithNoTrailingCarriageReturn()
    {
        var ex = new ViewerStoreUnreachableException(new InvalidOperationException("boom\r\nmore detail\r\neven more"));

        Assert.Contains("Underlying error: boom", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("boom\r", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("more detail", ex.Message, StringComparison.Ordinal);

        /* And a null inner message degrades to the explicit placeholder, never a crash. */
        Assert.Contains("Underlying error: (none)", new ViewerStoreUnreachableException(null!).Message, StringComparison.Ordinal);
    }

    [Fact]
    public void IsConnectionFailure_TrueForConnectLevelFailures_FalseForServerResponses()
    {
        /* Connection-level failures — the server was never reached. */
        Assert.True(ViewerDataService.IsConnectionFailure(new NpgsqlException("could not connect")));
        Assert.True(ViewerDataService.IsConnectionFailure(new System.Net.Sockets.SocketException()));
        Assert.True(ViewerDataService.IsConnectionFailure(new TimeoutException()));

        /* A PostgresException is a server RESPONSE (carries a SQLSTATE) — the store IS reachable. */
        var serverResponse = new PostgresException("permission denied", "ERROR", "ERROR", "42501");
        Assert.False(ViewerDataService.IsConnectionFailure(serverResponse));

        /* An unrelated exception is not a connection failure either. */
        Assert.False(ViewerDataService.IsConnectionFailure(new InvalidOperationException()));
    }
}

/// <summary>
/// The read-only viewer's per-section Settings degradation (darling-network-endpoints D7): a read-only
/// <c>viewer</c> role is column-denied the secret columns of <c>config_notification</c> and
/// <c>config_monitored_servers</c>, so those reads fall back to secret-free projections, and the Settings load
/// reads each section independently so one 42501 never blanks the rest.
/// </summary>
public sealed class ViewerReadOnlyDegradationTests
{
    [Fact]
    public void NotificationSelectNoSecretSql_OmitsTheCarvedSecrets_KeepsTheNonSecretColumns()
    {
        var noSecret = ViewerDataService.NotificationSelectNoSecretSql;

        /* The four carved secret columns the viewer role loses SELECT on (#1262). */
        Assert.DoesNotContain("smtp_encrypted_password", noSecret, StringComparison.Ordinal);
        Assert.DoesNotContain("smtp_username", noSecret, StringComparison.Ordinal);
        Assert.DoesNotContain("teams_url", noSecret, StringComparison.Ordinal);
        Assert.DoesNotContain("slack_url", noSecret, StringComparison.Ordinal);

        /* The non-secret fields the read-only Settings window still prefills. */
        Assert.Contains("smtp_host", noSecret, StringComparison.Ordinal);
        Assert.Contains("smtp_from_address", noSecret, StringComparison.Ordinal);
        Assert.Contains("teams_proxy", noSecret, StringComparison.Ordinal);
        Assert.Contains("slack_proxy", noSecret, StringComparison.Ordinal);
        Assert.Contains("FROM config_notification WHERE id = 1", noSecret, StringComparison.Ordinal);
    }

    [Fact]
    public void NotificationSelectSql_FullProjection_StillCarriesTheSecrets_ForAWritableSeat()
    {
        /* The admin/owner seat still reads the secrets to prefill the SMTP password + webhook URLs. */
        var full = ViewerDataService.NotificationSelectSql;
        Assert.Contains("smtp_encrypted_password", full, StringComparison.Ordinal);
        Assert.Contains("smtp_username", full, StringComparison.Ordinal);
        Assert.Contains("teams_url", full, StringComparison.Ordinal);
        Assert.Contains("slack_url", full, StringComparison.Ordinal);
    }

    [Fact]
    public void MonitoredServerByIdNoSecretSql_OmitsEncryptedPassword_ButKeepsTheByIdFilter()
    {
        var noSecret = ViewerDataService.MonitoredServerByIdNoSecretSql;
        Assert.DoesNotContain("encrypted_password", noSecret, StringComparison.Ordinal);
        Assert.Contains("WHERE server_id = $1", noSecret, StringComparison.Ordinal);

        /* The full by-id read (an admin action) still selects the DPAPI blob for the password box. */
        Assert.Contains("encrypted_password", ViewerDataService.MonitoredServerByIdSql, StringComparison.Ordinal);
        Assert.Contains("WHERE server_id = $1", ViewerDataService.MonitoredServerByIdSql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ReadStoreSectionsAsync_NotificationThrows42501_DoesNotBlankTheOtherSections()
    {
        var alert = AlertSettingsRow.Defaults();
        var service = new ServiceConfigRow();

        var sections = await SettingsWindow.ReadStoreSectionsAsync(
            () => Task.FromResult<AlertSettingsRow?>(alert),
            () => Task.FromException<NotificationRow?>(
                new PostgresException("permission denied for table config_notification", "ERROR", "ERROR", "42501")),
            () => Task.FromResult<ServiceConfigRow?>(service));

        /* The notification section degrades to null (its defaults stand); the OTHER two survive intact. */
        Assert.Same(alert, sections.Alert);
        Assert.Null(sections.Notification);
        Assert.Same(service, sections.Service);
    }

    [Fact]
    public async Task ReadStoreSectionsAsync_AllSucceed_ReturnsAllThreeSections()
    {
        var alert = AlertSettingsRow.Defaults();
        var notify = NotificationRow.Defaults();
        var service = new ServiceConfigRow();

        var sections = await SettingsWindow.ReadStoreSectionsAsync(
            () => Task.FromResult<AlertSettingsRow?>(alert),
            () => Task.FromResult<NotificationRow?>(notify),
            () => Task.FromResult<ServiceConfigRow?>(service));

        Assert.Same(alert, sections.Alert);
        Assert.Same(notify, sections.Notification);
        Assert.Same(service, sections.Service);
    }

    [Fact]
    public async Task ReadStoreSectionsAsync_Cancellation_Propagates()
    {
        /* A genuine cancellation is NOT swallowed as a degraded section — it propagates. */
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            SettingsWindow.ReadStoreSectionsAsync(
                () => Task.FromResult<AlertSettingsRow?>(AlertSettingsRow.Defaults()),
                () => Task.FromException<NotificationRow?>(new OperationCanceledException()),
                () => Task.FromResult<ServiceConfigRow?>(new ServiceConfigRow())));
    }
}

/// <summary>
/// Pins the connection-timeout application (the formerly-dead <c>ConnectionTimeoutSeconds</c> knob): the viewer's
/// preference is applied to the store connection string as Npgsql's connect <c>Timeout</c> — set on the
/// managed-derived string (which carries none) and appended to a BYO string only when the operator did not
/// already specify one. Pure string logic (no live Postgres), the same discipline as the SQL-const pins.
/// </summary>
public sealed class ViewerConnectionTimeoutTests
{
    [Fact]
    public void ApplyConnectionTimeout_ManagedStyleStringWithoutTimeout_SetsThePreference()
    {
        /* The managed-derived shape (DarlingManagedPostgres): no Timeout key, so the preference is applied. */
        const string managed =
            "Host=127.0.0.1;Port=5641;Username=admin;Password=secret;Database=darling;Search Path=collect,config,public";

        var result = ViewerDataService.ApplyConnectionTimeout(managed, 42);

        var builder = new NpgsqlConnectionStringBuilder(result);
        Assert.Equal(42, builder.Timeout);
        /* Every other setting is preserved. */
        Assert.Equal("127.0.0.1", builder.Host);
        Assert.Equal(5641, builder.Port);
        Assert.Equal("darling", builder.Database);
        /* Search Path is the load-bearing one: it resolves the bare table names to the collect/config schemas
           on every connection, so a query would silently break if this ever went back to emitting through a
           builder round trip instead of appending to the caller's own string (round-1 review on #4285's PR).
           Pin that it survives verbatim. */
        Assert.Equal("collect,config,public", builder.SearchPath);
    }

    [Fact]
    public void ApplyConnectionTimeout_ByoStringWithoutTimeout_AppendsThePreference()
    {
        var result = ViewerDataService.ApplyConnectionTimeout("Host=db.corp;Port=5432;Database=darling", 30);

        var builder = new NpgsqlConnectionStringBuilder(result);
        Assert.Equal(30, builder.Timeout);
        Assert.Equal("db.corp", builder.Host);
    }

    [Fact]
    public void ApplyConnectionTimeout_ByoStringWithExplicitTimeout_LeavesTheOperatorsValue()
    {
        /* The operator's explicit Timeout in a BYO connection string wins — the preference must not override it. */
        var result = ViewerDataService.ApplyConnectionTimeout("Host=db.corp;Database=darling;Timeout=25", 5);

        Assert.Equal(25, new NpgsqlConnectionStringBuilder(result).Timeout);
    }

    [Fact]
    public void ApplyConnectionTimeout_DetectsAnExistingTimeoutCaseInsensitively()
    {
        /* A lowercase keyword still counts as "already specified" (connection-string keys are case-insensitive). */
        var result = ViewerDataService.ApplyConnectionTimeout("Host=db.corp;Database=darling;timeout=25", 5);

        Assert.Equal(25, new NpgsqlConnectionStringBuilder(result).Timeout);
    }
}
