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
using System.Linq;
using System.Net.NetworkInformation;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>The parsed command line of <c>--diagnostics-bundle</c>.</summary>
internal sealed record DiagnosticsBundleOptions(
    string OutputPath, int Hours, string? ServerName, string? LogDirectory, string? ConfigPath, bool Force, string? AliasMapPath,
    bool IncludeLogText = false);

/// <summary>One section as read, before aliasing.</summary>
internal sealed record BundleSection(string Name, JsonNode? Node, bool Failed, Func<JsonNode?, JsonNode?>? AfterAlias = null);

/// <summary>
/// The diagnostics bundle (#5097): one aliased JSON file a user can attach to a bug report. Each section is read through
/// the MCP reader that serves the same data. Every name the verb can learn is replaced by an ordinal alias, secrets are
/// redacted, and <see cref="BundleAliaser.Finish"/> proves it before one byte is written: a leak means exit 5 and no file.
/// </summary>
internal static class DiagnosticsBundle
{
    /// <summary>The format version in the manifest.</summary>
    internal const int FormatVersion = 1;

    internal const int DefaultHours = 24;
    internal const int MaxHours = 168;
    internal const int TotalCapBytes = 4 * 1024 * 1024;
    internal const int DefaultSectionBudgetBytes = 128 * 1024;
    internal const int HealthFanOutBudgetBytes = 768 * 1024;
    internal const int SectionTimeoutSeconds = 60;

    /// <summary>The line the alias-map file starts with.</summary>
    internal const string AliasMapWarning = "DO NOT ATTACH: this file maps the aliases in a diagnostics bundle back to real names.";

    internal static readonly JsonSerializerOptions WriteOptions = new() { WriteIndented = true, Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    /// <summary>The byte budget of each named section; any other section gets <see cref="DefaultSectionBudgetBytes"/>.</summary>
    internal static readonly IReadOnlyDictionary<string, int> SectionBudgets = new Dictionary<string, int>(StringComparer.Ordinal)
    {
        ["collection"] = 1024 * 1024,
        ["slow_reads"] = 1024 * 1024,
        ["service_log"] = 768 * 1024,
        ["store_statements"] = 512 * 1024,
        ["store_log"] = 256 * 1024,
    };

    /// <summary>
    /// The DarlingConfig properties the <c>config_shape</c> section reads, as <c>Type.Property</c>. A property in neither this
    /// list nor <see cref="ConfigShapeExcluded"/> fails a reflection test, so a new setting is classified before it can reach a
    /// bundle.
    /// </summary>
    internal static readonly string[] ConfigShapeProjected =
    {
        "DarlingConfig.Postgres", "DarlingConfig.Servers", "DarlingConfig.AzureMonitor", "AzureMonitorConfig.Credential", "AzureMonitorConfig.AllowedAzureSubscriptions", "MonitoredServer.AzureResourceId", "DarlingConfig.GoogleCloud", "GoogleCloudConfig.CredentialFile", "GoogleCloudConfig.AllowedProjects", "MonitoredServer.GoogleResourceName", "MonitoredServer.PatroniUrls", "DarlingConfig.Analyzer", "DarlingConfig.CapturePlans",
        "DarlingConfig.Mcp", "DarlingConfig.Web", "DarlingConfig.Reads", "ReadsConfig.MaxHeavyReads", "DarlingConfig.QueryStatsDeferredPlanFetch", "DarlingConfig.QueryTextTrigramIndexEnabled", "DarlingConfig.QueryStoreTextTrigramIndexEnabled", "DarlingConfig.ProcedureStatsDeferredPlanFetch", "PostgresConfig.Managed", "PostgresConfig.ConnectionString",
        "PostgresConfig.Network", "McpConfig.Enabled", "McpConfig.Network", "McpConfig.AllowWrites", "McpConfig.AllowServerAdmin", "McpConfig.AllowInvestigations", "McpConfig.AllowAgentMuteRules", "McpConfig.AllowEvents", "McpConfig.AllowWindowsAuthOverUnverifiedTls", "McpConfig.DataDetail", "McpConfig.AllowTokenlessLoopback", "McpConfig.RequestTimingLog", "McpConfig.PersonalTokens", "WebConfig.Enabled", "WebConfig.Network", "WebConfig.AllowTokenlessLoopback", "WebConfig.AllowAdminWrites", "WebConfig.AllowWindowsAuthOverUnverifiedTls",
        /* #8184: the health port is projected as its on/off flag, like mcp_enabled; its port and address stay out, like McpConfig.Port. */
        "DarlingConfig.Health", "HealthConfig.Enabled",
        /* #9013: the metrics port is projected as its on/off flag only; its port, address, token and allowFrom stay out. */
        "DarlingConfig.Metrics", "MetricsConfig.Enabled",
        "MonitoredServer.Engine", "MonitoredServer.AlertDeliveryModeOverride",
    };

    /// <summary>The properties deliberately not projected: tuning numbers, free text, hosts, names and secrets.</summary>
    internal static readonly string[] ConfigShapeExcluded =
    {
        "DarlingConfig.QueryStoreBackfillEnabled",
        "DarlingConfig.QueryStoreTextBudgetMb",
        "DarlingConfig.QueryStoreFetchTopN",
        "DarlingConfig.PlanContentRetentionDays",
        "DarlingConfig.ComposeStatementTimeoutSeconds",
        "DarlingConfig.PlanXmlCompression",
        "DarlingConfig.MaxConcurrentSweeps",
        "DarlingConfig.CollectSchemaChangeEvents",
        "DarlingConfig.RawChunkIntervalReconcileEnabled", "DarlingConfig.DailySummaryWarmerEnabled",
        "DarlingConfig.ProcedureStatsPlanCycleInterval",
        "DarlingConfig.StoreHealthSizesIntervalMinutes",
        "DarlingConfig.XeRingBufferMaxEvents",
        "DarlingConfig.SchemaFullReadDays",
        "DarlingConfig.Alerts",
        "DarlingConfig.Smtp",
        "DarlingConfig.Webhooks",
        "DarlingConfig.NotificationRoutes",
        "DarlingConfig.Analysis",
        "DarlingConfig.ForcePlanBot",
        "DarlingConfig.Peers",
        "DarlingConfig.Heartbeat",
        /* #10531: a tuning number, the guardrail's CPU tolerance, which get_headroom_projection reports beside the guardrail. */
        "DarlingConfig.PerfCast",
        /* #6840: the front door's block holds every store's address and access token. */
        "DarlingConfig.FrontDoor",
        /* #8006: only a file: path or env: name, but it says where the password key lives, and the bundle never needs it. */
        "DarlingConfig.PasswordKey",
        "PostgresConfig.WebConnectionString",
        "PostgresConfig.McpConnectionString",
        "PostgresConfig.Port",
        "PostgresConfig.DataDirectory",
        "PostgresConfig.ConnectAs",
        "McpConfig.Port",
        /* #6542: named MCP tokens hold token names and secrets; the bundle shows only whether the legacy network block exists. */
        "McpConfig.Tokens",
        "WebConfig.Port",
        "HealthConfig.Port",
        "HealthConfig.Listen",
        "MetricsConfig.Port",
        "MetricsConfig.Listen",
        "MetricsConfig.Token",
        "MetricsConfig.AllowFrom",
        "WebConfig.PublicBaseUrl",
        "MonitoredServer.Name",
        "MonitoredServer.Host",
        "MonitoredServer.Port",
        "MonitoredServer.Database",
        "MonitoredServer.Auth",
        "MonitoredServer.Username",
        "MonitoredServer.EncryptedPassword",
        "MonitoredServer.Password",
        "MonitoredServer.ReadOnlyIntent",
        "MonitoredServer.TrustServerCertificate",
        "MonitoredServer.EncryptMode",
        "MonitoredServer.MultiSubnetFailover",
        /* #6254: the Query Store replica is a host (or listener name); the bundle seeds it into the host names. */
        "MonitoredServer.QueryStoreReplica",
        "MonitoredServer.ExcludedDatabases",
        /* #7639: database names, like the excluded list beside it. */
        "MonitoredServer.XeSessionDatabases",
        "MonitoredServer.MonthlyCostUsd",
        "MonitoredServer.StoredServerId",
        "MonitoredServer.PlanForceBotEnabled",
        "MonitoredServer.RemediationUsername",
        "MonitoredServer.RemediationEncryptedPassword",
        /* #6170: the hypothetical-index login's name is a login, its password slot a reference to a secret; the bundle seeds the name
           into the name set instead of projecting either. */
        "MonitoredServer.HypotheticalIndexUsername",
        "MonitoredServer.HypotheticalIndexEncryptedPassword",
        /* #12844: PgBouncer addresses are host names and its login a name, both seeded into the name set, and the password slot is a reference. */
        "MonitoredServer.PgBouncer",
        "MonitoredServer.PgBouncerUsername",
        "MonitoredServer.PgBouncerEncryptedPassword",
        "MonitoredServer.PgBouncerEncryptMode",
        /* #5452: the AWS roles a deployment may use, the role a server assumes and its external ID are an account's
           identifiers and a secret. The bundle seeds all three into the name set instead of projecting them. */
        "DarlingConfig.AllowedAwsRoles",
        "MonitoredServer.AwsRoleArn",
        "MonitoredServer.AwsExternalId",
        /* #12299: the service principal's tenant and client ids, and its secret reference, are never projected: the shape says only whether a secret is set. */
        "AzureMonitorConfig.TenantId",
        "AzureMonitorConfig.ClientId",
        "AzureMonitorConfig.Secret",
    };

    /* A loopback-only install keeps its token in the network block too, so the block being present does not mean the
       listener is reachable from the network. Exposed is the bind the host resolves from the file: network and loopback. On a store the
       service does not manage (#9894) that is the name-level answer, which the host's start only narrows: it also refuses a login its
       probe finds privileged or cannot check, so a bundle never calls a listener loopback that the host serves on the network. */
    private static bool McpNetworkExposed(DarlingConfig config)
        => config.Mcp is not null
            && DarlingMcpHostService.ResolveMcpBind(config.Mcp, config.Postgres ?? new PostgresConfig(), frontDoor: config.IsFrontDoor).Mode == DarlingMcpHostService.McpBindMode.NetworkAndLoopback;

    private static bool WebNetworkExposed(DarlingConfig config)
        => config.Web is not null
            && DarlingWebHostService.ResolveWebBind(config.Web, config.Postgres ?? new PostgresConfig(), frontDoor: config.IsFrontDoor).Mode == DarlingHostBinding.BindMode.NetworkAndLoopback;

    internal static JsonObject BuildConfigShape(DarlingConfig config)
    {
        var byEngine = new JsonObject();
        /* Keyed by the parsed engine, never by the free text of the config: an unrecognized Engine string is
           user-typed text, and a key is never aliased. */
        foreach (var group in config.Servers.GroupBy(s => s.TargetEngine).OrderBy(g => g.Key.ToString(), StringComparer.Ordinal))
        {
            byEngine[group.Key.ToString().ToLowerInvariant()] = group.Count();
        }

        var modes = new JsonArray();
        foreach (var mode in config.Servers.Select(s => s.AlertDeliveryModeOverride?.ToString()).Where(m => m is not null).Distinct(StringComparer.Ordinal).OrderBy(m => m, StringComparer.Ordinal))
        {
            modes.Add(mode);
        }

        return new JsonObject
        {
            ["postgres_managed"] = config.Postgres?.Managed ?? false,
            ["postgres_uses_connection_string"] = !string.IsNullOrWhiteSpace(config.Postgres?.ConnectionString),
            ["postgres_network_exposed"] = config.Postgres?.Network is not null,
            ["server_count"] = config.Servers.Count,
            ["servers_by_engine"] = byEngine,
            /* #12299: how Azure Monitor is set up, never an id or a secret: the credential word, whether a service principal secret reference is set
               (its value is not shown), how many subscriptions are listed and how many file servers carry a resource id. */
            ["azure_monitor_credential"] = AzureMonitorCredentialWord(config.AzureMonitor),
            ["azure_monitor_secret_set"] = !string.IsNullOrWhiteSpace(config.AzureMonitor?.Secret),
            ["azure_allowed_subscription_count"] = config.AzureMonitor?.AllowedAzureSubscriptions?.Count ?? 0,
            ["azure_resource_id_server_count"] = config.Servers.Count(s => !string.IsNullOrWhiteSpace(s.AzureResourceId)),
            /* #13213: never the credential file's path, a project or a resource name. */
            ["google_credential_file_set"] = !string.IsNullOrWhiteSpace(config.GoogleCloud?.CredentialFile),
            ["google_allowed_project_count"] = config.GoogleCloud?.AllowedProjects?.Count ?? 0,
            ["google_resource_name_server_count"] = config.Servers.Count(s => !string.IsNullOrWhiteSpace(s.GoogleResourceName)),
            ["patroni_urls_server_count"] = config.Servers.Count(s => !string.IsNullOrWhiteSpace(s.PatroniUrls)),
            ["mcp_enabled"] = config.Mcp?.Enabled ?? false,
            ["mcp_network_exposed"] = McpNetworkExposed(config),
            ["mcp_allow_writes"] = config.Mcp?.AllowWrites ?? false,
            ["mcp_allow_server_admin"] = config.Mcp?.AllowServerAdmin ?? false,
            ["mcp_allow_investigations"] = config.Mcp?.AllowInvestigations ?? false,
            ["mcp_allow_agent_mute_rules"] = config.Mcp?.AllowAgentMuteRules ?? true,
            ["mcp_allow_events"] = config.Mcp?.AllowEvents ?? false,
            ["mcp_allow_windows_auth_over_unverified_tls"] = config.Mcp?.AllowWindowsAuthOverUnverifiedTls ?? false,
            ["mcp_allow_tokenless_loopback"] = config.Mcp?.AllowTokenlessLoopback ?? false,
            ["mcp_request_timing_log"] = config.Mcp?.RequestTimingLog ?? false,
            // The PARSED level word, never the raw text; an unknown value runs as metadataOnly, so it reports that.
            /* #8737: the personal-token block holds no name or secret; the shape carries its on/off flag. */
            ["mcp_personal_tokens_enabled"] = config.Mcp?.PersonalTokens?.Enabled ?? false,
            ["mcp_data_detail"] = McpDataDetailModes.Word(McpDataDetailModes.Resolve(config.Mcp?.DataDetail)),
            ["web_enabled"] = config.Web?.Enabled ?? false,
            ["health_enabled"] = config.Health?.Enabled ?? false,
            ["metrics_enabled"] = config.Metrics?.Enabled ?? false,
            ["web_network_exposed"] = WebNetworkExposed(config),
            ["web_allow_tokenless_loopback"] = config.Web?.AllowTokenlessLoopback ?? false,
            ["web_allow_admin_writes"] = config.Web?.AllowAdminWrites ?? false,
            ["web_allow_windows_auth_over_unverified_tls"] = config.Web?.AllowWindowsAuthOverUnverifiedTls ?? false,
            ["analyzer_present"] = config.Analyzer is not null,
            /* #5506 part 3: the read-admission limit, a plain number; a busy answer is only readable beside it (0 means the limit is off). */
            ["reads_max_heavy_reads"] = config.Reads?.MaxHeavyReads,
            ["capture_plans"] = config.CapturePlans,
            ["query_stats_deferred_plan_fetch"] = config.QueryStatsDeferredPlanFetch,
            /* #7674: the opt-in trigram index on the plan-cache text; what get_store_metrics query_text_index is read beside. #8978: the
               darling.json value, the store's value (null while config_service.query_text_trigram_index_enabled is NULL, so the file
               governs) and the resolved value the index pass acts on. */
            ["query_text_trigram_index_enabled"] = config.QueryTextTrigramIndexEnabled,
            ["query_text_trigram_index_store_value"] = config.QueryTextTrigramIndexStoreValue,
            ["query_text_trigram_index_resolved"] = config.QueryTextTrigramIndexResolved,
            /* #8570: the opt-in trigram index on the Query Store text; what get_store_metrics query_store_text_index is read beside.
               #8978: file, store and resolved values, as above. */
            ["query_store_text_trigram_index_enabled"] = config.QueryStoreTextTrigramIndexEnabled,
            ["query_store_text_trigram_index_store_value"] = config.QueryStoreTextTrigramIndexStoreValue,
            ["query_store_text_trigram_index_resolved"] = config.QueryStoreTextTrigramIndexResolved,
            // The PARSED mode word, never the raw text (free config text); an unknown value runs as off, so it reports off.
            ["procedure_stats_deferred_plan_fetch"] = ProcedureStatsPlanFetchModes.TryParse(config.ProcedureStatsDeferredPlanFetch, out var psMode)
                ? psMode.ToString().ToLowerInvariant() : "off",
            ["alert_delivery_override_modes"] = modes,
        };
    }

    /// <summary>
    /// The password key's part of the store section (#5366): the published key's id as the service log prints it, and the
    /// newest service state word with the id the service holds and when it wrote it. Never the key, its public bytes, the
    /// host name or the free-text note. <paramref name="state"/> is null when no service has written a row.
    /// </summary>
    internal static JsonObject BuildPasswordKeyInfo(PublishedPasswordKey? published, PasswordKeyServiceState? state)
    {
        return new JsonObject
        {
            ["status"] = published is null ? "not_published" : "ok",
            ["published_key_id"] = published is null ? null : PasswordSeal.DisplayKeyId(published.KeyId),
            ["service_state"] = state?.State,
            ["service_key_id"] = string.IsNullOrEmpty(state?.KeyId) ? null : PasswordSeal.DisplayKeyId(state!.KeyId!),
            ["service_updated_at_utc"] = state?.UpdatedAtUtc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
        };
    }

    /// <summary>Parses the arguments after the verb. Returns the options, or the error sentence.</summary>
    internal static (DiagnosticsBundleOptions? Options, string? Error) ParseArgs(string[] args)
    {
        string? path = null, server = null, logDir = null, config = null, aliasMap = null;
        var hours = DefaultHours;
        var force = false;
        var includeLogText = false;
        for (var i = 0; i < args.Length; i++)
        {
            var arg = args[i];
            string? Next() => i + 1 < args.Length ? args[++i] : null;
            if (string.Equals(arg, "--force", StringComparison.OrdinalIgnoreCase))
            {
                force = true;
            }
            else if (string.Equals(arg, "--include-log-text", StringComparison.OrdinalIgnoreCase))
            {
                includeLogText = true;
            }
            else if (string.Equals(arg, "--hours", StringComparison.OrdinalIgnoreCase))
            {
                var value = Next();
                if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out hours) || hours < 1 || hours > MaxHours)
                {
                    return (null, $"--hours needs a whole number from 1 to {MaxHours} (got '{value}').");
                }
            }
            else if (string.Equals(arg, "--server", StringComparison.OrdinalIgnoreCase))
            {
                server = Next();
                if (string.IsNullOrWhiteSpace(server))
                {
                    return (null, "--server needs a server name.");
                }
            }
            else if (string.Equals(arg, "--log-dir", StringComparison.OrdinalIgnoreCase))
            {
                logDir = Next();
                if (string.IsNullOrWhiteSpace(logDir))
                {
                    return (null, "--log-dir needs a directory.");
                }
            }
            else if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                config = Next();
                if (string.IsNullOrWhiteSpace(config))
                {
                    return (null, "--config needs a path.");
                }
            }
            else if (string.Equals(arg, "--alias-map", StringComparison.OrdinalIgnoreCase))
            {
                aliasMap = Next();
                if (string.IsNullOrWhiteSpace(aliasMap))
                {
                    return (null, "--alias-map needs a path.");
                }
            }
            else if (arg.StartsWith("--", StringComparison.Ordinal))
            {
                return (null, $"Unknown option '{arg}'.");
            }
            else if (path is null)
            {
                path = arg;
            }
            else
            {
                return (null, $"Only one output path is allowed (got a second: '{arg}').");
            }
        }

        if (string.IsNullOrWhiteSpace(path))
        {
            return (null, "An output path is required.");
        }

        if (string.IsNullOrEmpty(Path.GetExtension(path)))
        {
            /* "out." has no extension either; appending would give "out..json". */
            path = path.TrimEnd('.') + ".json";
        }

        return (new DiagnosticsBundleOptions(path, hours, server, logDir, config, force, aliasMap, includeLogText), null);
    }

    /// <summary>
    /// Checks the alias-map location before any work. The map must never share a path with the bundle, which would replace the
    /// attachable file with the real-name map, and an existing map file needs <c>--force</c>. Returns the refusal sentence, or
    /// null.
    /// </summary>
    internal static string? CheckAliasMap(DiagnosticsBundleOptions options)
    {
        if (options.AliasMapPath is null)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(options.AliasMapPath))
        {
            return "--alias-map needs a path.";
        }

        var comparison = OperatingSystem.IsWindows() || OperatingSystem.IsMacOS() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
        string map, bundle;
        try
        {
            map = ResolveLinks(options.AliasMapPath);
            bundle = ResolveLinks(options.OutputPath);
        }
        catch (UninspectableComponentException)
        {
            return "--alias-map could not be resolved (a path component could not be inspected), so the bundle cannot prove the map is a different file.";
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
        {
            return "--alias-map is not a usable path (" + ex.GetType().Name + ").";
        }

        if (string.Equals(map, bundle, comparison))
        {
            return "--alias-map must be a different file from the bundle: the map holds the real names.";
        }

        if (File.Exists(options.AliasMapPath) && !options.Force)
        {
            return "The alias map file already exists; pass --force to replace it.";
        }

        return null;
    }

    /// <summary>
    /// The full path of <paramref name="path"/> with every symbolic link followed, so a link to a file that does not exist yet
    /// still compares equal to that file's own path. A component that does not exist is kept as written. One that cannot be
    /// inspected throws, since what it links to is unknown.
    /// </summary>
    internal static string ResolveLinks(string path, int depth = 0)
    {
        var full = Path.GetFullPath(path);
        if (depth > 16)
        {
            return full;
        }

        var root = Path.GetPathRoot(full) ?? string.Empty;
        var current = root;
        foreach (var part in full[root.Length..].Split(new[] { Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar }, StringSplitOptions.RemoveEmptyEntries))
        {
            current = Path.Combine(current, part);
            try
            {
                /* The attributes, not Directory.Exists, pick the kind: a directory link or junction that cannot be traversed reports
                   Exists false, and its reparse point must still be followed. */
                var attributes = File.GetAttributes(current);
                FileSystemInfo info = (attributes & FileAttributes.Directory) != 0 ? new DirectoryInfo(current) : new FileInfo(current);
                var target = info.ResolveLinkTarget(returnFinalTarget: true);
                if (target is not null)
                {
                    current = ResolveLinks(target.FullName, depth + 1);
                }
            }
            catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
            {
                /* A component that does not exist yet is compared as written. */
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* The component exists (or may) but cannot be inspected, so what it links to is unknown. */
                throw new UninspectableComponentException(ex);
            }
        }

        return current;
    }

    /// <summary>A path component that cannot be inspected, so the path cannot be resolved.</summary>
    private sealed class UninspectableComponentException : Exception
    {
        public UninspectableComponentException(Exception inner) : base("A path component could not be inspected.", inner)
        {
        }
    }

    /// <summary>Checks the output location before any work: an existing file without --force, or a missing or unwritable directory, is exit 4.</summary>
    internal static string? CheckOutput(DiagnosticsBundleOptions options)
    {
        if (File.Exists(options.OutputPath) && !options.Force)
        {
            return "The output file already exists; pass --force to replace it.";
        }

        var directory = Path.GetDirectoryName(Path.GetFullPath(options.OutputPath));
        if (string.IsNullOrEmpty(directory) || !Directory.Exists(directory))
        {
            return "The output directory does not exist.";
        }

        try
        {
            var probe = Path.Combine(directory, ".diag-bundle-probe-" + Guid.NewGuid().ToString("N"));
            File.WriteAllText(probe, string.Empty);
            File.Delete(probe);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return "The output directory is not writable (" + ex.GetType().Name + ").";
        }

        return null;
    }

    /// <summary>
    /// Seeds the name set from darling.json and the local machine: every configured server's name, host and database, the
    /// store connection string's hosts, database and login, the machine and domain names, and the secrets.
    /// <paramref name="keyRing"/> opens the sealed webhook values (see <see cref="SeedNotificationIdentifiers"/>). The returned
    /// notes include the one saying webhook hosts could not be aliased.
    /// </summary>
    internal static IReadOnlyList<string> SeedFromConfig(
        BundleAliaser aliaser, DarlingConfig config, string? storeConnectionString, IPasswordKeyRing? keyRing = null)
    {
        foreach (var server in config.Servers)
        {
            aliaser.AddName(AliasKind.Server, server.Name);
            aliaser.AddName(AliasKind.Host, server.Host);
            aliaser.AddName(AliasKind.Host, server.QueryStoreReplica);
            aliaser.AddName(AliasKind.Database, server.Database);
            aliaser.AddName(AliasKind.Login, server.Username);
            aliaser.AddName(AliasKind.Login, server.RemediationUsername);
            aliaser.AddName(AliasKind.Login, server.HypotheticalIndexUsername);
            aliaser.AddName(AliasKind.Login, server.PgBouncerUsername);
            foreach (var address in Targets.PgBouncerSettings.Parse(server.PgBouncer) ?? [])
            {
                aliaser.AddName(AliasKind.Host, address.Host);
            }

            foreach (var listed in server.XeSessionDatabases ?? new List<string>())
            {
                aliaser.AddName(AliasKind.Database, listed);
            }

            foreach (var excluded in server.ExcludedDatabases ?? new List<string>())
            {
                aliaser.AddName(AliasKind.Database, excluded);
            }

            SeedAwsRole(aliaser, server.AwsRoleArn, server.AwsExternalId);
            SeedAzureResourceId(aliaser, server.AzureResourceId);
            SeedGoogleResourceName(aliaser, server.GoogleResourceName);
            SeedPatroniUrls(aliaser, server.PatroniUrls);
        }

        foreach (var subscription in config.AzureMonitor?.AllowedAzureSubscriptions ?? new List<string>())
        {
            aliaser.AddName(AliasKind.Role, subscription?.Trim());
        }

        foreach (var project in config.GoogleCloud?.AllowedProjects ?? new List<string>())
        {
            SeedGoogleProject(aliaser, project);
        }

        aliaser.AddName(AliasKind.Role, config.AzureMonitor?.TenantId?.Trim());
        aliaser.AddName(AliasKind.Role, config.AzureMonitor?.ClientId?.Trim());

        foreach (var allowed in config.AllowedAwsRoles ?? new List<string>())
        {
            SeedAwsRole(aliaser, allowed, externalId: null);
        }

        try
        {
            if (JsonSerializer.SerializeToNode(config) is { } tree)
            {
                AddSecretsFrom(aliaser, tree, secretKey: false);
            }
        }
        catch (Exception ex) when (ex is NotSupportedException or InvalidOperationException or JsonException)
        {
            /* A config shape the serializer cannot walk adds no secrets here; the connection-string password below
               and the guard on every string still apply. */
        }

        foreach (var cs in new[] { storeConnectionString, config.Postgres?.ConnectionString, config.Postgres?.WebConnectionString, config.Postgres?.McpConnectionString })
        {
            SeedFromConnectionString(aliaser, cs);
        }

        var notes = new List<string>(SeedNotificationIdentifiers(aliaser, config, keyRing));
        notes.AddRange(AddLocalIdentity(aliaser));
        return notes;
    }

    /// <summary>The line the bundle carries when a sealed webhook value could not be opened, so its host could not be
    /// registered.</summary>
    internal const string WebhookHostsNotAliasedNote =
        "Webhook hosts could not be aliased: a saved webhook value is sealed and the password key could not open it.";

    /// <summary>
    /// The other places a config names a host: SMTP, the From and To domains, the dashboard's public base URL, the MCP
    /// listener's host name, and every webhook URL and proxy. A webhook URL carries its secret in the path, so each is also a
    /// secret. A sealed value is opened with <paramref name="keyRing"/>. When one cannot be opened, the returned notes say
    /// webhook hosts could not be aliased.
    /// </summary>
    internal static IReadOnlyList<string> SeedNotificationIdentifiers(BundleAliaser aliaser, DarlingConfig config, IPasswordKeyRing? keyRing = null)
    {
        if (config.Smtp is { } smtp)
        {
            aliaser.AddName(AliasKind.Host, smtp.Host);
            AddAddressDomains(aliaser, smtp.From);
            AddAddressDomains(aliaser, smtp.To);

            /* The SMTP login is a name (and often an address): its domain half too. */
            aliaser.AddName(AliasKind.Login, smtp.Username);
            var atUser = smtp.Username?.LastIndexOf('@') ?? -1;
            if (atUser > 0)
            {
                aliaser.AddName(AliasKind.Login, smtp.Username![..atUser]);
            }

            AddAddressDomains(aliaser, smtp.Username);
        }

        /* A route's destinations: each webhook URL is a host and a secret, the routing key is a secret, and the
           recipient list names mail domains. */
        foreach (var route in config.NotificationRoutes ?? Array.Empty<PerformanceMonitor.Notifications.NotificationRoute>())
        {
            foreach (var url in new[] { route.TeamsUrl, route.SlackUrl, route.GenericUrl })
            {
                AddUrlHost(aliaser, url);
                aliaser.AddSecret(url);
            }

            aliaser.AddSecret(route.PagerDutyRoutingKey);
            AddAddressDomains(aliaser, route.SmtpRecipients);
        }

        AddUrlHost(aliaser, config.Web?.PublicBaseUrl);
        AddMcpHostName(aliaser, config.Mcp?.Network?.HostName);
        if (config.Webhooks is { } hooks)
        {
            foreach (var url in new[] { hooks.TeamsUrl, hooks.SlackUrl, hooks.GenericUrl })
            {
                AddUrlHost(aliaser, url);
                aliaser.AddSecret(url);
            }

            foreach (var proxy in new[] { hooks.TeamsProxy, hooks.SlackProxy, hooks.GenericProxy })
            {
                AddUrlHost(aliaser, proxy);
            }

            /* #7656: the Slack bot's tokens are secrets, sealed or as stored. */
            aliaser.AddSecret(hooks.SlackBotToken);
            aliaser.AddSecret(hooks.SlackAppToken);
        }

        SeedHeartbeat(aliaser, config.Heartbeat);
        return SeedSealedWebhookValues(aliaser, config, keyRing);
    }

    /// <summary>
    /// The heartbeat's check URL (#5460): its host is aliased, because the failure warning names scheme and host, and the URL
    /// itself is a secret. An <c>env:</c> or <c>file:</c> reference is resolved here with every failure swallowed, since a
    /// bundle never fails on it, and the read is capped and timed out.
    /// </summary>
    private static void SeedHeartbeat(BundleAliaser aliaser, HeartbeatConfig? heartbeat)
    {
        if (heartbeat is null || !heartbeat.IsConfigured)
        {
            return;
        }

        var written = heartbeat.Url!.Trim();
        if (!DarlingSecretSource.IsReference(written))
        {
            AddUrlHost(aliaser, written);
            aliaser.AddSecret(written);
            return;
        }

        try
        {
            var (uri, _) = Task.Run(() => heartbeat.ResolveAsync(CancellationToken.None)).GetAwaiter().GetResult();
            if (uri is not null)
            {
                AddUrlHost(aliaser, uri.OriginalString);
                aliaser.AddSecret(uri.OriginalString);
            }
        }
        catch (Exception)
        {
            /* Unresolvable here (the operator's shell may not see the service's variable or file): nothing to register. */
        }
    }

    /// <summary>Opens the sealed webhook values and registers what they hold: each URL's host and the URL itself, each
    /// routing key, and each header value. Returns the note when any sealed value stayed closed.</summary>
    private static string[] SeedSealedWebhookValues(BundleAliaser aliaser, DarlingConfig config, IPasswordKeyRing? keyRing)
    {
        var hooks = config.Webhooks ?? new WebhooksConfig();
        var routes = config.NotificationRoutes ?? new List<PerformanceMonitor.Notifications.NotificationRoute>();
        var anySealed = new[] { hooks.TeamsUrl, hooks.SlackUrl, hooks.GenericUrl, hooks.GenericHeaders, hooks.PagerDutyRoutingKey, hooks.SlackBotToken, hooks.SlackAppToken }.Any(PasswordSeal.IsSealed)
            || routes.Any(r => new[] { r.TeamsUrl, r.SlackUrl, r.GenericUrl, r.PagerDutyRoutingKey }.Any(PasswordSeal.IsSealed))
            || SigningTexts(hooks.GenericSigning).Concat(routes.SelectMany(r => SigningTexts(r.GenericSigning))).Any(PasswordSeal.IsSealed);
        if (!anySealed)
        {
            return Array.Empty<string>();
        }

        if (keyRing is null || !keyRing.Status.CanSeal)
        {
            return new[] { WebhookHostsNotAliasedNote };
        }

        var opened = DarlingWebhookSecrets.Open(hooks, routes, keyRing);
        foreach (var url in new[] { opened.Webhooks.TeamsUrl, opened.Webhooks.SlackUrl, opened.Webhooks.GenericUrl }
                     .Concat(opened.Routes.SelectMany(r => new[] { r.TeamsUrl, r.SlackUrl, r.GenericUrl })))
        {
            AddUrlHost(aliaser, url);
            aliaser.AddSecret(url);
        }

        aliaser.AddSecret(opened.Webhooks.PagerDutyRoutingKey);
        aliaser.AddSecret(opened.Webhooks.SlackBotToken);
        aliaser.AddSecret(opened.Webhooks.SlackAppToken);
        foreach (var route in opened.Routes)
        {
            aliaser.AddSecret(route.PagerDutyRoutingKey);
        }

        AddHeaderValues(aliaser, opened.Webhooks.GenericHeaders);

        /* #5998: a signing key is a secret: a log line that somehow carried one is aliased, with and without its prefix. */
        foreach (var key in SigningTexts(opened.Webhooks.GenericSigning).Concat(opened.Routes.SelectMany(r => SigningTexts(r.GenericSigning))))
        {
            aliaser.AddSecret(key);
            if (key.StartsWith(PerformanceMonitor.Notifications.WebhookSigning.KeyPrefix, StringComparison.Ordinal))
            {
                aliaser.AddSecret(key[PerformanceMonitor.Notifications.WebhookSigning.KeyPrefix.Length..]);
            }
        }

        return opened.Failures.Count == 0 ? Array.Empty<string>() : new[] { WebhookHostsNotAliasedNote };
    }

    private static IEnumerable<string> SigningTexts(PerformanceMonitor.Notifications.WebhookSigningKeys? keys) =>
        keys is null ? Array.Empty<string>() : new[] { keys.Key, keys.PreviousKey }.Where(k => !string.IsNullOrWhiteSpace(k));

    /// <summary>Registers each string value of a headers JSON object as a secret. Text that is not a JSON object adds nothing.</summary>
    private static void AddHeaderValues(BundleAliaser aliaser, string? headersJson)
    {
        if (string.IsNullOrWhiteSpace(headersJson))
        {
            return;
        }

        try
        {
            if (JsonNode.Parse(headersJson) is JsonObject headers)
            {
                foreach (var header in headers)
                {
                    if (header.Value is JsonValue v && v.TryGetValue<string>(out var text))
                    {
                        aliaser.AddSecret(text);
                    }
                }
            }
        }
        catch (JsonException)
        {
            /* Not a headers object: nothing to register. */
        }
    }

    /// <summary>Registers the domain of every address in a comma- or semicolon-separated list.</summary>
    private static void AddAddressDomains(BundleAliaser aliaser, string? list)
    {
        foreach (var address in (list ?? string.Empty).Split(new[] { ',', ';' }, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var at = address.LastIndexOf('@');
            if (at >= 0 && at < address.Length - 1)
            {
                aliaser.AddDomain(address[(at + 1)..]);
            }
        }
    }

    private static void AddUrlHost(BundleAliaser aliaser, string? url)
    {
        if (!string.IsNullOrWhiteSpace(url) && Uri.TryCreate(url.Trim(), UriKind.Absolute, out var uri) && !string.IsNullOrEmpty(uri.Host))
        {
            aliaser.AddName(AliasKind.Host, uri.Host);
        }
    }

    /// <summary>
    /// <c>mcp.network.hostName</c> is a DNS name the operator typed, and the service log writes it in two spellings: the
    /// normalized form in the certificate-name warning, and as written in the warning for a value that is not a bare DNS name.
    /// Both are registered, and so is the host of a URL-shaped value, because the Host-header refusals name that host (#5288).
    /// </summary>
    private static void AddMcpHostName(BundleAliaser aliaser, string? hostName)
    {
        var written = hostName?.Trim();
        aliaser.AddName(AliasKind.Host, written);
        aliaser.AddName(AliasKind.Host, McpNetworkConfig.NormalizeHostName(written));
        AddUrlHost(aliaser, written);
    }

    /// <summary>Adds a connection string's hosts, database and login as names and its password as a secret.</summary>
    internal static void SeedFromConnectionString(BundleAliaser aliaser, string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return;
        }

        try
        {
            var builder = new NpgsqlConnectionStringBuilder(connectionString);
            aliaser.AddNameList(AliasKind.Host, builder.Host);
            aliaser.AddName(AliasKind.Database, builder.Database);
            aliaser.AddName(AliasKind.Login, builder.Username);
            aliaser.AddSecret(builder.Password);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or KeyNotFoundException)
        {
            /* An unparseable string adds nothing; the text guard still redacts its password shape wherever it appears. */
        }
    }

    /// <summary>The credential word of the <c>azureMonitor</c> block as a bundle prints it: one of the three known words, or <c>unknown</c> for a value the config check refuses.</summary>
    internal static string AzureMonitorCredentialWord(AzureMonitorConfig? azure)
    {
        var kind = azure?.CredentialKind ?? AzureMonitorConfig.CredentialChain;
        foreach (var known in new[] { AzureMonitorConfig.CredentialChain, AzureMonitorConfig.CredentialManagedIdentity, AzureMonitorConfig.CredentialServicePrincipal })
        {
            if (string.Equals(kind, known, StringComparison.OrdinalIgnoreCase))
            {
                return known;
            }
        }

        return "unknown";
    }

    /// <summary>
    /// Registers an Azure resource id for the name set (#12299): the id, its subscription, resource group and server name, so each is replaced wherever it
    /// turns up. The id is an identifier, not a secret, but it names an account's subscription.
    /// </summary>
    internal static void SeedAzureResourceId(BundleAliaser aliaser, string? resourceId)
    {
        var id = AzureResourceSettings.Normalize(resourceId);
        if (id is null)
        {
            return;
        }

        aliaser.AddName(AliasKind.Role, id);
        aliaser.AddName(AliasKind.Role, AzureResourceSettings.SubscriptionOf(id));
        aliaser.AddName(AliasKind.Role, AzureResourceSettings.ResourceGroupOf(id));
        aliaser.AddName(AliasKind.Host, AzureResourceSettings.ServerNameOf(id));
    }

    /// <summary>Registers a Google resource name, its project, cluster and instance for the name set (#13213), so each is replaced
    /// wherever it turns up. The region names no one and stays readable.</summary>
    internal static void SeedGoogleResourceName(BundleAliaser aliaser, string? resourceName)
    {
        var name = GoogleResourceSettings.Normalize(resourceName);
        if (name is null)
        {
            return;
        }

        aliaser.AddName(AliasKind.Role, name);
        if (GoogleResourceSettings.Parse(name) is { } parts)
        {
            SeedGoogleProject(aliaser, parts.Project);
            aliaser.AddName(AliasKind.Host, parts.Cluster);
            aliaser.AddName(AliasKind.Host, parts.Instance);
        }
    }

    /// <summary>Registers a Google project id, and for one that carries its organization's domain (<c>example.com:my-project</c>)
    /// the domain and the bare id too.</summary>
    private static void SeedGoogleProject(BundleAliaser aliaser, string? project)
    {
        var id = project?.Trim();
        var colon = id?.IndexOf(':', StringComparison.Ordinal) ?? -1;
        aliaser.AddName(AliasKind.Role, id);
        if (colon > 0)
        {
            aliaser.AddDomain(id![..colon]);
            aliaser.AddName(AliasKind.Role, id[(colon + 1)..]);
        }
    }

    /// <summary>Registers the host of each Patroni address (#12875), masked as a server host is.</summary>
    internal static void SeedPatroniUrls(BundleAliaser aliaser, string? urls)
    {
        foreach (var part in (urls ?? string.Empty).Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (Uri.TryCreate(part, UriKind.Absolute, out var address))
            {
                aliaser.AddName(AliasKind.Host, address.DnsSafeHost);
            }
        }
    }

    private static readonly System.Text.RegularExpressions.Regex s_awsRoleAccount = new(
        @"^arn:aws(?:-[a-z]+)*:iam::(?<account>[0-9]{12}):",
        System.Text.RegularExpressions.RegexOptions.CultureInvariant | System.Text.RegularExpressions.RegexOptions.ExplicitCapture,
        TimeSpan.FromSeconds(1));

    /// <summary>
    /// Registers an AWS role for the name set (#5452): the role ARN, its name and its 12-digit account id, or the account id alone, and
    /// the external ID as a secret. The ID is never printed, only found and removed wherever it turns up.
    /// </summary>
    internal static void SeedAwsRole(BundleAliaser aliaser, string? roleOrAccount, string? externalId)
    {
        var role = roleOrAccount?.Trim();
        if (!string.IsNullOrEmpty(role))
        {
            aliaser.AddName(AliasKind.Role, role);
            /* A partition-qualified account entry (aws-cn:123456789012): the account id alone is named too. */
            var colon = role.LastIndexOf(':');
            if (colon > 0 && role.Length - colon - 1 == 12 && role.AsSpan(colon + 1).IndexOfAnyExceptInRange('0', '9') < 0
                && role.StartsWith("aws", StringComparison.Ordinal) && role.IndexOf(':') == colon)
            {
                aliaser.AddName(AliasKind.Role, role.Substring(colon + 1));
            }

            try
            {
                var match = s_awsRoleAccount.Match(role);
                if (match.Success)
                {
                    aliaser.AddName(AliasKind.Role, match.Groups["account"].Value);
                }
            }
            catch (System.Text.RegularExpressions.RegexMatchTimeoutException)
            {
                /* The ARN itself is already registered; an account id that could not be read adds nothing more. */
            }

            aliaser.RegisterArns(role);
        }

        aliaser.AddSecret(externalId?.Trim());
    }

    private static void AddSecretsFrom(BundleAliaser aliaser, JsonNode? node, bool secretKey)
    {
        switch (node)
        {
            case JsonObject obj:
                foreach (var (key, value) in obj)
                {
                    AddSecretsFrom(aliaser, value, SecretTextGuard.IsSecretKey(key));
                }

                break;
            case JsonArray array:
                foreach (var item in array)
                {
                    AddSecretsFrom(aliaser, item, secretKey);
                }

                break;
            case JsonValue value when secretKey && value.TryGetValue<string>(out var text):
                /* No length floor: a short secret is replaced on word boundaries (see BundleAliaser.AddSecret), and only
                   one of four or more characters is also substring-verified. */
                aliaser.AddSecret(text);
                break;
        }
    }

    private static readonly string[] s_sharedAccounts = { "system", "administrator", "root", "localsystem", "service", "networkservice", "admin" };

    /// <summary>
    /// Splits a service logon account (<c>CORP\svc_darling</c>, <c>.\svc</c>, <c>svc@corp.example.test</c>) into its domain and
    /// login. The built-in accounts (<c>LocalSystem</c>, <c>NT AUTHORITY\...</c>, <c>NT SERVICE\...</c>) return null parts.
    /// </summary>
    internal static (string? Domain, string? Login) ParseServiceAccount(string? objectName)
    {
        var account = objectName?.Trim();
        if (string.IsNullOrEmpty(account) || string.Equals(account, "LocalSystem", StringComparison.OrdinalIgnoreCase))
        {
            return (null, null);
        }

        var slash = account.IndexOf('\\', StringComparison.Ordinal);
        if (slash > 0)
        {
            var domain = account[..slash];
            var login = account[(slash + 1)..];
            if (domain is "." or "NT AUTHORITY" or "NT SERVICE" || string.Equals(domain, "NT AUTHORITY", StringComparison.OrdinalIgnoreCase)
                || string.Equals(domain, "NT SERVICE", StringComparison.OrdinalIgnoreCase))
            {
                return (null, domain == "." ? login : null);
            }

            return (domain, login);
        }

        var at = account.IndexOf('@', StringComparison.Ordinal);
        return at > 0 ? (account[(at + 1)..], account[..at]) : (null, account);
    }

    /// <summary>
    /// What the service registration said about the logon account: the parsed parts, and a manifest note for each path
    /// that names nothing (the key is missing, the value is not text, or the account is a built-in one).
    /// </summary>
    internal static (string? Domain, string? Login, string? Note) ClassifyServiceAccount(bool keyFound, object? value)
    {
        if (!keyFound)
        {
            return (null, null, "The service's logon account was not read: the service registration was not found (the service may not be installed under its usual name).");
        }

        if (value is not string text)
        {
            return (null, null, "The service's logon account was not read: the registration holds no text value for it.");
        }

        var (domain, login) = ParseServiceAccount(text);
        if (domain is null && login is null)
        {
            return (null, null, "The service runs as a built-in account, which names nothing; no service account was added to the name set.");
        }

        return (domain, login, null);
    }

    private static (bool KeyFound, object? Value) ReadServiceObjectName()
    {
        if (!OperatingSystem.IsWindows())
        {
            return (false, null);
        }

        using var key = Microsoft.Win32.Registry.LocalMachine.OpenSubKey(
            @"SYSTEM\CurrentControlSet\Services\" + DarlingCliCommands.ServiceName);
        return key is null ? (false, null) : (true, key.GetValue("ObjectName"));
    }

    private static List<string> AddLocalIdentity(BundleAliaser aliaser)
    {
        var notes = new List<string>();
        aliaser.AddName(AliasKind.Host, Environment.MachineName);
        try
        {
            aliaser.AddName(AliasKind.Host, System.Net.Dns.GetHostName());
        }
        catch (System.Net.Sockets.SocketException)
        {
            /* No resolver on this host; the machine name above is the name that matters. */
        }

        try
        {
            var machineDomain = IPGlobalProperties.GetIPGlobalProperties().DomainName;
            if (!string.IsNullOrWhiteSpace(machineDomain))
            {
                aliaser.AddName(AliasKind.Domain, machineDomain);
            }
        }
        catch (Exception ex) when (ex is NetworkInformationException or PlatformNotSupportedException or InvalidOperationException)
        {
            /* The platform has no domain to report. */
        }

        var user = Environment.UserName;
        if (!string.IsNullOrWhiteSpace(user) && !s_sharedAccounts.Contains(user, StringComparer.OrdinalIgnoreCase))
        {
            aliaser.AddName(AliasKind.Login, user);
        }

        var userDomain = Environment.UserDomainName;
        if (!string.IsNullOrWhiteSpace(userDomain) && !s_sharedAccounts.Contains(userDomain, StringComparer.OrdinalIgnoreCase))
        {
            aliaser.AddName(AliasKind.Domain, userDomain);
        }

        if (!OperatingSystem.IsWindows())
        {
            notes.Add("The service's logon account was not read: this host is not Windows. A service account named only in log text is aliased by its quoted DOMAIN\\login form.");
            return notes;
        }

        try
        {
            var (found, value) = ReadServiceObjectName();
            var (domain, login, note) = ClassifyServiceAccount(found, value);
            aliaser.AddName(AliasKind.Domain, domain);
            aliaser.AddName(AliasKind.Login, login);
            if (note is not null)
            {
                notes.Add(note);
            }
        }
        catch (Exception ex) when (ex is System.Security.SecurityException or UnauthorizedAccessException or IOException or InvalidOperationException)
        {
            notes.Add("The service's logon account could not be read from the service registration (" + ex.GetType().Name + ").");
        }

        return notes;
    }

    /// <summary>Runs one reader under its own timeout and try/catch; a failure becomes an <c>error_class</c>, never an exception.</summary>
    internal static async Task<BundleSection> RunSectionAsync(string name, Func<CancellationToken, Task<JsonNode?>> read, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(SectionTimeoutSeconds));
        try
        {
            var node = await read(timeout.Token);
            return new BundleSection(name, node, StatusOf(node) == "error");
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return new BundleSection(name, new JsonObject { ["status"] = "error", ["error_class"] = SlowReadLog.ErrorClassOf(ex) }, true);
        }
    }

    /// <summary>The reason codes an unreachable-store section may carry. Nothing else ever reaches the file.</summary>
    internal static readonly string[] StoreReasonCodes =
    {
        "missing_store_credential", "first_run", "bootstrap_stopped", "connect_failed", "auth_failed", "timeout", "other",
        /* #6217: what a refused connection to a managed store means, read from the store's own data directory. */
        DiagnosticsBundleStoreLocator.ReasonDataDirectoryMissing, DiagnosticsBundleStoreLocator.ReasonNotRunning,
        DiagnosticsBundleStoreLocator.ReasonStarting,
    };

    /// <summary>The caller's reason when it is one of <see cref="StoreReasonCodes"/>, else the code the error classifies to.</summary>
    internal static string StoreReasonCode(string? requested, Exception? error) =>
        requested is not null && StoreReasonCodes.Contains(requested, StringComparer.Ordinal) ? requested : ClassifyStoreError(error);

    /// <summary>The fixed reason code when the config gives no store connection string at all.</summary>
    internal static string MissingConnectionReason(PostgresConfig postgres)
    {
        if (!postgres.Managed || !OperatingSystem.IsWindows())
        {
            return "other";
        }

        try
        {
            var dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(postgres);
            var evidence = DarlingStoreBootstrapEvidence.FindBootstrapEvidence(dataDirectory);
            return evidence is null ? "first_run" : "bootstrap_stopped";
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or InvalidOperationException or IOException or UnauthorizedAccessException)
        {
            return "missing_store_credential";
        }
    }

    /// <summary>
    /// The fixed reason code for an unreachable store: <c>timeout</c>, <c>auth_failed</c> (a SQLSTATE of class 28),
    /// <c>connect_failed</c> (a socket error or any other driver error before a session), or <c>other</c>.
    /// </summary>
    internal static string ClassifyStoreError(Exception? error)
    {
        for (var ex = error; ex is not null; ex = ex.InnerException)
        {
            if (ex is TimeoutException or OperationCanceledException)
            {
                return "timeout";
            }

            if (ex is PostgresException pg)
            {
                return pg.SqlState.StartsWith("28", StringComparison.Ordinal) ? "auth_failed" : "other";
            }

            if (ex is System.Net.Sockets.SocketException)
            {
                return "connect_failed";
            }
        }

        return error is NpgsqlException ? "connect_failed" : "other";
    }

    /// <summary>The SQLSTATE of a PostgresException anywhere on the chain, or null.</summary>
    internal static string? SqlStateOf(Exception? error)
    {
        for (var ex = error; ex is not null; ex = ex.InnerException)
        {
            if (ex is PostgresException pg && !string.IsNullOrEmpty(pg.SqlState))
            {
                return pg.SqlState;
            }
        }

        return null;
    }

    /// <summary>The name of the <see cref="System.Net.Sockets.SocketError"/> of a SocketException anywhere on the chain, or null.</summary>
    internal static string? SocketErrorOf(Exception? error)
    {
        for (var ex = error; ex is not null; ex = ex.InnerException)
        {
            if (ex is System.Net.Sockets.SocketException socket)
            {
                return socket.SocketErrorCode.ToString();
            }
        }

        return null;
    }

    /// <summary>A reader's JSON answer as a tree; text that is not JSON is kept as a string so nothing is lost.</summary>
    internal static JsonNode? ParseReader(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return new JsonObject { ["status"] = "empty" };
        }

        try
        {
            return JsonNode.Parse(json);
        }
        catch (JsonException)
        {
            return JsonValue.Create(json);
        }
    }

    internal static string StatusOf(JsonNode? node) =>
        node is JsonObject obj && obj["status"] is JsonValue v && v.TryGetValue<string>(out var status) ? status : "ok";

    /// <summary>
    /// Cuts a section to its budget by dropping rows from the end of its largest array, then marks it
    /// <c>truncated</c>. A section with nothing left to drop is replaced by a status.
    /// </summary>
    internal static JsonNode? FitToBudget(JsonNode? node, int budgetBytes, out bool truncated)
    {
        truncated = false;
        if (node is null || Size(node) <= budgetBytes)
        {
            return node;
        }

        truncated = true;
        for (var guard = 0; guard < 400 && Size(node) > budgetBytes; guard++)
        {
            var largest = LargestArray(node);
            if (largest is null || largest.Count == 0)
            {
                return new JsonObject { ["status"] = "truncated", ["reason"] = "The section exceeded its size budget and had no rows to drop." };
            }

            var drop = Math.Max(1, largest.Count / 8);
            for (var i = 0; i < drop && largest.Count > 0; i++)
            {
                largest.RemoveAt(largest.Count - 1);
            }
        }

        if (node is JsonObject obj)
        {
            obj["truncated"] = true;
        }

        return node;
    }

    private static int Size(JsonNode node) => Encoding.UTF8.GetByteCount(node.ToJsonString(WriteOptions));

    private static JsonArray? LargestArray(JsonNode? node)
    {
        JsonArray? best = null;
        var bestSize = -1;

        void Walk(JsonNode? n)
        {
            switch (n)
            {
                case JsonArray a:
                {
                    var size = a.Count == 0 ? 0 : Size(a);
                    if (a.Count > 0 && size > bestSize)
                    {
                        best = a;
                        bestSize = size;
                    }

                    foreach (var item in a)
                    {
                        Walk(item);
                    }

                    break;
                }

                case JsonObject o:
                    foreach (var (_, value) in o)
                    {
                        Walk(value);
                    }

                    break;
            }
        }

        Walk(node);
        return best;
    }

    /// <summary>
    /// Shapes the sections into the bundle: harvests names from every section first so the name set is complete before any
    /// alias is written, aliases every tree, fits each to its budget, holds the whole to the total cap, writes the manifest,
    /// and runs the verifier. Returns the final text, or the leaks that blocked it.
    /// </summary>
    internal static (string? Text, IReadOnlyList<BundleLeak> Leaks, bool OverCap) Assemble(
        IReadOnlyList<BundleSection> sections, BundleAliaser aliaser, JsonObject manifest)
    {
        aliaser.NoteProductValues(sections.Select(s => s.Name));
        foreach (var section in sections)
        {
            aliaser.NoteKeys(section.Node);
        }

        foreach (var section in sections)
        {
            aliaser.Harvest(section.Node);
        }

        var aliased = new List<(string Name, JsonNode? Node, bool Truncated)>();
        foreach (var section in sections)
        {
            var shaped = aliaser.AliasTree(section.Node);

            /* Text is cut only AFTER it is aliased: a name cut to a prefix by an earlier truncation would match no token. */
            if (section.AfterAlias is not null)
            {
                shaped = section.AfterAlias(shaped);
            }

            var budget = SectionBudgets.TryGetValue(section.Name, out var b) ? b : DefaultSectionBudgetBytes;
            shaped = FitToBudget(shaped, budget, out var truncated);
            aliased.Add((section.Name, shaped, truncated));
        }

        JsonObject Build()
        {
            var sectionsNode = new JsonObject();
            var listing = new JsonArray();
            foreach (var (name, node, truncated) in aliased)
            {
                sectionsNode[name] = node?.DeepClone();
                listing.Add(new JsonObject
                {
                    ["name"] = name,
                    ["bytes"] = node is null ? 0 : Size(node),
                    ["truncated"] = truncated,
                    ["status"] = StatusOf(node),
                });
            }

            var m = (JsonObject)manifest.DeepClone();
            m["sections"] = listing;
            var counts = new JsonObject();
            foreach (var (kind, count) in aliaser.Counts.OrderBy(p => p.Key))
            {
                counts[kind.ToString().ToLowerInvariant() + "s"] = count;
            }

            m["alias_counts"] = counts;
            return new JsonObject { ["manifest"] = aliaser.AliasTree(m), ["sections"] = sectionsNode };
        }

        var root = Build();
        for (var guard = 0; guard < 40 && Size(root) > TotalCapBytes; guard++)
        {
            var index = aliased.Select((s, i) => (s, i)).OrderByDescending(x => x.s.Node is null ? 0 : Size(x.s.Node)).First().i;
            var current = aliased[index];
            var target = Math.Max(1024, (current.Node is null ? 0 : Size(current.Node)) * 3 / 4);
            aliased[index] = (current.Name, FitToBudget(current.Node, target, out _), true);
            root = Build();
        }

        if (Size(root) > TotalCapBytes)
        {
            return (null, Array.Empty<BundleLeak>(), true);
        }

        var (leaks, text) = aliaser.Finish(root, WriteOptions);
        return (text, leaks, false);
    }

    /// <summary>The manifest fields that do not depend on a section.</summary>
    internal static JsonObject BuildManifest(int hours, string scope, int exitCode)
    {
        var assembly = typeof(DarlingCliCommands).Assembly;
        var informational = assembly.GetCustomAttributes(typeof(System.Reflection.AssemblyInformationalVersionAttribute), false)
            .OfType<System.Reflection.AssemblyInformationalVersionAttribute>().FirstOrDefault()?.InformationalVersion;
        return new JsonObject
        {
            ["bundle_format"] = FormatVersion,
            ["generated_at_utc"] = DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture),
            ["product_version"] = DarlingCliCommands.ProductVersion(),
            ["informational_version"] = informational,
            ["os"] = new JsonObject
            {
                ["description"] = RuntimeInformation.OSDescription,
                ["architecture"] = RuntimeInformation.OSArchitecture.ToString(),
                ["framework"] = RuntimeInformation.FrameworkDescription,
                ["containerized"] = string.Equals(Environment.GetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER"), "true", StringComparison.OrdinalIgnoreCase),
            },
            ["local_utc_offset"] = TimeZoneInfo.Local.GetUtcOffset(DateTime.Now).ToString("c", CultureInfo.InvariantCulture),
            ["hours"] = hours,
            ["scope"] = scope,
            ["exit_code"] = exitCode,
        };
    }

    /// <summary>
    /// Writes to a temp file beside the target, then moves it over. The name is random and created with <see cref="FileMode.CreateNew"/>,
    /// so a planted path in a shared directory is never written through. The temp file is deleted on every path that
    /// does not end in the move.
    /// <para>With <paramref name="restricted"/> on Windows, access is limited to SYSTEM, Administrators and the running account
    /// (<see cref="DarlingFileSecurity.CreateHardenedFile"/>), kept by the move, because the alias map names real servers. Elsewhere the
    /// temp file is owner read and write only (<see cref="InvestigationExportFile.CreateOwnerOnly"/>), whatever the
    /// umask.</para>
    /// </summary>
    internal static string? WriteAtomically(string path, string text, bool force, bool restricted = false)
    {
        string temp;
        try
        {
            var full = Path.GetFullPath(path);
            temp = Path.Combine(Path.GetDirectoryName(full)!, "." + Path.GetFileName(full) + "." + Guid.NewGuid().ToString("N") + ".tmp");
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
        {
            return "Could not write the bundle (" + ex.GetType().Name + ").";
        }

        var moved = false;
        try
        {
            using (var stream = restricted
                ? (OperatingSystem.IsWindows()
                    ? DarlingFileSecurity.CreateHardenedFile(temp, allowInteractiveRead: false)
                    : InvestigationExportFile.CreateOwnerOnly(temp))
                : new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                var bytes = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false).GetBytes(text);
                stream.Write(bytes, 0, bytes.Length);
            }

            File.Move(temp, path, overwrite: force);
            moved = true;
            return null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return "Could not write the bundle (" + ex.GetType().Name + ").";
        }
        finally
        {
            if (!moved)
            {
                TryDelete(temp);
            }
        }
    }

    internal static void TryDelete(string path)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* A temp file we cannot delete is no worse than the failure that brought us here. */
        }
    }
}
