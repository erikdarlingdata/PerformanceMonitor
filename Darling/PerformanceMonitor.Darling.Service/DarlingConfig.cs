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
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.FrontDoor;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Storage;
using System.Text.Json.Serialization;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The service's configuration file (darling.json): the Postgres store and the monitored servers.
/// Resolution order: explicit path, then the DARLING_CONFIG environment variable, then darling.json next to the
/// service binary. SQL-auth passwords are DPAPI-protected via the service's --encrypt-password verb.
/// </summary>
public sealed class DarlingConfig
{
    private static readonly JsonSerializerOptions s_jsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
    };

    /// <summary>#8184: the options <see cref="Parse"/> reads darling.json with (case-insensitive names, comments, trailing commas), for a
    /// reader of one block that must accept the same file.</summary>
    internal static JsonSerializerOptions JsonOptions => s_jsonOptions;

    [JsonPropertyName("postgres")]
    public PostgresConfig Postgres { get; set; } = new();

    /// <summary>
    /// #8006: where the service loads its password key from instead of the generated key file. Only a reference
    /// (<c>file:&lt;path&gt;</c> or <c>env:&lt;NAME&gt;</c>) is accepted, a literal key is refused by <see cref="Validate"/>
    /// (<see cref="DarlingPasswordKeySource.LiteralRefusal"/>). It is never resolved at load, so the key text never sits in
    /// the config object. Null keeps the generated key file.
    /// </summary>
    [JsonPropertyName("passwordKey")]
    public string? PasswordKey { get; set; }

    /// <summary>
    /// #4535: the plan analyzer's per-rule disable/severity-override config, read from an optional <c>analyzer</c>
    /// section in darling.json (same shape as PerformanceStudio's <c>.planview.json</c>,
    /// <see cref="PerformanceMonitor.PlanAnalysis.AnalyzerConfig"/>). Null behaves like <c>AnalyzerConfig.Default</c>.
    /// </summary>
    [JsonPropertyName("analyzer")]
    public PerformanceMonitor.PlanAnalysis.AnalyzerConfig? Analyzer { get; set; }

    [JsonPropertyName("servers")]
    public List<MonitoredServer> Servers { get; set; } = new();

    /// <summary>
    /// Which AWS roles the web and MCP may set for an Amazon RDS or Aurora target (#5452): IAM role ARNs, or 12-digit
    /// AWS account ids that allow every role in the account (a bare id is in the <c>aws</c> partition, and
    /// <c>aws-cn:123456789012</c> / <c>aws-us-gov:123456789012</c> name the others). The service assumes a saved role only if
    /// it is listed here or a <c>servers[]</c> entry names it in <c>awsRoleArn</c>. Read at start. Empty by default.
    /// </summary>
    [JsonPropertyName("allowedAwsRoles")]
    public List<string> AllowedAwsRoles { get; set; } = new();

    /// <summary>
    /// Azure Monitor (#12299): the credential the service reads Azure Monitor metrics with, and the Azure subscriptions a server's
    /// <c>azureResourceId</c> may name. File-only, read at start. See <see cref="AzureMonitorConfig"/>. Omit it for the default chain and no subscription listed.
    /// </summary>
    [JsonPropertyName("azureMonitor")]
    public AzureMonitorConfig AzureMonitor
    {
        get => _azureMonitor;

        /* "azureMonitor": null means the defaults, the same as an absent block (the #5460 heartbeat rule). */
        set => _azureMonitor = value ?? new();
    }

    private AzureMonitorConfig _azureMonitor = new();

    /// <summary>
    /// Capture execution-plan text. Default true. Since #1767 a query_stats plan is stored once per distinct plan in
    /// <c>query_plan_dim</c> and the fact row carries only its digest, so re-collecting a cached plan costs a hash.
    /// (query_store_stats.query_plan_text is still stored inline.) Set false to skip plan capture. Feeds
    /// <see cref="CollectorContext.CapturePlanXml"/>.
    /// </summary>
    [JsonPropertyName("capturePlans")]
    public bool CapturePlans { get; set; } = true;

    /// <summary>
    /// Whether the query_store backfill loop runs at all (#2167). Store-backed (config_service, V58) and read live by the
    /// worker's loop, so an operator can stop a runaway drain without a restart. Default on.
    /// </summary>
    [JsonPropertyName("queryStoreBackfillEnabled")]
    public bool QueryStoreBackfillEnabled { get; set; } = true;

    /// <summary>
    /// Per-database text byte budget for the query_store collector, in megabytes (#2164). Store-backed
    /// (config_service, V59), clamped [4,256] on read. Lower it when the monitored fleet is a network hop away: the budget
    /// sets how long one collector query holds the monitored server open draining to this client. A cut is resumable (#1960),
    /// so a smaller budget trades catch-up latency for shorter statements, never data.
    /// </summary>
    [JsonPropertyName("queryStoreTextBudgetMb")]
    public int QueryStoreTextBudgetMb { get; set; } = 64;

    /// <summary>
    /// #6211: how many plans per database-hour, on each of seven metrics, the Query Store collector fetches the statement
    /// text and plan XML of. Forced plans, the other plans of a query with a forced plan, plans named by plan correction, and a
    /// plan seen in at least 6 different Query Store intervals within 24 hours (#11334) are fetched whatever their rank. The rest
    /// keep their runtime statistics and are fetched by a later run if they rank then. Seeds
    /// <c>config_service.query_store_fetch_top_n</c> (V209) on a fresh store, then the store wins and a change reaches the next
    /// cycle. 0 or less fetches every new plan.
    /// </summary>
    [JsonPropertyName("queryStoreFetchTopN")]
    public int QueryStoreFetchTopN { get; set; } = 100;

    /// <summary>
    /// #2316: how many days a stored plan XML outlives its last sighting before the dimension GC may take it. This bounds
    /// plan churn on a store younger than the fact retention. Facts keep their full retention, and a plan older than this
    /// renders as a missing plan, which every reader handles. 0 disables, enabled values clamp to [7,365] on read.
    /// </summary>
    [JsonPropertyName("planContentRetentionDays")]
    public int PlanContentRetentionDays { get; set; } = 21;

    /// <summary>
    /// The per-session <c>statement_timeout</c> applied to the viewer and mcp roles, the hard backstop a composed query
    /// cannot exceed (#2357). Seeds <c>config_service.compose_statement_timeout_seconds</c>, and the store is authoritative
    /// afterwards. A reload delivers a change (#2918).
    ///
    /// <para>It lives on the roles (<c>ALTER ROLE viewer/mcp SET statement_timeout</c>), written by startup provisioning and
    /// re-asserted by a reload (<see cref="!:DarlingManagedRoles.ReassertComposeStatementTimeoutAsync"/>). Re-assertion only
    /// happens where the service provisioned the roles (managed mode on Windows, the compose store, #3914). A BYO store has to
    /// re-run <c>tools/provision-roles.sql</c> by hand.</para>
    ///
    /// <para>A role <c>SET</c> only takes on that role's next session, so lowering the ceiling does not stop a query already
    /// running. A failed re-assertion leaves the roles behind until the next reload or start.</para>
    ///
    /// <para>The default 60 was raised from 15 by #4442. A fleet-wide aggregate over a wide window on a large store can exceed it.</para>
    /// </summary>
    public int ComposeStatementTimeoutSeconds { get; set; } = 60;

    /// <summary>
    /// The plan-XML storage codec (#2171). Store-backed (config_service, V62), normalized to 'gzip' or 'none' on read.
    /// 'gzip': plans live as gzip bytes in query_plan_gz, readable only through the apps/MCP. 'none': plain text in
    /// query_plan_xml, so anything reading the store over SQL gets plan XML back. Flipping it affects new rows only, and the
    /// readers' text-first-else-gz resolution covers every mix.
    /// </summary>
    [JsonPropertyName("planXmlCompression")]
    public string PlanXmlCompression { get; set; } = "gzip";

    /// <summary>
    /// How many per-server collection bodies may hold a SQL connection at once (#2170, the #1553 fleet gate).
    /// Store-backed (config_service, V59), clamped [1,16]. Raise it on a host with headroom watching a large fleet, where
    /// serialization makes sweeps queue and Fleet Health report staleness. Peak transient memory is roughly this times
    /// <see cref="QueryStoreTextBudgetMb"/>.
    /// </summary>
    [JsonPropertyName("maxConcurrentSweeps")]
    public int MaxConcurrentSweeps { get; set; } = 4;

    /// <summary>
    /// Whether the default_trace_events collector records Object:Created/Altered/Deleted schema-change (DDL) events.
    /// Set false on a noisy or benchmark box where a create/drop-happy workload floods the System Events &gt; Default Trace
    /// tab. Only the Object DDL slice is suppressed. Feeds <see cref="CollectorContext.CollectSchemaChangeEvents"/>, the
    /// Dashboard proc's <c>@include_object_events</c>. A file-only knob, so an edit takes effect on restart.
    /// </summary>
    [JsonPropertyName("collectSchemaChangeEvents")]
    public bool CollectSchemaChangeEvents { get; set; } = true;

    /// <summary>
    /// Whether the raw hypertable chunk-interval reconcile runs at all (#4211). It rides the daily retention purge tick and
    /// applies <see cref="PerformanceMonitor.Darling.Storage.RawChunkIntervalPlanner"/>'s decisions with
    /// <c>set_chunk_time_interval</c>. Set false to keep every interval where it is: nothing is applied or recorded to
    /// <c>collect.raw_chunk_interval_rung_history</c>. A file-only knob (not seeded into the store), so an edit takes
    /// effect on restart.
    /// </summary>
    [JsonPropertyName("rawChunkIntervalReconcileEnabled")]
    public bool RawChunkIntervalReconcileEnabled { get; set; } = true;

    /// <summary>
    /// Whether the daily-summary warmer runs at all (#8370). It builds each SQL Server target's closed-day
    /// <c>get_daily_summary_range</c> block after startup and after each UTC day boundary, one server at a time under the
    /// long-read limit. Set false to stop the passes, for example while a store maintenance window overlaps the boundary
    /// pass. A file-only knob like <see cref="RawChunkIntervalReconcileEnabled"/>, so an edit takes effect on restart.
    /// </summary>
    [JsonPropertyName("dailySummaryWarmerEnabled")]
    public bool DailySummaryWarmerEnabled { get; set; } = true;

    /// <summary>
    /// Whether the service builds a <c>pg_trgm</c> GIN index on the plan-cache text (<c>collect.query_text_dim.query_text</c>, #7674).
    /// Default false: the index is large (52% of the table on the largest field store), takes minutes to build and adds
    /// write cost per row. When true the service creates the <c>pg_trgm</c> extension if the login can, then builds the index
    /// with <c>CREATE INDEX CONCURRENTLY</c> in the background, never inside a migration rung or ahead of collection. When
    /// false it drops the index. A failed build is dropped, reported by <c>get_store_metrics</c> and retried with a growing wait.
    /// #8978: this file value is the fallback. While <c>config.config_service.query_text_trigram_index_enabled</c> is NULL the
    /// file governs (restart to apply), and a store value from <c>update_service_flags</c> overrides it at the next pass.
    /// The pass reads <see cref="QueryTextTrigramIndexResolved"/>.
    /// </summary>
    [JsonPropertyName("queryTextTrigramIndexEnabled")]
    public bool QueryTextTrigramIndexEnabled { get; set; }

    /// <summary>
    /// #8978: the store's value of the plan-cache trigram index option, <c>config.config_service.query_text_trigram_index_enabled</c>, as the
    /// last config load or reload read it. NULL means darling.json governs. Never serialized: the file never holds it.
    /// </summary>
    [JsonIgnore]
    public bool? QueryTextTrigramIndexStoreValue { get; set; }

    /// <summary>#8978: the plan-cache trigram index option the pass acts on: the store's value when it holds one, else the file's.</summary>
    [JsonIgnore]
    public bool QueryTextTrigramIndexResolved => ResolveTrigramIndexOption(QueryTextTrigramIndexStoreValue, QueryTextTrigramIndexEnabled);

    /// <summary>
    /// Whether the service builds a GIN index on the Query Store text keyed by server (<c>collect.query_store_text</c>,
    /// <c>btree_gin</c> and <c>pg_trgm</c>, #8570), which <c>find_queries_by_text</c> searches. Default false: the index is
    /// large (86% of the table on a seeded 1,000,000-text store) and its cost grows with the store's text. The liveness touch
    /// stamps a separate narrow table (<c>collect.query_store_text_seen</c>), so it writes nothing to the index. When true the
    /// service creates the extensions if the login can, builds the index with <c>CREATE INDEX CONCURRENTLY</c> in the background
    /// (never inside a migration rung or ahead of collection), then drops the text-only index it replaces. When false it drops
    /// both. A failed build is dropped, reported by <c>get_store_metrics</c> and retried with a growing wait. Independent of
    /// <see cref="QueryTextTrigramIndexEnabled"/>. #8978: this file value is the fallback, as for that option. The pass reads
    /// <see cref="QueryStoreTextTrigramIndexResolved"/>.
    /// </summary>
    [JsonPropertyName("queryStoreTextTrigramIndexEnabled")]
    public bool QueryStoreTextTrigramIndexEnabled { get; set; }

    /// <summary>
    /// #8978: the store's value of the Query Store trigram index option, <c>config.config_service.query_store_text_trigram_index_enabled</c>,
    /// as the last config load or reload read it. NULL means darling.json governs. Never serialized: the file never holds it.
    /// </summary>
    [JsonIgnore]
    public bool? QueryStoreTextTrigramIndexStoreValue { get; set; }

    /// <summary>#8978: the Query Store trigram index option the pass acts on: the store's value when it holds one, else the file's.</summary>
    [JsonIgnore]
    public bool QueryStoreTextTrigramIndexResolved => ResolveTrigramIndexOption(QueryStoreTextTrigramIndexStoreValue, QueryStoreTextTrigramIndexEnabled);

    /// <summary>
    /// #8978: a trigram index option's resolved value. A store value wins; NULL defers to the file, the way a NULL
    /// <c>analysis_uncorroborated_route</c> defers to darling.json (V137). Pure.
    /// </summary>
    public static bool ResolveTrigramIndexOption(bool? storeValue, bool fileValue) => storeValue ?? fileValue;

    /// <summary>#8978: where a trigram index option's resolved value comes from: <c>"store"</c> when the store holds a value, else <c>"file"</c>.</summary>
    public static string TrigramIndexOptionSource(bool? storeValue) =>
        storeValue.HasValue ? QueryTextTrigramIndexTracker.SourceStore : QueryTextTrigramIndexTracker.SourceFile;

    /// <summary>
    /// #2862: how many collection cycles pass between plan-XML captures for <c>procedure_stats</c>. 1 is every cycle,
    /// 4 is one in four. Clamped to [1,60] on read. Only <c>procedure_stats</c> is gated.
    ///
    /// <para>procedure_stats was the most expensive collector on the production store, almost all of it rendering and
    /// shipping plan XML. The render happens inside <c>sys.dm_exec_text_query_plan</c>, a server-side TVF, so it is CPU on the
    /// monitored server, which is why the lever is cadence and not a dedup key.</para>
    ///
    /// <para>The cost is plan-data granularity: a captured plan is up to this many cycles old. 4 keeps the worst-case age
    /// inside the collector's ten-minute <c>last_execution_time</c> candidate window. Runtime statistics are collected every cycle.</para>
    ///
    /// <para>A file-only knob like <see cref="CollectSchemaChangeEvents"/>: an edit takes effect on restart.</para>
    /// </summary>
    [JsonPropertyName("procedureStatsPlanCycleInterval")]
    public int ProcedureStatsPlanCycleInterval { get; set; } = 4;

    /// <summary>
    /// #9374: how many minutes pass between measurements of the size of every relation the Store Health reads size (tables
    /// and indexes, chunks included), written to <c>collect.store_relation_sizes_latest</c> so the Store Health tab shows
    /// the last sizes at once. A pass takes several seconds on a store with thousands of chunks, so a short cadence costs the
    /// store that work each time. Clamped to [5,1440], and 0 or less reads as the default.
    ///
    /// <para>A file-only knob like <see cref="ProcedureStatsPlanCycleInterval"/>: an edit takes effect on restart.</para>
    /// </summary>
    [JsonPropertyName("storeHealthSizesIntervalMinutes")]
    public int StoreHealthSizesIntervalMinutes { get; set; } = DefaultStoreHealthSizesIntervalMinutes;

    /// <summary>The default of <see cref="StoreHealthSizesIntervalMinutes"/>.</summary>
    public const int DefaultStoreHealthSizesIntervalMinutes = 60;

    /// <summary><see cref="StoreHealthSizesIntervalMinutes"/> as the service uses it: a value of 0 or less is the default, anything else is held to [5,1440].</summary>
    public static TimeSpan ClampStoreHealthSizesInterval(int minutes) =>
        TimeSpan.FromMinutes(minutes <= 0 ? DefaultStoreHealthSizesIntervalMinutes : Math.Clamp(minutes, 5, 1440));

    /// <summary>
    /// #8146: the <c>max_events_limit</c> every deadlock, blocked-process and long-query session is created with. The engine's
    /// default is 1000 and a session over it silently evicts its oldest events. A larger limit holds more between collections
    /// at the cost of ring buffer memory (<c>max_memory</c> stays 4096 KB, which may cap it first). The range is 1000 to 10000,
    /// clamped at load with a log line. A session keeps the limit it was created with, so a change applies to new sessions.
    ///
    /// <para>A long, so any JSON whole number binds and one too large for an int still clamps, as Lite's
    /// <c>xe_ring_buffer_max_events</c> does.</para>
    ///
    /// <para>A file-only knob like <see cref="ProcedureStatsPlanCycleInterval"/>: an edit takes effect on restart.</para>
    /// </summary>
    [JsonPropertyName("xeRingBufferMaxEvents")]
    public long? XeRingBufferMaxEvents { get; set; }

    /// <summary>
    /// #11788: the period, in days, of the optional full read of schema tracking. When a database's last full read is this
    /// old, the next pass reads it in full and writes the differences, with the reason <c>periodic</c>. Unset or 0 is off.
    /// A negative value, or one above 3650, is refused by <see cref="Validate"/>. A file-only knob like
    /// <see cref="ProcedureStatsPlanCycleInterval"/>: an edit takes effect on restart.
    /// </summary>
    [JsonPropertyName("schemaFullReadDays")]
    public int SchemaFullReadDays { get; set; }

    /// <summary>
    /// #5158: whether <c>query_stats</c> fetches plan XML only for statement plans this host has not already committed. On,
    /// the main query carries no plan and a second target query renders just the plans the host has not stored, while rows
    /// for stored plans carry the existing digest. Off restores the inline capture.
    ///
    /// <para>Inline capture rendered and shipped far more plan XML than there are distinct plans on one large store, and the
    /// slowest <c>query_stats</c> runs were almost entirely draining plan text.</para>
    ///
    /// <para>A file-only knob like <see cref="ProcedureStatsPlanCycleInterval"/>: an edit takes effect on restart.
    /// Only meaningful while <see cref="CapturePlans"/> is on.</para>
    /// </summary>
    [JsonPropertyName("queryStatsDeferredPlanFetch")]
    public bool QueryStatsDeferredPlanFetch { get; set; } = true;

    /// <summary>
    /// #5158: whether <c>procedure_stats</c> fetches plan XML only for module plans this host has not already committed.
    /// <c>on</c> skips the render for a recognized plan, sends its stored digest instead and renders only the rest. <c>off</c>
    /// keeps the inline capture. <c>shadow</c> writes every row exactly as <c>off</c> does and also recognizes each module plan
    /// by its identity (plan handle, cached time and a fingerprint of its statements), recording in the collection-log note
    /// how many it would have skipped (<c>deferred_would_hit</c>) and how many the identity got wrong
    /// (<c>deferred_false_hit</c> when the plan's shape changed, <c>deferred_same_shape</c> when only the memory grant moved).
    /// An unrecognized value logs a warning and means <c>off</c>.
    ///
    /// <para>A module plan changes in place when one statement recompiles, with the same plan handle and cached time, so an
    /// identity that missed that would send a stale digest. Shadow measures the identity before <c>on</c> trusts it.
    /// <see cref="ProcedureStatsPlanCycleInterval"/> still decides which runs may render.</para>
    ///
    /// <para>A file-only knob like <see cref="QueryStatsDeferredPlanFetch"/>: an edit takes effect on restart, so the plan
    /// cache starts empty under whichever mode the service started in. Only meaningful while <see cref="CapturePlans"/> is
    /// on. Azure SQL Database stays <c>off</c> whatever this says.</para>
    /// </summary>
    [JsonPropertyName("procedureStatsDeferredPlanFetch")]
    public string ProcedureStatsDeferredPlanFetch { get; set; } = "on";

    /// <summary>
    /// The shared alert engine's enabled flags and thresholds. Every default mirrors Lite's <c>App.*</c> alert defaults,
    /// so an empty section alerts like a fresh Lite install.
    /// </summary>
    [JsonPropertyName("alerts")]
    public AlertsConfig Alerts { get; set; } = new();

    /// <summary>
    /// SMTP delivery for fired alerts. Enabled when host and from are set. <c>to</c> is the default recipient list, which a
    /// notification route can stand in for (#4751). The password uses the same DPAPI --encrypt-password pattern as SQL auth.
    /// </summary>
    [JsonPropertyName("smtp")]
    public SmtpConfig Smtp { get; set; } = new();

    /// <summary>
    /// Teams/Slack incoming-webhook delivery for fired alerts. A channel is enabled when its
    /// URL is set. Optional.
    /// </summary>
    [JsonPropertyName("webhooks")]
    public WebhooksConfig Webhooks { get; set; } = new();

    /// <summary>
    /// The sparse notification routes layered over <see cref="Smtp"/> and <see cref="Webhooks"/> (#3598, V131
    /// <c>config.config_notification_routes</c>): a family or exact-metric match with a destination per channel, empty
    /// meaning "inherit". Store-only, so <c>JsonIgnore</c>: a darling.json copy would be overwritten by the first store
    /// reload (<c>ApplyToConfig</c> swaps it wholesale). Empty until the store reload delivers a list.
    /// </summary>
    [JsonIgnore]
    public IReadOnlyList<PerformanceMonitor.Notifications.NotificationRoute> NotificationRoutes { get; set; } =
        Array.Empty<PerformanceMonitor.Notifications.NotificationRoute>();

    /// <summary>
    /// The scheduled-analysis cadence and delivery knobs. Defaults mirror Lite's <c>App.*</c> analysis defaults except
    /// <see cref="AnalysisConfig.NotificationsEnabled"/>, which defaults true to keep Darling's shipped behavior of
    /// delivering findings under the master <c>alerts.enabled</c> switch. Seeded into <c>config_alert_settings</c> and read
    /// back live, so the store is authoritative after the first run.
    /// </summary>
    [JsonPropertyName("analysis")]
    public AnalysisConfig Analysis { get; set; } = new();

    /// <summary>
    /// The auto force-plan bot (#2138 phase 1). Disabled by default. Enabled with <c>dryRun: true</c> (also the default)
    /// it journals every would-force or blocked decision to <c>collect.plan_force_actions</c> in the monitoring store.
    ///
    /// <para>Phase 1 has no write path: nothing here can force or unforce a plan on a monitored server
    /// (see <see cref="PlanForceBot"/>). These knobs govern what is judged and journaled, and the write path (#2731) will
    /// gate on the same ones plus the per-server <c>config_monitored_servers.plan_force_bot_enabled</c> opt-in that nothing
    /// in this file can set.</para>
    /// </summary>
    [JsonPropertyName("forcePlanBot")]
    public ForcePlanBotFileConfig ForcePlanBot { get; set; } = new();

    /// <summary>
    /// The embedded MCP server: the analysis, plan-analysis and stored data-read tools over Streamable HTTP. Default off,
    /// as in both apps. Loopback-only by default and it needs a token there too
    /// (<see cref="McpConfig.AllowTokenlessLoopback"/> is the opt-out). An opt-in <see cref="McpConfig.Network"/> block
    /// exposes it on the LAN behind a required bearer token and an in-app CIDR check (managed-mode only).
    /// </summary>
    [JsonPropertyName("mcp")]
    public McpConfig Mcp { get; set; } = new();

    /// <summary>
    /// The embedded web dashboard (#1562): a second Kestrel host with its own port, kill switch and exposure block, separate
    /// from MCP because the two gate different blast radii. Default off, loopback-only. An opt-in
    /// <see cref="WebConfig.Network"/> block exposes it on the LAN behind a required token (once) then an HMAC session
    /// cookie and an in-app CIDR check (managed-mode only), optionally over TLS (<see cref="WebTlsConfig"/>, #2562). While
    /// LAN-exposed every request authenticates, loopback included. Loopback is exempt from the CIDR test only (#1649).
    /// </summary>
    [JsonPropertyName("web")]
    public WebConfig Web { get; set; } = new();

    /// <summary>
    /// #8184: the opt-in health port for Kubernetes probes, <c>/livez</c> and <c>/readyz</c> and nothing else. FILE-ONLY:
    /// the control plane never writes it, and a change needs a restart. Optional; omit the section entirely.
    /// </summary>
    [JsonPropertyName("health")]
    public HealthConfig Health
    {
        get => _health;

        /* "health": null means off, the same as an absent block (the #5460 heartbeat rule). */
        set => _health = value ?? new();
    }

    private HealthConfig _health = new();

    /// <summary>
    /// #9013: the opt-in Prometheus <c>/metrics</c> port, gauges only behind a bearer token. FILE-ONLY: the control plane never
    /// writes it, and a change needs a restart. Optional; omit the section entirely.
    /// </summary>
    [JsonPropertyName("metrics")]
    public MetricsConfig Metrics
    {
        get => _metrics;

        /* "metrics": null means off, the same as an absent block (the #5460 heartbeat rule). */
        set => _metrics = value ?? new();
    }

    private MetricsConfig _metrics = new();

    /// <summary>
    /// Declared peer stores (#2339): what this store covers and which sibling Darling stores cover the rest of the fleet.
    /// Disclosure only, see <see cref="PeersConfig"/>.
    /// </summary>
    [JsonPropertyName("peers")]
    public PeersConfig Peers { get; set; } = new();

    /// <summary>
    /// The outbound heartbeat (#5450): a GET to a dead-man's-switch URL while the service is collecting, so a check outside
    /// the box alerts when the process stops collecting. File-only like <see cref="Peers"/>, and its URL is a secret no read
    /// surface returns. Off unless <c>heartbeat.url</c> is set. See <see cref="HeartbeatConfig"/>.
    /// </summary>
    [JsonPropertyName("heartbeat")]
    public HeartbeatConfig Heartbeat
    {
        get => _heartbeat;

        /* "heartbeat": null means off, the same as an absent block (#5460): the JSON options here do not honor nullable
           annotations, so a null would otherwise land in this property and fault the loop at shutdown. */
        set => _heartbeat = value ?? new();
    }

    private HeartbeatConfig _heartbeat = new();

    /// <summary>
    /// Read admission (#5506): how many long reads the MCP and web hosts run at once. File-only, like <see cref="Peers"/>;
    /// see <see cref="ReadsConfig"/>. Omit it for the default.
    /// </summary>
    [JsonPropertyName("reads")]
    public ReadsConfig Reads
    {
        get => _reads;

        /* "reads": null means the defaults, the same as an absent block (the #5460 heartbeat rule). */
        set => _reads = value ?? new();
    }

    private ReadsConfig _reads = new();

    /// <summary>
    /// PerfCast (#10531): the saved projection checks' CPU tolerance. File-only, read at start; see <see cref="PerfCastConfig"/>. Omit it for the default.
    /// </summary>
    [JsonPropertyName("perfCast")]
    public PerfCastConfig PerfCast
    {
        get => _perfCast;

        /* "perfCast": null means the defaults, the same as an absent block (the #5460 heartbeat rule). */
        set => _perfCast = value ?? new();
    }

    private PerfCastConfig _perfCast = new();

    /// <summary>
    /// The front door (#6840): one web address and one MCP endpoint that routes to several Darling stores. File-only like
    /// <see cref="Peers"/>. In front-door mode this process holds no store and runs no collector. See <see cref="FrontDoorConfig"/>.
    /// </summary>
    [JsonPropertyName("frontDoor")]
    public FrontDoorConfig FrontDoor
    {
        get => _frontDoor;

        /* "frontDoor": null means off, the same as an absent block (the #5460 heartbeat rule). */
        set => _frontDoor = value ?? new();
    }

    private FrontDoorConfig _frontDoor = new();

    /// <summary>True when this process is a front door (#6840): <c>frontDoor.enabled</c>.</summary>
    [JsonIgnore]
    public bool IsFrontDoor => FrontDoor.Enabled;

    public static string ResolveConfigPath(string? explicitPath = null) =>
        ResolveConfigPath(explicitPath, Environment.GetEnvironmentVariable);

    /// <summary><see cref="ResolveConfigPath(string?)"/> reading the environment through <paramref name="environment"/>, so a
    /// test can supply <c>DARLING_CONFIG</c> without setting it for the whole process.</summary>
    internal static string ResolveConfigPath(string? explicitPath, Func<string, string?> environment)
    {
        if (!string.IsNullOrWhiteSpace(explicitPath))
        {
            return explicitPath;
        }

        var fromEnvironment = environment("DARLING_CONFIG");
        if (!string.IsNullOrWhiteSpace(fromEnvironment))
        {
            return fromEnvironment;
        }

        return Path.Combine(AppContext.BaseDirectory, "darling.json");
    }

    /// <summary>Every env:/file: reference found in the deserialized config, exactly as written, captured
    /// in <see cref="Parse"/> before any resolution. Feeds <see cref="DarlingOwnedSecrets"/>.</summary>
    [JsonIgnore]
    internal List<string> SecretReferencesAsWritten { get; set; } = new();

    /// <summary>#5307: the paths (never the values) of keys under <c>web.network</c> and <c>mcp.network</c>, their
    /// <c>tls</c> blocks, <c>web.network.oidc</c>, each <c>mcp.tokens</c> entry (#7023) and each <c>servers</c> entry (#8239) that no config class declares, e.g. <c>mcp.network.ssl</c>
    /// or <c>servers[0].displayName</c>, found by <see cref="DarlingUnknownKeys"/> in <see cref="Parse"/>. Internal and <c>[JsonIgnore]</c>, so a
    /// serialized config (the diagnostics bundle) never carries it.</summary>
    [JsonIgnore]
    internal List<string> UnknownNetworkKeys { get; set; } = new();

    public static DarlingConfig Load(string? explicitPath = null)
    {
        var path = ResolveConfigPath(explicitPath);
        if (!File.Exists(path))
        {
            throw new FileNotFoundException(
                $"Configuration file not found: {path}. Copy darling.sample.json to darling.json and edit it.", path);
        }

        try
        {
            var loaded = Parse(File.ReadAllText(path));
            DarlingOwnedSecrets.Set(DarlingOwnedSecrets.Compute(loaded, path));
            return loaded;
        }
        catch (UnauthorizedAccessException ex)
        {
            /* The file is restricted on purpose (it holds every stored secret), so a refusal is the expected
               first experience of a new operator: say which group to join instead of a bare access error. */
            throw new UnauthorizedAccessException($"{DarlingOperatorGroup.AccessDeniedAdvice(path)} ({ex.Message})", ex);
        }

    }

    public static DarlingConfig Parse(string json)
    {
        var config = JsonSerializer.Deserialize<DarlingConfig>(json, s_jsonOptions);
        if (config is null)
        {
            throw new InvalidDataException("darling.json is empty or contains only 'null'. Copy darling.sample.json to darling.json and edit it.");
        }

        /* #6468: a file with no "servers" key, or "servers": null, is the same as an empty list (a start with no servers yet). */
        config.Servers ??= new List<MonitoredServer>();

        /* Capture every env:/file: reference AS WRITTEN, before the resolution below overwrites any slot
           with the secret it points at. */
        config.SecretReferencesAsWritten = DarlingOwnedSecrets.CollectReferences(config);
        config.UnknownNetworkKeys = DarlingUnknownKeys.Find(json);

        /* #5240: a reference in a server's own secret slot is one the file declares for that server, so the entry read from
           the file may resolve it even when it is owned. The flags are set here and nowhere from a stored value. */
        foreach (var server in config.Servers)
        {
            if (server is null)
            {
                continue;
            }

            server.EncryptedPasswordDeclaredByFile = DarlingSecrets.DeclaresSecretText(server.EncryptedPassword);
            server.RemediationEncryptedPasswordDeclaredByFile = DarlingSecrets.DeclaresSecretText(server.RemediationEncryptedPassword);
            server.HypotheticalIndexEncryptedPasswordDeclaredByFile = DarlingSecrets.DeclaresSecretText(server.HypotheticalIndexEncryptedPassword);
        }

        if (config.Smtp is not null)
        {
            config.Smtp.EncryptedPasswordDeclaredByFile = DarlingSecrets.DeclaresSecretText(config.Smtp.EncryptedPassword);
        }

        // #1804: postgres.connectionString also takes an env:/file: reference for the whole string, since the password lives
        // inside it. Resolved once here so every consumer (worker, MCP/web hosts, CLI verbs) sees the real string.
        if (config.Postgres?.ConnectionString is { } connectionString && DarlingSecretSource.IsReference(connectionString))
        {
            config.Postgres.ConnectionString = DarlingSecretSource.Resolve(connectionString, "postgres.connectionString");
        }

        return config;
    }

    /// <summary>
    /// Validates the configuration; returns human-readable problems (empty = valid).
    /// Plaintext passwords are accepted (dev convenience) but reported as warnings by the caller.
    /// </summary>
    public IReadOnlyList<string> Validate()
    {
        var problems = new List<string>();

        if (IsFrontDoor)
        {
            /* #6840: a front door has no store of its own, so no postgres section is required of it (and none is read).
               The frontDoor block itself is checked below, with the peers block. */
        }
        else if (Postgres is null)
        {
            problems.Add("postgres section is required.");
        }
        else if (Postgres.Managed)
        {
            /* Managed mode DERIVES the connection string (localhost + port + the generated
               DPAPI-protected credential — see DarlingManagedPostgres); a hand-set string
               would silently win or silently lose depending on code order, so both together
               is a hard config error, not a precedence rule. */
            if (!string.IsNullOrWhiteSpace(Postgres.ConnectionString))
            {
                problems.Add("postgres.managed is true AND postgres.connectionString is set — pick one: " +
                    "managed mode derives the connection string itself (remove connectionString), or remove " +
                    "\"managed\" to use your own PostgreSQL via connectionString.");
            }

            if (Postgres.Port is < 1 or > 65535)
            {
                problems.Add($"postgres.port must be between 1 and 65535 (got {Postgres.Port}).");
            }

            /* #3914: same reasoning as connectionString above — managed mode connects the web dashboard and the
               MCP server as its own viewer and mcp roles, so a hand-set login would silently lose. */
            foreach (var (setting, value) in new[]
            {
                ("postgres.webConnectionString", Postgres.WebConnectionString),
                ("postgres.mcpConnectionString", Postgres.McpConnectionString),
            })
            {
                if (!string.IsNullOrWhiteSpace(value))
                {
                    problems.Add($"postgres.managed is true AND {setting} is set — managed mode connects the web " +
                        "dashboard and the MCP server as its own viewer and mcp roles; remove it, or remove \"managed\" " +
                        "to use your own PostgreSQL.");
                }
            }
        }
        else if (string.IsNullOrWhiteSpace(Postgres.ConnectionString))
        {
            problems.Add("postgres.connectionString is required (or set postgres.managed = true to run the bundled server).");
        }

        /* #8006: a literal key in darling.json is the plaintext secret the setting exists to avoid, so it is fatal rather
           than a warning. The sentence is a constant and never repeats the value. The prefix is tested on the value as
           written, not trimmed: the owned set (DarlingOwnedSecrets.Visit) does the same, so a value with leading
           whitespace that slipped past here would load a key that no owned-secret check covers. */
        if (!string.IsNullOrWhiteSpace(PasswordKey) && !DarlingSecretSource.IsReference(PasswordKey))
        {
            problems.Add(DarlingPasswordKeySource.LiteralRefusal);
        }

        /* Peer-disclosure problems are checked BEFORE the servers early-return so a broken peers block is
           reported even on a config that has no servers yet. */
        /* The AWS role allowlist (#5452): an entry is a role ARN or a 12-digit account id. Fatal like the server
           entries: a typo here would silently leave a role off the list. */
        for (var i = 0; i < (AllowedAwsRoles?.Count ?? 0); i++)
        {
            var entryProblem = Targets.AwsRoleAllowlist.ValidateEntry(AllowedAwsRoles![i]);
            if (entryProblem is not null)
            {
                problems.Add($"allowedAwsRoles[{i}]: {entryProblem}");
            }
        }

        /* #12299: the Azure Monitor credential and subscription list, checked with no servers too, for the same reason. */
        problems.AddRange(AzureMonitorConfig.Validate(AzureMonitor));

        problems.AddRange(PeersConfig.Validate(Peers));
        problems.AddRange(FrontDoorConfig.Validate(FrontDoor));
        /* #5450: the heartbeat block, for the same reason (a broken one is reported even with no servers yet). */
        problems.AddRange(HeartbeatConfig.Validate(Heartbeat));
        /* #10531: the perfCast block, checked with no servers too. */
        problems.AddRange(PerfCastConfig.Validate(PerfCast));

        /* #11788: a negative period is a typo for a number of days, so it is refused rather than read as off. 0 is off.
           #11798: the period becomes a TimeSpan, which throws above TimeSpan.MaxValue.Days, so ten years (3650 days) is the ceiling. */
        if (SchemaFullReadDays < 0 || SchemaFullReadDays > 3650)
        {
            problems.Add($"schemaFullReadDays must be 0 (off) or 1 to 3650 days (got {SchemaFullReadDays}).");
        }

        /* #8184: the health block is not checked here (D-validate). The health port is an optional, default-off endpoint, so a bad
           value there must not stop collection: the health host refuses its own bad config with one Critical line and does not
           listen. See HealthConfig.Problems. */

        /* #6468: no servers is a valid configuration. A first install starts with an empty list and the person adds the
           first server in the Viewer or the web dashboard, so an empty list is not a problem to report here. */
        Servers ??= new List<MonitoredServer>();

        for (int i = 0; i < Servers.Count; i++)
        {
            var server = Servers[i];
            var label = string.IsNullOrWhiteSpace(server.Name) ? $"servers[{i}]" : $"server '{server.Name}'";

            if (string.IsNullOrWhiteSpace(server.Host))
            {
                problems.Add($"{label}: host is required.");
            }

            if (server.UsesSqlAuth || server.UsesServicePrincipal)
            {
                /* Service principal carries the SAME two fields as SQL auth — the client id in username, the
                   client secret in encryptedPassword — so the requirement is identical; only the wording
                   changes so the error names what the operator actually has to supply. */
                if (string.IsNullOrWhiteSpace(server.Username))
                {
                    problems.Add(server.UsesServicePrincipal
                        ? $"{label}: service principal auth requires username (the Entra application/client id)."
                        : $"{label}: sql auth requires username.");
                }

                if (string.IsNullOrWhiteSpace(server.EncryptedPassword) && string.IsNullOrWhiteSpace(server.Password))
                {
                    problems.Add(server.UsesServicePrincipal
                        ? $"{label}: service principal auth requires encryptedPassword (the client secret; preferred, see --encrypt-password) or password."
                        : $"{label}: sql auth requires encryptedPassword (preferred; see --encrypt-password) or password.");
                }
            }
            else if (server.UsesManagedIdentity)
            {
                /* Managed identity has no mandatory field: a system-assigned identity needs nothing, a
                   user-assigned one puts its client id in username. No secret is ever stored. */
            }
            else if (!string.Equals(server.Auth, "integrated", StringComparison.OrdinalIgnoreCase))
            {
                problems.Add($"{label}: auth must be 'integrated', 'sql', 'serviceprincipal', or 'managedidentity' " +
                    $"(got '{server.Auth}'). The interactive Microsoft Entra modes are not supported for a headless collector.");
            }

            // Caught in the pre-flight so the misconfiguration surfaces in --test-connection, not in a log after deployment
            // (MonitoredServerConnection also throws, but only at first connect).
            if (server.IsPostgres && !server.UsesSqlAuth)
            {
                problems.Add(
                    $"{label}: a PostgreSQL target requires auth 'sql' with a username and password " +
                    "(integrated/Kerberos auth is not supported for PostgreSQL targets).");
            }

            if (server.Port is not 0 && server.Port is < 1 or > 65535)
            {
                problems.Add($"{label}: port must be between 1 and 65535 (got {server.Port}).");
            }

            /* The AWS role (#5452): each value's format, an external ID needs a role, and a role needs a
               PostgreSQL target. The texts come from the one validator every surface shares. */
            var awsRole = AwsRoleSettings.Normalize(server.AwsRoleArn);
            var awsProblem = AwsRoleSettings.ValidatePair(awsRole, AwsRoleSettings.Normalize(server.AwsExternalId));
            if (awsProblem is not null)
            {
                problems.Add($"{label}: {awsProblem}");
            }
            else if (awsRole is not null && !server.IsPostgres)
            {
                problems.Add($"{label}: {AwsRoleSettings.RoleNeedsPostgresMessage}");
            }

            /* The Azure resource id (#12299): its shape, PostgreSQL only, a flexible server host, and the name matching the host. */
            if (AzureResourceSettings.Validate(AzureResourceSettings.Normalize(server.AzureResourceId), server.IsPostgres, server.Host) is { } azureProblem)
            {
                problems.Add($"{label}: {azureProblem}");
            }
        }

        return problems;
    }
}

/// <summary>
/// The Postgres store, in two modes. Unmanaged (default): <see cref="ConnectionString"/> points at an existing PostgreSQL
/// and the service never touches its lifecycle. Managed (the shipped default in darling.sample.json):
/// <see cref="Managed"/> = true and the service runs its own bundled PostgreSQL + TimescaleDB via
/// <see cref="DarlingManagedPostgres"/>. The connection string is derived from <see cref="Port"/> and the generated
/// DPAPI-protected credential, so setting <see cref="ConnectionString"/> too is a validation error.
/// </summary>
public sealed class PostgresConfig
{
    [JsonPropertyName("connectionString")]
    public string ConnectionString { get; set; } = "";

    /// <summary>
    /// The web dashboard's store login on a store the service does not manage (#3914), normally the <c>viewer</c> role
    /// <c>tools/provision-roles.sql</c> creates. Same forms as <see cref="ConnectionString"/>, including <c>env:NAME</c> /
    /// <c>file:/path</c> references (#1804). Resolved when the web host starts, so an unreadable reference keeps the dashboard
    /// down with the reason logged instead of stopping collection. Unset: the compose store uses the <c>viewer</c> role the
    /// service provisions, and any other store the owner <see cref="ConnectionString"/> with a startup warning. Setting this
    /// in managed mode is a validation error.
    /// </summary>
    [JsonPropertyName("webConnectionString")]
    public string? WebConnectionString { get; set; }

    /// <summary>
    /// The MCP server's store login on a store the service does not manage (#3914), normally the <c>mcp</c> role
    /// <c>tools/provision-roles.sql</c> creates. Everything <see cref="WebConnectionString"/> says, for the MCP host.
    /// </summary>
    [JsonPropertyName("mcpConnectionString")]
    public string? McpConnectionString { get; set; }

    /// <summary>Run the bundled, service-managed PostgreSQL instead of pointing at an existing one.</summary>
    [JsonPropertyName("managed")]
    public bool Managed { get; set; }

    /// <summary>
    /// The managed server's loopback port. 5641 deliberately avoids PostgreSQL's default 5432 so
    /// the bundled instance can coexist with a PostgreSQL the machine already runs.
    /// </summary>
    [JsonPropertyName("port")]
    public int Port { get; set; } = 5641;

    /// <summary>
    /// The managed server's data directory. Null means %ProgramData%\PerformanceMonitorDarling\pg.
    /// </summary>
    [JsonPropertyName("dataDirectory")]
    public string? DataDirectory { get; set; }

    /// <summary>
    /// Which least-privilege role the interactive Viewer connects as in managed mode (V8): <c>"admin"</c> (default, reads
    /// both schemas and writes the config tables the mute and dismiss surfaces need) or <c>"viewer"</c> (read-only, so the
    /// Viewer's write actions degrade). Ignored by the service (always the owner) and in BYO mode. Unknown values fall back to <c>admin</c>.
    /// </summary>
    [JsonPropertyName("connectAs")]
    public string ConnectAs { get; set; } = "admin";

    /// <summary>
    /// Opt-in network exposure for the managed store. Omit for loopback-only. Managed-mode only, and ignored in BYO with a
    /// warning. An invalid or incomplete field degrades the store to loopback plus LogCritical rather than failing
    /// validation, so the exposure rules live at the point of use, never in the all-fatal <see cref="DarlingConfig.Validate"/>.
    /// See <see cref="PostgresNetworkConfig"/>.
    /// </summary>
    [JsonPropertyName("network")]
    public PostgresNetworkConfig? Network { get; set; }
}

/// <summary>
/// The alert engine's config section. Defaults mirror Lite's <c>App.xaml.cs</c> alert defaults. The long-running-query
/// read shape (max results and the five noise filters) is honored from the store since V20.
/// </summary>
public sealed class AlertsConfig
{
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Whether the service delivers the Server-Unreachable / Server-Restored connect-edge alerts (the headless twin of Lite's
    /// connection-change tray toasts, fired by <see cref="!:DarlingSelfAlertEvaluator"/>). Gated with the master
    /// <c>alerts.enabled</c> switch, not the per-alert toggles. Stored as <c>config_alert_settings.notify_connection_changes</c> (V20).
    /// </summary>
    [JsonPropertyName("notifyConnectionChanges")]
    public bool NotifyConnectionChanges { get; set; } = true;

    /// <summary>#1659 opt-in (V33): announce a server that is already down on its first-ever connect attempt
    /// (a service started mid-outage otherwise never alerts — there was no edge). Default false: the classic
    /// edge-only behavior.</summary>
    public bool NotifyConnectionDownAtStartup { get; set; }

    /// <summary>#1659 opt-in (V33): re-announce a standing outage every N minutes (0 = off). Re-fires deliver
    /// under the SAME "Server Unreachable" metric name so webhook-driven automation keyed on it re-triggers.</summary>
    public int ConnectionRefireMinutes { get; set; }

    /// <summary>#991 (V35): the master switch for the Availability Group alert family (failover, replica disconnect/reconnect,
    /// sync fell behind, database suspended). Default true like <see cref="NotifyConnectionChanges"/>: a fleet with no AGs
    /// collects no AG rows, so the alerts stay silent. Off also skips the per-server AG store read.</summary>
    [JsonPropertyName("notifyAgHealth")]
    public bool NotifyAgHealth { get; set; } = true;

    /// <summary>#991 (V35): "AG Sync Fell Behind" fires when a secondary's <c>secondary_lag_seconds</c> reaches
    /// this (0 = off). Default 300 — five minutes of lag is well past a healthy synchronous or asynchronous
    /// replica on a working network, and short enough to matter before a failover decision.</summary>
    [JsonPropertyName("agLagAlertSeconds")]
    public int AgLagAlertSeconds { get; set; } = 300;

    /// <summary>#991 (V35): the second, independent "AG Sync Fell Behind" trigger — the secondary's
    /// <c>redo_queue_size</c> in KILOBYTES (0 = off, the default). Off by default because a healthy redo queue
    /// size is entirely workload-dependent: it is the knob to reach for once you know your own baseline, and a
    /// shipped guess would page half the fleet on day one.</summary>
    [JsonPropertyName("agRedoQueueAlertKb")]
    public long AgRedoQueueAlertKb { get; set; }

    /// <summary>#1696 (V37): re-announce a still-disconnected AG replica every N minutes (0 = off, the
    /// default). "AG Replica Disconnected" was a pure edge, so a replica down for a week announced it once.
    /// Re-fires deliver under the SAME metric name so webhook automation keyed on it re-triggers.</summary>
    [JsonPropertyName("agDisconnectRefireMinutes")]
    public int AgDisconnectRefireMinutes { get; set; }

    [JsonPropertyName("cpuEnabled")]
    public bool CpuEnabled { get; set; } = true;

    [JsonPropertyName("cpuThresholdPercent")]
    public int CpuThresholdPercent { get; set; } = 80;

    /// <summary>"total" (Lite's default: SQL + other-process CPU) or "sql" (SQL process only).</summary>
    [JsonPropertyName("cpuMode")]
    public string CpuMode { get; set; } = "total";

    [JsonPropertyName("blockingEnabled")]
    public bool BlockingEnabled { get; set; } = true;

    /// <summary>
    /// #7083: blocked events in the window that page, but only when the worst wait among them is also at
    /// least <see cref="BlockingPageRule.CountArmWorstWaitFloorMs"/> (15 seconds, fixed). Default 3.
    /// </summary>
    [JsonPropertyName("blockingCountThreshold")]
    public int BlockingCountThreshold { get; set; } = BlockingPageRule.CountThresholdDefault;

    /// <summary>
    /// #1839: fire when the latest blocking snapshot's total blocked wait reaches this many seconds.
    /// #7083: the same figure is the bar for one blocked event, whose own wait at that figure pages at once. 0 turns both off.
    /// </summary>
    [JsonPropertyName("blockingWaitSecondsThreshold")]
    public int BlockingWaitSecondsThreshold { get; set; } = BlockingPageRule.WaitSecondsThresholdDefault;

    [JsonPropertyName("deadlockEnabled")]
    public bool DeadlockEnabled { get; set; } = true;

    [JsonPropertyName("deadlockCountThreshold")]
    public int DeadlockCountThreshold { get; set; } = 1;

    [JsonPropertyName("poisonWaitEnabled")]
    public bool PoisonWaitEnabled { get; set; } = true;

    /// <summary>Read and reported but no longer consulted by the alert engine since #3539 A4 — see
    /// <see cref="IAlertEngineSettings.PoisonWaitThresholdMs"/>. Kept so an existing darling.json and the
    /// store's control-plane row keep round-tripping.</summary>
    [JsonPropertyName("poisonWaitThresholdMs")]
    public int PoisonWaitThresholdMs { get; set; } = 500;

    /// <summary>The Runnable Queue alert (#5641) switch: runnable tasks per visible online scheduler, averaged over
    /// <see cref="RunnableQueueEvaluator.WindowMinutes"/> minutes. ON by default, like Poison Wait. Persisted as the
    /// store column <c>runnable_queue_enabled</c> (V177).</summary>
    [JsonPropertyName("runnableQueueEnabled")]
    public bool RunnableQueueEnabled { get; set; } = true;

    /// <summary>Runnable Queue Warning bar (#5641), runnable tasks per scheduler, window average. Shipped 8 (the
    /// measurement is on <see cref="RunnableQueueEvaluator"/>). Read through <see cref="RunnableQueueEvaluator.ClampBars"/>.
    /// Store column <c>runnable_queue_warning_per_scheduler</c> (V177).</summary>
    [JsonPropertyName("runnableQueueWarningPerScheduler")]
    public int RunnableQueueWarningPerScheduler { get; set; } = RunnableQueueEvaluator.DefaultWarningPerScheduler;

    /// <summary>Runnable Queue Critical bar (#5641). Shipped 16. Never read below the Warning bar. Store column
    /// <c>runnable_queue_critical_per_scheduler</c> (V177).</summary>
    [JsonPropertyName("runnableQueueCriticalPerScheduler")]
    public int RunnableQueueCriticalPerScheduler { get; set; } = RunnableQueueEvaluator.DefaultCriticalPerScheduler;

    /// <summary>The Client Timeouts alert (#5640) switch: client attentions (a client cancelled or timed out a query) per
    /// minute, from the attention collector. ON by default since #5736 (V216): the bars are relative to each server's own normal rate, and a
    /// 7-day replay of them over a 42-server production store would have paged twice, both at Warning. Persisted as the store column
    /// <c>client_timeouts_enabled</c> (V179, default moved to TRUE by V216).</summary>
    [JsonPropertyName("clientTimeoutsEnabled")]
    public bool ClientTimeoutsEnabled { get; set; } = true;

    /// <summary>Client Timeouts Warning FLOOR (#5640, #5736), attentions per minute over the covered span. Shipped 10. The bar is the higher of this and
    /// the Warning multiple times the server's own baseline. Read through
    /// <see cref="AttentionEvaluator.ClampBars"/>. Store column <c>client_timeouts_warning_per_minute</c> (V179).</summary>
    [JsonPropertyName("clientTimeoutsWarningPerMinute")]
    public int ClientTimeoutsWarningPerMinute { get; set; } = AttentionEvaluator.DefaultWarningPerMinute;

    /// <summary>Client Timeouts Critical FLOOR (#5640, #5736). Shipped 60. Never read below the Warning floor. Store column
    /// <c>client_timeouts_critical_per_minute</c> (V179).</summary>
    [JsonPropertyName("clientTimeoutsCriticalPerMinute")]
    public int ClientTimeoutsCriticalPerMinute { get; set; } = AttentionEvaluator.DefaultCriticalPerMinute;

    /// <summary>Client Timeouts Warning multiple (#5736). The Warning bar is the higher of <see cref="ClientTimeoutsWarningPerMinute"/> (the floor) and
    /// this many times the server's own baseline, the p99.9 of its 3-minute average attention rate over the last 7 days. Shipped 3. Store column
    /// <c>client_timeouts_warning_multiple</c> (V211).</summary>
    [JsonPropertyName("clientTimeoutsWarningMultiple")]
    public int ClientTimeoutsWarningMultiple { get; set; } = AttentionBaselineMath.DefaultWarningMultiple;

    /// <summary>Client Timeouts Critical multiple (#5736). Shipped 10. Never read below the Warning multiple. Store column
    /// <c>client_timeouts_critical_multiple</c> (V211).</summary>
    [JsonPropertyName("clientTimeoutsCriticalMultiple")]
    public int ClientTimeoutsCriticalMultiple { get; set; } = AttentionBaselineMath.DefaultCriticalMultiple;

    /// <summary>The "Identity Capacity" alert (#6875): fires when an identity column is at or past the warning bar (or the critical bar) of
    /// its type's capacity. Ships OFF, like the other alerts that start firing on upgrade. Store column <c>identity_capacity_enabled</c> (V224).</summary>
    [JsonPropertyName("identityCapacityEnabled")]
    public bool IdentityCapacityEnabled { get; set; }

    /// <summary>Percent used at which an identity column warns (default 70). Store column <c>identity_capacity_warning_percent</c> (V224). A per-server or
    /// per-database threshold override (<c>identity_capacity.warning_percent</c>) replaces it.</summary>
    [JsonPropertyName("identityCapacityWarningPercent")]
    public int IdentityCapacityWarningPercent { get; set; } = 70;

    /// <summary>Percent used at which an identity column is critical (default 90). Store column <c>identity_capacity_critical_percent</c> (V224).</summary>
    [JsonPropertyName("identityCapacityCriticalPercent")]
    public int IdentityCapacityCriticalPercent { get; set; } = 90;
    /// <summary>The "Agent Alert Gaps" alert (#6874): fires when a server's SQL Server Agent alert setup has a gap (no alert for severities 19 to
    /// 25 or errors 823 to 825, an alert that tells no operator, a disabled alert, a firing that told no one). Ships OFF, like the other alerts that
    /// start firing on upgrade. Store column <c>agent_alert_gaps_enabled</c> (V222).</summary>
    [JsonPropertyName("agentAlertGapsEnabled")]
    public bool AgentAlertGapsEnabled { get; set; }
    /// <summary>The "Backup Overdue", "Log Backup Overdue" and "CHECKDB Overdue" alerts (#6873): each fires when a database's last full backup (7 days),
    /// last log backup (60 minutes) or last good CHECKDB (14 days) is older than its threshold, judged by <c>DatabaseProtectionBands</c>. All three ship
    /// OFF, like the other alerts that start firing on upgrade. Store columns <c>backup_overdue_enabled</c>, <c>log_backup_overdue_enabled</c> and
    /// <c>checkdb_overdue_enabled</c> (V223).</summary>
    [JsonPropertyName("backupOverdueEnabled")]
    public bool BackupOverdueEnabled { get; set; }

    [JsonPropertyName("logBackupOverdueEnabled")]
    public bool LogBackupOverdueEnabled { get; set; }

    [JsonPropertyName("checkDbOverdueEnabled")]
    public bool CheckDbOverdueEnabled { get; set; }

    /// <summary>The three overdue ages (#7611): a full backup older than this many hours (default 168, 7 days), a log backup older than this many minutes
    /// (default 60) and a good CHECKDB older than this many hours (default 336, 14 days) is overdue. Store columns <c>backup_overdue_threshold_hours</c>,
    /// <c>log_backup_overdue_threshold_minutes</c> and <c>checkdb_overdue_threshold_hours</c> (V245). A per-server or per-database threshold override
    /// (<c>backup_overdue.threshold_hours</c>, <c>log_backup_overdue.threshold_minutes</c>, <c>checkdb_overdue.threshold_hours</c>) replaces each.</summary>
    [JsonPropertyName("backupOverdueThresholdHours")]
    public int BackupOverdueThresholdHours { get; set; } = 168;

    [JsonPropertyName("logBackupOverdueThresholdMinutes")]
    public int LogBackupOverdueThresholdMinutes { get; set; } = 60;

    [JsonPropertyName("checkDbOverdueThresholdHours")]
    public int CheckDbOverdueThresholdHours { get; set; } = 336;

    [JsonPropertyName("longRunningQueryEnabled")]
    public bool LongRunningQueryEnabled { get; set; } = true;

    [JsonPropertyName("longRunningQueryThresholdMinutes")]
    public int LongRunningQueryThresholdMinutes { get; set; } = 30;

    [JsonPropertyName("tempDbSpaceEnabled")]
    public bool TempDbSpaceEnabled { get; set; } = true;

    [JsonPropertyName("tempDbSpaceThresholdPercent")]
    public int TempDbSpaceThresholdPercent { get; set; } = 80;

    /// <summary>The TempDB Log Space alert (#8881): on by default. Stored as <c>config_alert_settings.tempdb_log_space_enabled</c> (V269); the service
    /// replaces this from the store at every start, so the file only seeds a new store.</summary>
    [JsonPropertyName("tempDbLogSpaceEnabled")]
    public bool TempDbLogSpaceEnabled { get; set; } = true;

    /// <summary>Fire when the tempdb log is at or above this percent used (#8881). Stored as
    /// <c>config_alert_settings.tempdb_log_space_threshold_percent</c> (V269).</summary>
    [JsonPropertyName("tempDbLogSpaceThresholdPercent")]
    public int TempDbLogSpaceThresholdPercent { get; set; } = 80;
    /// <summary>
    /// The TempDB Growth Won't Fit alert (#8882): on by default. Kept in <c>config_alert_settings.tempdb_growth_fit_enabled</c> (V270),
    /// so the stored value governs once the row exists and this one seeds a new store.
    /// </summary>
    [JsonPropertyName("tempDbGrowthFitEnabled")]
    public bool TempDbGrowthFitEnabled { get; set; } = true;

    /// <summary>The Instance Restarted alert (#8884): on by default. Stored in <c>config_alert_settings.instance_restarted_enabled</c> (V271).</summary>
    [JsonPropertyName("instanceRestartedEnabled")]
    public bool InstanceRestartedEnabled { get; set; } = true;

    /// <summary>The Memory Dumps alert (#8884): on by default. Stored in <c>config_alert_settings.memory_dumps_enabled</c> (V271).</summary>
    [JsonPropertyName("memoryDumpsEnabled")]
    public bool MemoryDumpsEnabled { get; set; } = true;

    /// <summary>The Severe Error alert (#8890): off by default. Stored in <c>config_alert_settings.severe_error_enabled</c> (V328).</summary>
    [JsonPropertyName("severeErrorEnabled")]
    public bool SevereErrorEnabled { get; set; }

    /// <summary>The Wait Pile-up alert (#10153): off by default. Stored in <c>config_alert_settings.wait_pileup_enabled</c> (V342).</summary>
    [JsonPropertyName("waitPileupEnabled")]
    public bool WaitPileupEnabled { get; set; }

    /// <summary>Wait Pile-up Warning bar (#10153): active requests on one wait type in every collection of the window. Shipped 10. Read through
    /// <see cref="WaitPileupEvaluator.ClampBars"/>. Store column <c>wait_pileup_warning_requests</c> (V342).</summary>
    [JsonPropertyName("waitPileupWarningRequests")]
    public int WaitPileupWarningRequests { get; set; } = WaitPileupEvaluator.DefaultWarningRequests;

    /// <summary>Wait Pile-up Critical bar (#10153). Shipped 20. Never read below the Warning bar. Store column <c>wait_pileup_critical_requests</c> (V342).</summary>
    [JsonPropertyName("waitPileupCriticalRequests")]
    public int WaitPileupCriticalRequests { get; set; } = WaitPileupEvaluator.DefaultCriticalRequests;

    /// <summary>Wait Pile-up window (#10153): how many minutes of collections the pile-up has to last. Shipped 5, read through
    /// <see cref="WaitPileupEvaluator.ClampWindow"/>. Store column <c>wait_pileup_window_minutes</c> (V342).</summary>
    [JsonPropertyName("waitPileupWindowMinutes")]
    public int WaitPileupWindowMinutes { get; set; } = WaitPileupEvaluator.DefaultWindowMinutes;

    /// <summary>The Report Failure alert (#1119): a report server execution that did not succeed. Off by default, like the other alerts that can
    /// fire on upgrade. Stored in <c>config_alert_settings.report_failure_enabled</c> (V363).</summary>
    [JsonPropertyName("reportFailureEnabled")]
    public bool ReportFailureEnabled { get; set; }

    /// <summary>Report Failure lookback (#1119): a failure that ended longer ago than this when it is first seen is not announced. Shipped 60, read
    /// through <see cref="ReportFailureAlert.ClampLookback"/>. Keep it above the ssrs_execution_log collector's interval. Store column
    /// <c>report_failure_lookback_minutes</c> (V363). A per-server threshold override (<c>report_failure.lookback_minutes</c>) replaces it.</summary>
    [JsonPropertyName("reportFailureLookbackMinutes")]
    public int ReportFailureLookbackMinutes { get; set; } = ReportFailureAlert.DefaultLookbackMinutes;

    [JsonPropertyName("lowDiskEnabled")]
    public bool LowDiskEnabled { get; set; } = true;

    /// <summary>Alert when a volume's free space &lt; X% (0 disables this dimension).</summary>
    [JsonPropertyName("lowDiskThresholdPercent")]
    public int LowDiskThresholdPercent { get; set; } = 10;

    /// <summary>Alert when a volume's free space &lt; X GB (0 disables this dimension).</summary>
    [JsonPropertyName("lowDiskThresholdGb")]
    public int LowDiskThresholdGb { get; set; } = 5;

    [JsonPropertyName("pvsEnabled")]
    public bool PvsEnabled { get; set; } = true;

    /// <summary>Alert when an ADR database's PVS reaches X% of its data files (0 disables the check) (#1984).</summary>
    [JsonPropertyName("pvsThresholdPercent")]
    public int PvsThresholdPercent { get; set; } = 40;

    /// <summary>A PVS breach additionally requires at least X GB of PVS — an AND qualifier so small
    /// databases at a high percent never page (0 removes the floor) (#1984).</summary>
    [JsonPropertyName("pvsFloorGb")]
    public int PvsFloorGb { get; set; } = 1;

    /* #2349: the database file-growth alert. Ships OFF -- a new alert that starts firing on upgrade is a bad
       citizen, and the right thresholds are a property of the fleet rather than of the product. */
    public bool FileGrowthEnabled { get; set; }
    /* #3539 A8c: MB per HOUR, averaged over FileGrowthLookbackMinutes. Same column (file_growth_rise_mb), same
       integer, one meaning on every lookback -- the engine scales it to the window at comparison time. */
    public int FileGrowthRiseMb { get; set; } = 10240;
    public int FileGrowthVolumePercent { get; set; } = 60;
    /* The window the rise RATE is averaged over (#3539 A8c) -- it does not rescale the threshold. */
    public int FileGrowthLookbackMinutes { get; set; } = 60;

    /// <summary>#2107: the store volume's self-alert warning percent (was a compile-time 10.0;
    /// 0 disables the check).</summary>
    [JsonPropertyName("selfDiskFreeWarnPercent")]
    public int SelfDiskFreeWarnPercent { get; set; } = 10;

    /// <summary>#3528: the store warning's GB floor. The percent above also requires free space below this many GB, an AND
    /// qualifier so a large volume at a low percent never pages (0 removes the floor). It keeps 400 GB free on a 4 TB volume
    /// from reading as "act now".</summary>
    [JsonPropertyName("selfDiskFreeWarnGb")]
    public int SelfDiskFreeWarnGb { get; set; } = 50;

    /// <summary>#9000: the Store Growth alert's switch. On by default. Stored as <c>config_alert_settings.self_store_growth_enabled</c> (V276).</summary>
    [JsonPropertyName("selfStoreGrowthEnabled")]
    public bool SelfStoreGrowthEnabled { get; set; } = true;

    /// <summary>#9000: the whole store's mean size over the last 24 hours must be at least this many GB above the 24 hours before for Store
    /// Growth to fire, on top of growing 3 times faster than its own baseline at a new 14-day high, or two days running and still climbing (#10789, #10881). 0 removes the
    /// floor. Stored as <c>config_alert_settings.self_store_growth_floor_gb</c> (V276).</summary>
    [JsonPropertyName("selfStoreGrowthFloorGb")]
    public int SelfStoreGrowthFloorGb { get; set; } = 5;

    /// <summary>#9000: the same floor for one object (a hypertable, a dimension table or a continuous aggregate). 0 removes the floor. Stored as
    /// <c>config_alert_settings.self_store_growth_object_floor_gb</c> (V276).</summary>
    [JsonPropertyName("selfStoreGrowthObjectFloorGb")]
    public int SelfStoreGrowthObjectFloorGb { get; set; } = 2;

    /// <summary>#2107: how long collection may go quiet before Collection Stopped / Agent Not
    /// Running fire (was a compile-time 30 minutes). Defaults to the shared constant behind the
    /// display's Offline band, so the two definitions of "collection stopped" agree out of the
    /// box (#2794); widening it here widens only the ALERT window.</summary>
    [JsonPropertyName("collectionStaleMinutes")]
    public int CollectionStaleMinutes { get; set; } = ServerHealthThresholds.CollectionStoppedMinutesDefault;

    /// <summary>#2107: the Collection Stopped fast path — consecutive failures with zero successes
    /// that fire without waiting out the staleness window (was a compile-time 10).</summary>
    [JsonPropertyName("collectionFailureThreshold")]
    public int CollectionFailureThreshold { get; set; } = 10;

    /// <summary>#2107: the low-disk CRITICAL severity tier's percent floor (#1136 — grades the
    /// target-volume alert; was a compile-time 3.0).</summary>
    [JsonPropertyName("diskCriticalFreePercent")]
    public int DiskCriticalFreePercent { get; set; } = 3;

    /// <summary>#2107: the low-disk CRITICAL severity tier's GB floor (was a compile-time 2.0).</summary>
    [JsonPropertyName("diskCriticalFreeGb")]
    public int DiskCriticalFreeGb { get; set; } = 2;

    /// <summary>#2107: the analysis notification cooldown — the shared engine clamps [30, 10080]
    /// and Lite always passed a configured value through; Darling hardcoded 360.</summary>
    [JsonPropertyName("analysisNotifyCooldownMinutes")]
    public int AnalysisNotifyCooldownMinutes { get; set; } = 360;

    /// <summary>#2136: the Store Job Over Cadence warning threshold. A store background job whose last run reaches this
    /// percent of its schedule interval fires the Warning tier. The Critical tier is fixed at 100.
    ///
    /// <para>#3060: the default is <see cref="TimescaleSupport.RefreshSlotPercentOfHourlyCadence"/>, named so the seed and
    /// that constant cannot disagree (see it for why the figure is anchored on V57's column default). DarlingSelfAlertTests
    /// pins this seed equal to the rung text.</para></summary>
    [JsonPropertyName("storeJobCadenceWarnPercent")]
    public int StoreJobCadenceWarnPercent { get; set; } = TimescaleSupport.RefreshSlotPercentOfHourlyCadence;

    /// <summary>#3297 (V119): the Retention Held WARNING tier, how many times its configured horizon a retention policy held
    /// by the rollup-coverage gate must be holding before the hold is reported (#3296).
    ///
    /// <para>The seed is <see cref="TimescaleSupport.RetentionHoldWarnRatioDefault"/>, named so it and the V119 column default
    /// cannot disagree (#3060). <c>DarlingAlertSettings</c> clamps it on read.</para></summary>
    [JsonPropertyName("retentionHoldWarnRatio")]
    public double RetentionHoldWarnRatio { get; set; } = TimescaleSupport.RetentionHoldWarnRatioDefault;

    /// <summary>#3297 (V119): the Retention Held CRITICAL tier, seeded from
    /// <see cref="TimescaleSupport.RetentionHoldCriticalRatioDefault"/> for the reason its warning sibling
    /// above is. A value below the warning tier is not invalid — it means every fire is Critical, which is
    /// what setting it there asks for.</summary>
    [JsonPropertyName("retentionHoldCriticalRatio")]
    public double RetentionHoldCriticalRatio { get; set; } = TimescaleSupport.RetentionHoldCriticalRatioDefault;

    /// <summary>#3444 (V122): how many distinct deadlocks inside the rolling window fire the PostgreSQL Deadlocks alert.
    /// The seed is <see cref="PostgresAlertEvaluator.DeadlockCountThresholdDefault"/>, named so it and the V122 column default
    /// cannot disagree (#3060). <c>DarlingAlertSettings</c> clamps it on read.
    ///
    /// <para>Separate from <see cref="DeadlockCountThreshold"/> because the engines count with different instruments (captured
    /// graphs vs deadlocks parsed from the server log). The <c>enabled</c> switch is shared (<see cref="DeadlockEnabled"/>).</para></summary>
    [JsonPropertyName("pgDeadlockCountThreshold")]
    public int PgDeadlockCountThreshold { get; set; } = PostgresAlertEvaluator.DeadlockCountThresholdDefault;

    /// <summary>#3444 (V122): how many distinct root blockers inside the rolling window fire the PostgreSQL Blocking alert
    /// (#7083), seeded from <see cref="PostgresAlertEvaluator.BlockingCountThresholdDefault"/>.
    ///
    /// <para>Separate from <see cref="BlockingCountThreshold"/>: that one counts engine-recorded blocked-process reports, this
    /// one counts roots found in a periodic sample of <c>pg_stat_activity</c>. <see cref="BlockingEnabled"/> is shared.</para></summary>
    [JsonPropertyName("pgBlockingCountThreshold")]
    public int PgBlockingCountThreshold { get; set; } = PostgresAlertEvaluator.BlockingCountThresholdDefault;

    /// <summary>#3466 (V124): whether the scheduled fleet sweep runs at all. Not the alert master switch's business: sweeps
    /// under <c>alerts.enabled: false</c> keep publishing and carry the would-have-paged ledger, so this is the sweep's own
    /// switch, like <c>analysis.enabled</c>.</summary>
    [JsonPropertyName("fleetSweepEnabled")]
    public bool FleetSweepEnabled { get; set; } = true;

    /// <summary>#3466 (V124): how often the fleet sweep runs, in minutes, seeded from
    /// <see cref="FleetSweepCadence.DefaultIntervalMinutes"/> so it and the V124 column default cannot disagree (#3060).
    /// The worker clamps it on read to <see cref="FleetSweepCadence.IntervalMinutesFloor"/> to
    /// <see cref="FleetSweepCadence.IntervalMinutesCeiling"/>, the bounds <c>update_alert_settings</c> enforces.</summary>
    [JsonPropertyName("fleetSweepIntervalMinutes")]
    public int FleetSweepIntervalMinutes { get; set; } = FleetSweepCadence.DefaultIntervalMinutes;

    /// <summary>#3368 (V120): the deadlock health band's WARNING tier, in deadlocks per hour normalised over the window a card
    /// counted them in. The right rate differs per workload (#3297).
    ///
    /// <para>The seed is <see cref="ServerHealthThresholds.DeadlockWarnPerHourDefault"/>, named so it and the V120 column
    /// default cannot disagree (#3060). <c>DeadlockRateThresholds</c> clamps it on read.</para></summary>
    [JsonPropertyName("deadlockWarnPerHour")]
    public double DeadlockWarnPerHour { get; set; } = ServerHealthThresholds.DeadlockWarnPerHourDefault;

    /// <summary>#3368 (V120): the deadlock health band's CRITICAL tier, seeded from
    /// <see cref="ServerHealthThresholds.DeadlockCriticalPerHourDefault"/> for the reason its warning sibling
    /// above is. A value below the warning tier is not invalid — it means every banded rate is Critical,
    /// which is what setting it there asks for.</summary>
    [JsonPropertyName("deadlockCriticalPerHour")]
    public double DeadlockCriticalPerHour { get; set; } = ServerHealthThresholds.DeadlockCriticalPerHourDefault;

    /// <summary>#6927 (V228): the blocking health band's WARNING tier, blocked waits per hour (#7028, the unit blocking.count_threshold uses) over the window a card
    /// counted them in. Seeded from <see cref="ServerHealthThresholds.BlockingWarnPerHour"/>, named rather than restated, so a store
    /// that never sets it bands as every earlier build did. <c>BlockingBandThresholds</c> clamps it on read.</summary>
    [JsonPropertyName("blockingWarnPerHour")]
    public double BlockingWarnPerHour { get; set; } = ServerHealthThresholds.BlockingWarnPerHour;

    /// <summary>#6927 (V228): the blocking health band's CRITICAL tier, waits per hour, seeded from
    /// <see cref="ServerHealthThresholds.BlockingCriticalPerHour"/>.</summary>
    [JsonPropertyName("blockingCriticalPerHour")]
    public double BlockingCriticalPerHour { get; set; } = ServerHealthThresholds.BlockingCriticalPerHour;

    /// <summary>#6927 (V228): the blocking band's WARNING bar on the longest single block, seconds, seeded from
    /// <see cref="ServerHealthThresholds.BlockingWarnWaitSeconds"/>.</summary>
    [JsonPropertyName("blockingWarnWaitSeconds")]
    public double BlockingWarnWaitSeconds { get; set; } = ServerHealthThresholds.BlockingWarnWaitSeconds;

    /// <summary>#6927 (V228): the blocking band's CRITICAL bar on the longest single block, seconds, seeded from
    /// <see cref="ServerHealthThresholds.BlockingCriticalWaitSeconds"/>.</summary>
    [JsonPropertyName("blockingCriticalWaitSeconds")]
    public double BlockingCriticalWaitSeconds { get; set; } = ServerHealthThresholds.BlockingCriticalWaitSeconds;

    /// <summary>#7028 (V230): the blocking band's WARNING bar on the longest total blocked wait in one sampled snapshot, seconds. 0 means the
    /// tier is off, as the Blocking Wait Time alert's own bar does at 0. Valid values are 0 and 1 to 86400. When both tiers are above 0, critical
    /// is at least warn. <c>BlockingBandThresholds</c> clamps it on read.</summary>
    [JsonPropertyName("blockingWarnSnapshotWaitSeconds")]
    public double BlockingWarnSnapshotWaitSeconds { get; set; }

    /// <summary>#7028 (V230): the blocking band's CRITICAL bar on the longest total blocked wait in one sampled snapshot, seconds. 0 means off.</summary>
    [JsonPropertyName("blockingCriticalSnapshotWaitSeconds")]
    public double BlockingCriticalSnapshotWaitSeconds { get; set; }

    /// <summary>The scheduled Daily Health Report (#7041): one report a day through the alert pipeline, as the "Daily Health Report" metric. Ships OFF.
    /// Store column <c>daily_report_enabled</c> (V232).</summary>
    [JsonPropertyName("dailyReportEnabled")]
    public bool DailyReportEnabled { get; set; }

    /// <summary>The local time of day (<c>HH:mm</c>, in <see cref="DailyReportTimeZone"/>) the Daily Health Report goes out; it covers the 24 hours before.
    /// Store column <c>daily_report_send_at</c> (V232).</summary>
    [JsonPropertyName("dailyReportSendAt")]
    public string DailyReportSendAt { get; set; } = Reports.DailyHealthReportSettings.DefaultSendAt;

    /// <summary>The report's time zone id; NULL means the service host's local zone. Store column <c>daily_report_time_zone</c> (V232).</summary>
    [JsonPropertyName("dailyReportTimeZone")]
    public string? DailyReportTimeZone { get; set; }

    /// <summary>The report's title; NULL means "Daily Health Report". Store column <c>daily_report_title</c> (V232).</summary>
    [JsonPropertyName("dailyReportTitle")]
    public string? DailyReportTitle { get; set; }

    [JsonPropertyName("longRunningJobEnabled")]
    public bool LongRunningJobEnabled { get; set; } = true;

    [JsonPropertyName("longRunningJobMultiplier")]
    public int LongRunningJobMultiplier { get; set; } = 3;

    /// <summary>#10165: also fire the Long-Running Job alert when a running job that has a successful run in its 30-day history has run at least this
    /// many minutes. 0 is off.</summary>
    [JsonPropertyName("longRunningJobMaxMinutes")]
    public int LongRunningJobMaxMinutes { get; set; } = 0;

    [JsonPropertyName("failedJobEnabled")]
    public bool FailedJobEnabled { get; set; } = true;

    [JsonPropertyName("failedJobLookbackMinutes")]
    public int FailedJobLookbackMinutes { get; set; } = 60;

    /// <summary>Master switch for the database-state alert (fire when a database's current state
    /// deviates from its expected baseline/override state). Per-database expected states live in the
    /// config.database_state_expected table, not here.</summary>
    [JsonPropertyName("databaseStateEnabled")]
    public bool DatabaseStateEnabled { get; set; } = true;

    /// <summary>Minimum minutes between repeated notifications for the same alert condition.</summary>
    [JsonPropertyName("cooldownMinutes")]
    public int CooldownMinutes { get; set; } = 5;

    /// <summary>Databases excluded from blocking/deadlock/long-running-query alert evaluation.</summary>
    [JsonPropertyName("excludedDatabases")]
    public List<string> ExcludedDatabases { get; set; } = new();

    /// <summary>Mount points the Volume Free Space alert ignores on every server (#6098), stored in
    /// <c>config_alert_settings.excluded_volumes</c> (V200) beside <c>excluded_databases</c>, and the store row wins
    /// over this file after the first seed. Matched by <see cref="PerformanceMonitor.Alerting.VolumeExclusions"/>:
    /// the whole mount point, case-insensitive, a trailing <c>\</c> or <c>/</c> on either side ignored.</summary>
    [JsonPropertyName("excludedVolumes")]
    public List<string> ExcludedVolumes { get; set; } = new();

    /// <summary>
    /// How deadlock/blocking alerts are delivered (#1141): <see cref="AlertNotificationMode.Summary"/> (one batched card per
    /// cycle, the default, matching Lite) or <see cref="AlertNotificationMode.PerEvent"/> (one notification per distinct
    /// incident, capped at <see cref="PerEventMax"/> with a trailing "+N more"). A per-server override
    /// (<see cref="MonitoredServer.AlertDeliveryModeOverride"/>) wins via <c>AlertDeliveryModeResolver</c>. Stored as
    /// <c>config_alert_settings.delivery_mode</c>.
    /// </summary>
    [JsonPropertyName("deliveryMode")]
    [JsonConverter(typeof(JsonStringEnumConverter))]
    public AlertNotificationMode DeliveryMode { get; set; } = AlertNotificationMode.Summary;

    /// <summary>Per-event mode's cap on incidents delivered individually per cycle before the trailing
    /// "+N more" batch (#1141); clamped 1–100 when applied. Defaults to <see cref="AlertDefaults.PerEventMax"/>, the figure Lite
    /// ships too. Stored as <c>config_alert_settings.per_event_max</c>.</summary>
    [JsonPropertyName("perEventMax")]
    public int PerEventMax { get; set; } = AlertDefaults.PerEventMax;

    /* The long-running-query read shape (V20 control-plane knobs) — the row cap + the five noise-filter
       opt-outs the shared AlertEngine forwards to GetLongRunningQueriesAsync. Defaults match Lite's App.*
       (5 rows, every filter on) so an un-customized store suppresses the same noise it always did; stored as
       config_alert_settings.long_running_query_*. */

    /// <summary>Row cap for the long-running-query read (clamped 1–1000 when applied; default 5).</summary>
    [JsonPropertyName("longRunningQueryMaxResults")]
    public int LongRunningQueryMaxResults { get; set; } = 5;

    /// <summary>Exclude sessions waiting on SP_SERVER_DIAGNOSTICS (default true).</summary>
    [JsonPropertyName("longRunningQueryExcludeSpServerDiagnostics")]
    public bool LongRunningQueryExcludeSpServerDiagnostics { get; set; } = true;

    /// <summary>Exclude WAITFOR / BROKER_RECEIVE_WAITFOR sessions (default true).</summary>
    [JsonPropertyName("longRunningQueryExcludeWaitFor")]
    public bool LongRunningQueryExcludeWaitFor { get; set; } = true;

    /// <summary>Exclude backups (default true): requests whose command or statement is BACKUP or RESTORE, and the BACKUPTHREAD and BACKUPIO waits.</summary>
    [JsonPropertyName("longRunningQueryExcludeBackups")]
    public bool LongRunningQueryExcludeBackups { get; set; } = true;

    /// <summary>Exclude XE_LIVE_TARGET_TVF sessions (default true).</summary>
    [JsonPropertyName("longRunningQueryExcludeMiscWaits")]
    public bool LongRunningQueryExcludeMiscWaits { get; set; } = true;

    /// <summary>Exclude CDC capture sessions (default true).</summary>
    [JsonPropertyName("longRunningQueryExcludeCdc")]
    public bool LongRunningQueryExcludeCdc { get; set; } = true;

    /// <summary>
    /// The Long-Running Query opt-out's <c>program_name</c> arm (#3653 A5): sessions whose program name starts with an entry
    /// are not evaluated by the alert at all, not read into the decision, not counted, not fingerprinted. Case-insensitive
    /// prefix, no wildcards. <c>LongRunningQueryExclusions</c> applies the rule in the read and ahead of its row cap, since a
    /// post-read drop would let permanent background requests fill the cap. Stored as
    /// <c>config_alert_settings.long_running_query_excluded_program_name_prefixes</c> (<c>text[]</c>, V135), and the store row
    /// wins over this file.
    ///
    /// <para>The seeded default <c>SQLAgent - TSQL JobStep</c> covers SQL Agent job steps, the largest long-running population
    /// in a 7-day read of one large production store. It is a prefix because the program name embeds the job id. An operator
    /// clearing the list stores an empty array, which excludes nothing on this arm.</para>
    /// </summary>
    [JsonPropertyName("longRunningQueryExcludedProgramNamePrefixes")]
    public List<string> LongRunningQueryExcludedProgramNamePrefixes { get; set; } = LongRunningQueryExclusions.DefaultProgramNamePrefixes.ToList();

    /// <summary>The knob's <c>login_name</c> arm (#3653 A5): exact, case-insensitive (a prefix would let <c>svc</c> swallow
    /// <c>svc_owner</c>), for service principals whose program name is a generic driver string. A session is excluded when
    /// either arm matches and counted once, under the prefix. Stored as
    /// <c>config_alert_settings.long_running_query_excluded_logins</c> (V135). The seeded default is
    /// <c>NT AUTHORITY\SYSTEM</c> and <c>NT AUTHORITY\NETWORK SERVICE</c>, whose sessions ran for days (CDC-capture shaped).</summary>
    [JsonPropertyName("longRunningQueryExcludedLogins")]
    public List<string> LongRunningQueryExcludedLogins { get; set; } = LongRunningQueryExclusions.DefaultLogins.ToList();
}

/// <summary>
/// The scheduled-analysis cadence and delivery knobs (control-plane Stage 1), stored in the analysis columns of
/// <c>config_alert_settings</c>. Defaults mirror Lite's <c>App.*</c> analysis defaults (30-minute interval clamped to
/// 5-360, notify-severity 1.5 clamped to 0-2) except <see cref="NotificationsEnabled"/>, which is true to keep Darling's
/// shipped notify-on default.
/// </summary>
public sealed class AnalysisConfig
{
    /// <summary>Whether the scheduled analysis pipeline runs (findings still require notify gating).</summary>
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; } = true;

    /// <summary>How often scheduled analysis runs, per server (clamped 5–360 when applied).</summary>
    [JsonPropertyName("intervalMinutes")]
    public int IntervalMinutes { get; set; } = 30;

    /// <summary>Whether findings are delivered to the notification channels (analysis still runs + persists).</summary>
    [JsonPropertyName("notificationsEnabled")]
    public bool NotificationsEnabled { get; set; } = true;

    /// <summary>Minimum finding severity (0.0–2.0) to notify on — the shared AnalysisNotificationService floor.</summary>
    [JsonPropertyName("notifySeverity")]
    public double NotifySeverity { get; set; } = 1.5;

    /// <summary>
    /// Where a notify-worthy but uncorroborated finding goes (#3712): <c>digest</c> (default) or <c>page</c>, see
    /// <c>FindingRouting</c>. A string so a hand-edited bad value parses to "no opinion" (<c>DarlingAlertSettings</c> falls
    /// through it) instead of failing the config load.
    ///
    /// <para>This is the file half of a two-source knob. The store half is <see cref="StoreUncorroboratedRoute"/> (V137
    /// <c>config_alert_settings.analysis_uncorroborated_route</c>), and a non-NULL store value wins over the file. Only a NULL
    /// column defers to this value, and only an unparseable value here defers to <c>digest</c>.</para>
    ///
    /// <para>It stays a distinct member because <c>StoreConfigProvider.ApplyToConfig</c> swaps <c>config.Analysis</c> wholesale
    /// on every reload, so <c>LoadViewAsync</c> carries this value across the swap. Folding the column into it would lose the
    /// file's value, and clearing the store column back to NULL would leave nothing to govern.</para>
    /// </summary>
    [JsonPropertyName("uncorroboratedRoute")]
    public string UncorroboratedRoute { get; set; } = PerformanceMonitor.Notifications.FindingRouting.DigestText;

    /// <summary>
    /// The store half of the #3712 route knob: <c>config.config_alert_settings.analysis_uncorroborated_route</c> (V137,
    /// nullable <c>text</c> under a CHECK admitting only <c>digest</c> / <c>page</c>), swapped in with the section on every
    /// reload. NULL means "not set in the store, the file-level <see cref="UncorroboratedRoute"/> governs". The seed
    /// deliberately does not copy the file's value in, or that third state would be unreachable.
    ///
    /// <para><c>JsonIgnore</c> on purpose: a value that could also be typed into the file has two authors and no tiebreak
    /// (#3314). The store read is the only writer. A value that is neither spelling (possible if the CHECK was dropped by hand)
    /// is treated as NULL and logged once per reload by <c>LoadViewAsync</c>.</para>
    /// </summary>
    [JsonIgnore]
    public string? StoreUncorroboratedRoute { get; set; }
}

/// <summary>
/// The darling.json face of <see cref="PerformanceMonitor.Analysis.ForcePlanBotSettings"/> (#2138). File-level in phase 1
/// (no <c>config_service</c> columns yet), so a store reload does not change these values. It is a separate JSON-shaped
/// class so the wire names stay stable if the policy record grows. Every default is the safe state.
///
/// <para>The self-review knobs (<c>firstReviewMinutes</c>, <c>finalReviewMinutes</c>, <c>minReviewExecutions</c>,
/// <c>netBenefitRatio</c>) are inputs to <see cref="PerformanceMonitor.Analysis.ForcePlanSelfReview"/>. They are carried
/// even though phase 1 places no force, so the rules a live force would be judged by are settled before the write path exists.</para>
/// </summary>
public sealed class ForcePlanBotFileConfig
{
    /// <summary>Global gate 1 — false (default) means the bot evaluates nothing at all.</summary>
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    /// <summary>Global gate 2 — true (default) journals decisions without touching any server.</summary>
    [JsonPropertyName("dryRun")]
    public bool DryRun { get; set; } = true;

    /// <summary>The bot's own action floor on regression_factor (detection fires at 2; this can be raised independently).</summary>
    [JsonPropertyName("minRegressionFactor")]
    public double MinRegressionFactor { get; set; } = 2.0;

    /// <summary>One journaled decision per (server, database, query) per this window.</summary>
    [JsonPropertyName("queryCooldownHours")]
    public int QueryCooldownHours { get; set; } = 24;

    /// <summary>Rolling 24h cap on actionable decisions per server.</summary>
    [JsonPropertyName("maxActionsPerServerPerDay")]
    public int MaxActionsPerServerPerDay { get; set; } = 3;

    /// <summary>Failed forces within the cooldown window that block a query from further forcing.</summary>
    [JsonPropertyName("failedForceThreshold")]
    public int FailedForceThreshold { get; set; } = 2;

    /// <summary>The failure-memory window in hours (a sliding window, not a permanent flag).</summary>
    [JsonPropertyName("failedForceCooldownHours")]
    public int FailedForceCooldownHours { get; set; } = 168;

    /// <summary>First self-review checkpoint after a live force, in minutes. Read by the review
    /// state machine, which the write path (#2731) drives — nothing in phase 1 places a force.</summary>
    [JsonPropertyName("firstReviewMinutes")]
    public int FirstReviewMinutes { get; set; } = 60;

    /// <summary>Final (terminal) self-review checkpoint, in minutes.</summary>
    [JsonPropertyName("finalReviewMinutes")]
    public int FinalReviewMinutes { get; set; } = 1440;

    /// <summary>Executions required before a checkpoint judges cost, and the executions limb of the
    /// operator flow's post-eviction observation window.</summary>
    [JsonPropertyName("minReviewExecutions")]
    public int MinReviewExecutions { get; set; } = 25;

    /// <summary>The elapsed limb of the post-eviction observation window, in minutes — the operator flow
    /// observes until whichever of the two limbs fires first.</summary>
    [JsonPropertyName("observationWindowMinutes")]
    public int ObservationWindowMinutes { get; set; } = 30;

    /// <summary>Post-force cpu/exec must be at or below this fraction of the baseline, or the review unforces.</summary>
    [JsonPropertyName("netBenefitRatio")]
    public double NetBenefitRatio { get; set; } = 0.75;

    /// <summary>The clamped policy settings this file section resolves to.</summary>
    public PerformanceMonitor.Analysis.ForcePlanBotSettings ToSettings() =>
        new PerformanceMonitor.Analysis.ForcePlanBotSettings
        {
            Enabled = Enabled,
            DryRun = DryRun,
            MinRegressionFactor = MinRegressionFactor,
            QueryCooldownHours = QueryCooldownHours,
            MaxActionsPerServerPerDay = MaxActionsPerServerPerDay,
            FailedForceThreshold = FailedForceThreshold,
            FailedForceCooldownHours = FailedForceCooldownHours,
            FirstReviewMinutes = FirstReviewMinutes,
            FinalReviewMinutes = FinalReviewMinutes,
            MinReviewExecutions = MinReviewExecutions,
            ObservationWindowMinutes = ObservationWindowMinutes,
            NetBenefitRatio = NetBenefitRatio,
        }.Normalize();
}

/// <summary>
/// SMTP alert delivery. Port/SSL/cooldown defaults mirror Lite's (587 / SSL on / 15 minutes).
/// </summary>
public sealed class SmtpConfig
{
    [JsonPropertyName("host")]
    public string Host { get; set; } = "";

    [JsonPropertyName("port")]
    public int Port { get; set; } = 587;

    [JsonPropertyName("useSsl")]
    public bool UseSsl { get; set; } = true;

    [JsonPropertyName("username")]
    public string? Username { get; set; }

    /// <summary>DPAPI-LocalMachine-protected SMTP password, base64 — produced by --encrypt-password.</summary>
    [JsonPropertyName("encryptedPassword")]
    public string? EncryptedPassword { get; set; }

    /// <summary>Whether darling.json itself declares <see cref="EncryptedPassword"/> as it stands (the
    /// <see cref="MonitoredServer.EncryptedPasswordDeclaredByFile"/> rule, for the SMTP slot, #5366).</summary>
    [JsonIgnore]
    internal bool EncryptedPasswordDeclaredByFile { get; set; }

    /// <summary>The pin taken at upgrade for the SMTP slot, when the store holds one (#5366).</summary>
    [JsonIgnore]
    internal LegacyPin? SecretPin { get; set; }

    /// <summary>True while the one-time pin step is waiting to run when the configuration is read (#5456, #9749). An old-format
    /// password with no pin then opens once the step has run, so its refusal says to wait and is not a failure that needs an operator.</summary>
    [JsonIgnore]
    internal bool SecretPinWaiting { get; set; }

    /// <summary>The binding a sealed SMTP password must have been sealed for.</summary>
    [JsonIgnore]
    internal PasswordBinding SecretBinding => PasswordBinding.ForSmtp(Host, Port, UseSsl, Username);

    /// <summary>
    /// The SMTP password as a literal or an <c>env:</c>/<c>file:</c> reference (#1804, <see cref="DarlingSecretSource"/>).
    /// <see cref="EncryptedPassword"/> stays preferred where both are set (Windows). A reference is the supported non-Windows
    /// shape and does not count as plaintext-in-config.
    /// </summary>
    [JsonPropertyName("password")]
    public string? Password { get; set; }

    [JsonPropertyName("from")]
    public string From { get; set; } = "";

    /// <summary>Comma-separated recipient list.</summary>
    [JsonPropertyName("to")]
    public string To { get; set; } = "";

    /// <summary>Email/webhook channel cooldown between repeated alerts (Lite's default 15).</summary>
    [JsonPropertyName("emailCooldownMinutes")]
    public int EmailCooldownMinutes { get; set; } = 15;

    /// <summary>
    /// Opt-in (V187, #5825, <c>config_notification.email_send_resolutions</c>): when an alert clears, email the resolution to
    /// the recipients its fire reached. A notification route can override it (<see cref="NotificationRouteResolutions"/>).
    /// </summary>
    [JsonPropertyName("emailSendResolutions")]
    public bool SendResolutions { get; set; } = false;
}

/// <summary>
/// The embedded MCP server's config. Port 5152 keeps the local MCP family from colliding (Dashboard 5150, Lite 5151,
/// Darling 5152). Loopback-only by default, with a bearer token required there too unless
/// <see cref="AllowTokenlessLoopback"/> is on. The optional <see cref="Network"/> block opts into LAN exposure behind a
/// required bearer token and an in-app CIDR check (managed-mode only).
/// </summary>
public sealed class McpConfig
{
    /// <summary>Default off, like both apps' mcp_enabled.
    /// <para>A first-run seed only (#2389): once the store is seeded <c>config.config_service.mcp_enabled</c> is authoritative,
    /// so editing this on a seeded box changes nothing. Use <c>--enable-mcp</c>/<c>--disable-mcp</c> or the Viewer's Settings.
    /// <see cref="Network"/> is the opposite: file-only with no store equivalent. The supervisor reports when the planes differ.</para></summary>
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    /// <summary>A first-run SEED only, like <see cref="Enabled"/> — <c>config.config_service.mcp_port</c> wins
    /// on a seeded store.</summary>
    [JsonPropertyName("port")]
    public int Port { get; set; } = 5152;

    /// <summary>
    /// Default off. Offers the MCP tools that change monitoring configuration (alert settings and routes, mute rules, custom
    /// alert rules, Custom Views, the analysis mute). File-only and restart-only, like <see cref="Network"/>. Writes are
    /// offered only when a bearer token also resolves (<see cref="McpNetworkConfig.EncryptedToken"/> or
    /// <see cref="McpNetworkConfig.Token"/>), and every request must then present it, loopback included. See <c>DarlingMcpWritePolicy</c>.
    /// </summary>
    [JsonPropertyName("allowWrites")]
    public bool AllowWrites { get; set; }

    /// <summary>
    /// Default off. Additionally offers <c>add_servers</c>, <c>edit_server</c>, <c>remove_server</c> and
    /// <c>set_server_action</c>. The first three change the servers this service connects to as its own account.
    /// <c>set_server_action</c> turns one server's switch for an agent action on or off. No effect unless
    /// <see cref="AllowWrites"/> is on.
    /// </summary>
    [JsonPropertyName("allowServerAdmin")]
    public bool AllowServerAdmin { get; set; }

    /// <summary>
    /// Default off (#5632 Phase A). Offers the investigation tools (<c>claim_investigation_request</c>,
    /// <c>post_investigation_message</c>, <c>submit_investigation_report</c>), the Level 2 agent action tools, and the two
    /// change window tools (#9485, #10130), which take no <c>agent_action</c>. Every action call needs an <c>agent_action</c>
    /// argument and a live claim, and the actions need <c>agent_actions_enabled</c>. The store actions need a Level 2 route.
    /// The server actions need a Level 3 request, the server's own action switch (default off) and a remediation login
    /// reference. Served only when a bearer token resolves and <see cref="AllowWrites"/> is off: one token cannot tell an agent
    /// from a person, so with both on the investigation tools stay off and the start logs one Critical line. File-only and
    /// restart-only. The two investigation reads need no setting.
    /// </summary>
    [JsonPropertyName("allowInvestigations")]
    public bool AllowInvestigations { get; set; }

    /// <summary>
    /// Default on (#7414). Under <see cref="AllowInvestigations"/> an agent token may create, change, enable, disable and delete a
    /// mute or digest rule with no investigation claim, each rule expiring within 7 days with a reason, and journaled. Set false
    /// to refuse that path and write nothing. It also gates an agent token's calls to the change window tools (#9485, #10130):
    /// off, they are still served and every call is refused. It does not touch the claim-based Level 2 and 3 tools. No effect
    /// unless <see cref="AllowInvestigations"/> serves the agent. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("allowAgentMuteRules")]
    public bool AllowAgentMuteRules { get; set; } = true;

    /// <summary>
    /// Default off (#9259). Serves one MCP Events extension event type (beta), <c>investigation_request.opened</c>, so a client
    /// subscribed to MCP events is woken instead of long-polling <c>wait_for_investigation_requests</c>. Poll delivery only,
    /// behind the MCP token. No effect unless <see cref="AllowInvestigations"/> (or an agent token) serves the investigation
    /// tools. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("allowEvents")]
    public bool AllowEvents { get; set; }

    /// <summary>
    /// Default off. A loopback-only MCP server needs a bearer token like an exposed one: with no
    /// <see cref="McpNetworkConfig.EncryptedToken"/> or <see cref="McpNetworkConfig.Token"/>, an enabled server does not start
    /// and the log names the settings to add. On, a loopback-only server with no token serves local clients without one, with
    /// the write and investigation tools off, and every start logs one line saying so. A configured token is still resolved and
    /// gates every request, whatever this says. Lite's <c>mcp_allow_tokenless_loopback</c> differs: on, Lite does not read its
    /// stored token and serves reads only. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("allowTokenlessLoopback")]
    public bool AllowTokenlessLoopback { get; set; }

    /// <summary>
    /// Default off. <c>add_servers</c> defaults to Windows authentication, where this service presents its own computer account
    /// to the host the caller names. Off, it refuses a Windows-authentication entry that also sets <c>trust_server_certificate</c>
    /// or an <c>encrypt_mode</c> other than Mandatory or Strict, because the service could not confirm which server it reached.
    /// SQL authentication and the Entra modes are not affected. Applies to the MCP tool only, not the <c>--add-server</c> command.
    /// File-only and restart-only. No effect unless <see cref="AllowServerAdmin"/> is on.
    /// </summary>
    [JsonPropertyName("allowWindowsAuthOverUnverifiedTls")]
    public bool AllowWindowsAuthOverUnverifiedTls { get; set; }

    /// <summary>
    /// Default off. A diagnostic for a slow first byte (#10446): each MCP HTTP request appends one line to
    /// <c>darling-mcp-timing_yyyyMMdd.log</c> (UTC date) in the service's log folder. A line holds the UTC arrival time in
    /// milliseconds, the offsets to the first response byte and to the end of the request, the HTTP status, the MCP method and
    /// tool name, the endpoint path and the connection id. It never holds an argument, a request body or a token. A dash in the
    /// first-byte offset means the client had gone before the response started. A request refused before the MCP step (400,
    /// 401, 403, 415, 429) gets no line, and a <c># refused status=&lt;code&gt; n=&lt;count&gt;</c> line, at most once a minute,
    /// counts them. A day's file is held to 4 MB (request lines past that are dropped) and files are kept 14 days. With it off
    /// the pipeline has no timing step. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("requestTimingLog")]
    public bool RequestTimingLog { get; set; }

    /// <summary>
    /// How much collected data the MCP tools hand out (#5632): <c>full</c> (default), <c>maskLiterals</c> (statement text,
    /// error text and plans keep their shape with every literal replaced, parameter values replaced) or <c>metadataOnly</c>
    /// (statement text, error text, plans, input buffers and parameter values withheld, logins and host names masked). Object
    /// and database names, counts, durations, waits, times and program names are kept at every level. Applied to every tool
    /// answer by <c>McpDataDetailFilter</c>, never inside a reader. An unrecognized value runs as <c>metadataOnly</c> and logs
    /// one warning at start. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("dataDetail")]
    public string DataDetail { get; set; } = McpDataDetailModes.DefaultValue;

    /// <summary>
    /// Opt-in network exposure for the MCP server. Omit <c>listen</c> for loopback-only HTTP, which the block's token gates too.
    /// Managed-mode only, and ignored in BYO with a warning. Any missing precondition (token, valid allowFrom, managed, a usable
    /// certificate when <c>tls</c> is set, #5288) keeps MCP loopback-only plus LogCritical. Enforced in the MCP host, never in
    /// the all-fatal <see cref="DarlingConfig.Validate"/>. See <see cref="McpNetworkConfig"/>.
    /// </summary>
    [JsonPropertyName("network")]
    public McpNetworkConfig? Network { get; set; }

    /// <summary>
    /// Named bearer tokens, each with a role (#6542), so one service serves an operator and its investigation agents at once.
    /// Null or empty keeps the legacy single token. With entries, the token on each request picks the tool set: <c>operator</c>
    /// gets the reads and the write tools (never the claim or submit tools), <c>agent</c> gets the reads, the investigation tools
    /// and the Level 2 action tools (never a tool in <c>DarlingMcpWritePolicy.NeverAgentTools</c>), and <c>reader</c> (#7023) gets
    /// the reads only, whatever <see cref="AllowWrites"/>, <see cref="AllowServerAdmin"/> and <see cref="AllowInvestigations"/>
    /// say. An agent's identity is the entry's name. A legacy token beside them keeps its role from <see cref="AllowWrites"/>
    /// and <see cref="AllowInvestigations"/>. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("tokens")]
    public List<McpTokenEntry>? Tokens { get; set; }

    /// <summary>
    /// Personal MCP tokens (#8737): a person signed in to the web dashboard through <c>web.network.oidc</c> mints their own
    /// short-lived MCP token. Default off. Served only with <c>web.enabled</c> true, <c>web.network.oidc</c> configured, no front
    /// door and <see cref="AllowTokenlessLoopback"/> off, otherwise one start warning names the missing piece. File-only and
    /// restart-only. See <see cref="McpPersonalTokensConfig"/>.
    /// </summary>
    [JsonPropertyName("personalTokens")]
    public McpPersonalTokensConfig? PersonalTokens { get; set; }

    /// <summary>True when <see cref="Tokens"/> has an entry. An entry that cannot be served (no value, a bad name or role) still counts:
    /// named tokens were asked for, so a start must not fall back to serving without credentials.</summary>
    [JsonIgnore]
    public bool HasNamedTokens => Tokens is { Count: > 0 } && Tokens.Any(t => t is not null);
}

/// <summary>
/// The <c>mcp.personalTokens</c> block (#8737). Out-of-range numbers are clamped and an unknown <see cref="AdminRole"/> is
/// served as <c>reader</c>, each with one start warning. An unparseable <see cref="DataDetail"/> leaves the feature off.
/// See <c>DarlingPersonalTokenSettings</c>.
/// </summary>
public sealed class McpPersonalTokensConfig
{
    /// <summary>Default OFF.</summary>
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    /// <summary>The longest a personal token may live, in days (1 to 365).</summary>
    [JsonPropertyName("maxLifetimeDays")]
    public int MaxLifetimeDays { get; set; } = 30;

    /// <summary>How many live personal tokens one person may hold (1 to 50).</summary>
    [JsonPropertyName("maxTokensPerPerson")]
    public int MaxTokensPerPerson { get; set; } = 5;

    /// <summary>The strongest role an admin's personal token may take: <c>reader</c> (the default) or <c>operator</c>. An operator personal
    /// token gets the write tools whatever <c>mcp.allowWrites</c> and <c>web.allowAdminWrites</c> say, as a named operator file token does, so it
    /// is opt-in. A person who is not an admin always gets <c>reader</c>.</summary>
    [JsonPropertyName("adminRole")]
    public string AdminRole { get; set; } = McpTokenEntry.ReaderRole;

    /// <summary>Optional: <c>full</c>, <c>maskLiterals</c> or <c>metadataOnly</c>. It can only narrow <c>mcp.dataDetail</c>.
    /// An unrecognized value leaves personal tokens off.</summary>
    [JsonPropertyName("dataDetail")]
    public string? DataDetail { get; set; }
}

/// <summary>
/// One named MCP bearer token (#6542): a <see cref="Name"/> (1 to 64 of <c>A-Za-z0-9._:-</c>), the token itself
/// (<see cref="EncryptedToken"/> or <see cref="Token"/>, same rules as <c>mcp.network</c>'s), a <see cref="Role"/>
/// (<c>operator</c>, <c>agent</c> or <c>reader</c>, #7023), and optionally a <see cref="DataDetail"/> that narrows
/// <c>mcp.dataDetail</c> for this token. Logs and the journal record the name, never the value.
/// </summary>
public sealed class McpTokenEntry
{
    /// <summary>The <c>operator</c> role.</summary>
    public const string OperatorRole = "operator";

    /// <summary>The <c>agent</c> role.</summary>
    public const string AgentRole = "agent";

    /// <summary>The <c>reader</c> role (#7023): the read tools only. It is not an agent: no identity in the journal, no claim, no submit,
    /// no Level 2 action, and no setting widens it.</summary>
    public const string ReaderRole = "reader";

    [JsonPropertyName("name")]
    public string? Name { get; set; }

    /// <summary>The DPAPI-encrypted token (Windows), as <c>--encrypt-password</c> writes it. Preferred over <see cref="Token"/>.</summary>
    [JsonPropertyName("encryptedToken")]
    public string? EncryptedToken { get; set; }

    /// <summary>The plaintext token, or an <c>env:</c>/<c>file:</c> reference.</summary>
    [JsonPropertyName("token")]
    public string? Token { get; set; }

    [JsonPropertyName("role")]
    public string? Role { get; set; }

    /// <summary>Optional (#7023): <c>full</c>, <c>maskLiterals</c> or <c>metadataOnly</c>. It can only narrow <c>mcp.dataDetail</c>: the level this
    /// token is served is the stricter of the two. Absent, the token is served <c>mcp.dataDetail</c>. An unrecognized value leaves the entry unserved.</summary>
    [JsonPropertyName("dataDetail")]
    public string? DataDetail { get; set; }

    /// <summary>The token, preferring <see cref="EncryptedToken"/> over <see cref="Token"/>; null when neither is set. Throws when an
    /// encrypted token cannot be read.</summary>
    public string? ResolveToken()
    {
        /* #6542: the error names this entry's own setting, not mcp.network.token, so an operator fixes the right line. */
        var setting = $"mcp.tokens[{Name}]";
        if (!string.IsNullOrWhiteSpace(EncryptedToken))
        {
            if (!OperatingSystem.IsWindows())
            {
                throw new PlatformNotSupportedException(
                    setting + ".encryptedToken requires Windows (DPAPI); use the plaintext \"token\" on other platforms.");
            }

            return DarlingSecrets.Unprotect(EncryptedToken);
        }

        return string.IsNullOrWhiteSpace(Token) ? null : DarlingSecretSource.Resolve(Token, setting + ".token");
    }
}

/// <summary>
/// Opt-in network exposure for the managed store. Omit the <c>network</c> object for loopback-only (no pg_hba network rule,
/// no firewall rule, ssl=off). With a non-loopback <see cref="Listen"/> the service reconciles it on every start (managed
/// mode only): listen_addresses gains the bind IP, a self-signed TLS cert is generated for verify-full, a marked
/// <c>hostssl darling &lt;role&gt; &lt;allowFrom&gt; scram-sha-256</c> pg_hba block is written and reloaded, and the scoped
/// firewall rule (from the elevated installer, #1771) is checked. Removing the block closes the box. Fail-closed: an invalid
/// or incomplete field degrades the store to loopback plus LogCritical. Enforced at the point of use, not in the all-fatal
/// <see cref="DarlingConfig.Validate"/>.
/// </summary>
public sealed class PostgresNetworkConfig
{
    /// <summary>
    /// Bind IP for the store's network listener and the generated cert's iPAddress SAN. A specific IP is preferred, and
    /// <c>0.0.0.0</c> means all interfaces (connect by a cert SAN name under verify-full). Absent or an IPv4 loopback means the
    /// loopback-only store.
    /// </summary>
    [JsonPropertyName("listen")]
    public string? Listen { get; set; }

    /// <summary>
    /// The CIDR the pg_hba rule and firewall rule allow (e.g. <c>192.168.1.0/24</c>), in the same address family as
    /// <see cref="Listen"/>. Required when exposed: a missing or invalid CIDR degrades the store to loopback.
    /// </summary>
    [JsonPropertyName("allowFrom")]
    public string? AllowFrom { get; set; }

    /// <summary>
    /// The login role the network pg_hba rule names: <c>viewer</c> (default, read-only remote) or <c>admin</c> (full remote
    /// writes, and the caller warns because admin holds the <c>config_command</c>/<c>config_monitored_servers</c>/
    /// <c>config_notification</c> service-credential pivot). Never the superuser <c>darling</c>. Distinct from the local
    /// <see cref="PostgresConfig.ConnectAs"/> (default admin). An unknown value degrades the store to loopback.
    /// </summary>
    [JsonPropertyName("role")]
    public string? Role { get; set; }

    /// <summary>
    /// True when any field is set — used only for the BYO "network.* is ignored" caller warning (D-BYO).
    /// It does NOT mean "exposed"; use <see cref="DarlingNetwork.IsExposedListenAddress"/> for that.
    /// </summary>
    [JsonIgnore]
    public bool IsConfigured =>
        !string.IsNullOrWhiteSpace(Listen)
        || !string.IsNullOrWhiteSpace(AllowFrom)
        || !string.IsNullOrWhiteSpace(Role);
}

/// <summary>
/// Opt-in network exposure for the embedded MCP server. Omit <c>listen</c> for loopback-only HTTP, gated by this block's
/// token. With a non-loopback <see cref="Listen"/>, managed mode, a token and a valid <see cref="AllowFrom"/>, the MCP host
/// binds the network interface behind a required bearer token and an in-app CIDR check. Any missing precondition keeps MCP
/// loopback-only plus LogCritical (fail-closed, enforced in the MCP host).
///
/// <para>TLS is opt-in via <see cref="Tls"/> (#5288). Without it the listener is plain HTTP and the bearer token and every
/// tool result cross the segment in the clear. The MCP host warns at every exposed start, and a TLS-terminating reverse
/// proxy is the other fix. <see cref="HostName"/> names the one DNS name clients reach the endpoint by. Both are file-only,
/// restart-only and null by default.</para>
/// </summary>
public sealed class McpNetworkConfig
{
    /// <summary>
    /// Bind IP for the MCP network listener (a specific IP preferred; <c>0.0.0.0</c> = all interfaces).
    /// Absent or an IPv4 loopback = the default loopback-only MCP server.
    /// </summary>
    [JsonPropertyName("listen")]
    public string? Listen { get; set; }

    /// <summary>
    /// The CIDR(s) the in-app <c>RemoteIpAddress</c> check and the firewall rule allow (e.g. <c>192.168.1.0/24</c>), with
    /// loopback always allowed. Required when exposed.
    ///
    /// <para>#5288: a JSON string holding one CIDR or several separated by commas, or a JSON array of CIDR strings. The property
    /// stays a string (the converter joins an array with commas) and <see cref="Hosting.CidrAllowList"/> is the one parser. Every
    /// entry must be CIDR form (<c>/32</c> for one address) in the same address family as <see cref="Listen"/>. Host bits are
    /// masked rather than refused. One bad entry degrades the whole listener to loopback-only with a Critical line.</para>
    /// </summary>
    [JsonPropertyName("allowFrom")]
    [JsonConverter(typeof(Hosting.CidrListJsonConverter))]
    public string? AllowFrom { get; set; }

    /// <summary>
    /// DPAPI-LocalMachine-protected bearer token, base64 — produced by <c>--encrypt-password</c>
    /// (preferred over the plaintext <see cref="Token"/>). Read via <see cref="ResolveToken"/>.
    /// </summary>
    [JsonPropertyName("encryptedToken")]
    public string? EncryptedToken { get; set; }

    /// <summary>
    /// The bearer token as a literal (dev convenience only, the caller warns) or an <c>env:</c>/<c>file:</c> reference (#1804,
    /// <see cref="DarlingSecretSource"/>). Prefer <see cref="EncryptedToken"/> on Windows.
    /// </summary>
    [JsonPropertyName("token")]
    public string? Token { get; set; }

    /// <summary>
    /// Opt-in TLS for the MCP network listener (#5288). Omit for plain HTTP, the right answer on loopback. Supply a certificate
    /// before exposing MCP on a segment where the token and tool results in the clear matter. The same type as
    /// <c>web.network.tls</c> (<see cref="WebTlsConfig"/>) but its own block with its own fail-closed decision. To serve one
    /// certificate on both, point both blocks at the same files. A bad, expired or not-yet-valid certificate keeps MCP
    /// loopback-only with a Critical line, never plain HTTP on the LAN. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("tls")]
    public WebTlsConfig? Tls { get; set; }

    /// <summary>
    /// The one DNS name clients reach the MCP endpoint by (#5288), e.g. <c>mcp.corp.example</c>: a bare name with no scheme,
    /// port, path, wildcard or IP address (rules in <see cref="NormalizeHostName"/>). In network mode the Host-header guard
    /// admits that exact name, ignoring case, beside the names it always admits. In loopback-only mode, and every mode that
    /// degrades to it, the guard does not admit it. With <see cref="Tls"/> set it is also the name the certificate should carry
    /// as a dNSName SAN, and the host warns (never refuses) when it does not. A set value that is not a bare DNS name is ignored
    /// with one Warning at start. A Unicode name is admitted as the ASCII (punycode) name a client sends in its Host header.
    /// It is a bare host rather than a URL like <c>web.publicBaseUrl</c> because MCP has no link builder. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("hostName")]
    public string? HostName { get; set; }

    /// <summary>
    /// True when any field is set, the token included. NOT the same as "exposed".
    /// </summary>
    [JsonIgnore]
    public bool IsConfigured =>
        !string.IsNullOrWhiteSpace(Listen)
        || !string.IsNullOrWhiteSpace(AllowFrom)
        || !string.IsNullOrWhiteSpace(EncryptedToken)
        || !string.IsNullOrWhiteSpace(Token)
        || !string.IsNullOrWhiteSpace(HostName)
        || (Tls?.IsConfigured ?? false);

    /// <summary>
    /// The bare DNS name a raw <see cref="HostName"/> stands for, or null when there is none to use (#5288). Pure: no DNS
    /// lookup, config or logger. The rules, in order:
    ///
    /// <list type="number">
    /// <item>A null, empty or blank value is "not set": null.</item>
    /// <item>Surrounding whitespace is trimmed.</item>
    /// <item>One trailing dot is stripped. A name still ending in a dot after that (<c>host..</c>) is refused.</item>
    /// <item>A name with a non-ASCII character is mapped with <c>IdnMapping.GetAscii</c>, because a client sends the punycode
    /// form in the Host header and a Unicode name could never match. A name the mapping refuses, or one that ends in a dot after
    /// mapping, is refused: null. An all-ASCII name is never mapped.</item>
    /// <item>Only a DNS name survives: <c>Uri.CheckHostName</c> must say <c>Dns</c> on the ASCII form. An IP address (the guard
    /// admits the listen IP by itself, and a fullwidth <c>10.1.2.3</c> maps to one), a port, a scheme or path, a wildcard and
    /// anything with inner whitespace are refused: null.</item>
    /// <item>A name with an <c>xn--</c> label must decode: <c>IdnMapping.GetUnicode</c> must not throw. The MCP host decodes the
    /// name the same way before the guard compares it, and a malformed label (<c>xn--a</c>) passes <c>Uri.CheckHostName</c> yet
    /// makes that decode throw. A name that decodes is folded to lower case but never rewritten to Unicode, because the framework
    /// decodes a Host header's <c>xn--</c> labels only when the prefix is lower case.</item>
    /// </list>
    ///
    /// <para>An ASCII name keeps its case as written, because the guard compares ignoring case, except a name with an
    /// <c>xn--</c> label. A caller tells "not set" from "set but refused" by testing <see cref="HostName"/> for blank first. A
    /// refused value is ignored with one Warning at start, never an error and never a reason to degrade a listener.</para>
    /// </summary>
    /// <param name="value">The raw <see cref="HostName"/>.</param>
    /// <returns>The trimmed name without its trailing dot (its ASCII form when it was written in Unicode, folded to
    /// lower case when it has an <c>xn--</c> label), or null when unset or refused.</returns>
    public static string? NormalizeHostName(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        var name = value.Trim();
        if (name.EndsWith('.'))
        {
            name = name[..^1];
        }

        /* "host.." had two dots: stripping one leaves an empty label that CheckHostName may let through, and no
           client sends it as a Host. A bare "." strips to nothing. Both are refused. */
        if (name.Length == 0 || name.EndsWith('.'))
        {
            return null;
        }

        // A client sends the punycode (xn--) form of an internationalized name in its Host header, so map a Unicode value to that
        // form first. The DNS test below runs on the ASCII form, which also refuses a fullwidth "10.1.2.3" (it maps to an IPv4
        // address). The mapping throws ArgumentException for an invalid IDN, which is refused rather than thrown out of a start-up
        // config read.
        if (!System.Text.Ascii.IsValid(name))
        {
            try
            {
                name = new System.Globalization.IdnMapping().GetAscii(name);
            }
            catch (ArgumentException)
            {
                return null;
            }

            /* The mapping folds the ideographic full stops (U+3002, U+FF0E, U+FF61) into dots, so a name can end in
               a dot only now: refused, as the same typo written with an ASCII dot is above. */
            if (name.Length == 0 || name.EndsWith('.'))
            {
                return null;
            }
        }

        if (Uri.CheckHostName(name) != UriHostNameType.Dns)
        {
            return null;
        }

        // #5288: the MCP host decodes every xn-- label with IdnMapping.GetUnicode (HostString.FromUriComponent) before the guard
        // compares. A malformed label such as "xn--a" passes the DNS test above, then makes that decode throw, which stopped MCP
        // from starting. Refuse it here so the host logs its "set but refused" Warning and admits nothing (fail closed). The decoded
        // result is dropped, so the name is never rewritten to Unicode.
        if (name.Contains("xn--", StringComparison.OrdinalIgnoreCase))
        {
            try
            {
                _ = new System.Globalization.IdnMapping().GetUnicode(name);
            }
            catch (ArgumentException)
            {
                return null;
            }

            // The framework decodes a Host header's xn-- labels only when the prefix is lower case, which is the form a client sends.
            // An upper-case spelling would stay undecoded while the client's header is decoded, and the two would not compare equal.
            if (Array.Exists(name.Split('.'), label => label.StartsWith("xn--", StringComparison.OrdinalIgnoreCase)))
            {
                name = name.ToLowerInvariant();
            }
        }

        return name;
    }

    /// <summary>
    /// The bearer token, preferring <see cref="EncryptedToken"/> (DPAPI-decrypted, Windows-only) over the plaintext
    /// <see cref="Token"/>. <paramref name="usedPlaintext"/> is true when the plaintext fallback is used, so the caller can
    /// warn, like <see cref="DarlingSecrets.ResolvePassword"/>. Null when neither is set.
    /// </summary>
    public string? ResolveToken(out bool usedPlaintext)
    {
        usedPlaintext = false;

        if (!string.IsNullOrWhiteSpace(EncryptedToken))
        {
            /* DarlingSecrets.Unprotect is DPAPI (Windows-only). The network path is managed-mode-only,
               which is itself Windows-gated, so this only runs on Windows; the guard keeps the analyzer
               (CA1416) honest and gives a clear failure if someone points a non-Windows BYO client here. */
            if (!OperatingSystem.IsWindows())
            {
                throw new PlatformNotSupportedException(
                    "mcp.network.encryptedToken requires Windows (DPAPI); use the plaintext \"token\" on other platforms.");
            }

            return DarlingSecrets.Unprotect(EncryptedToken);
        }

        if (!string.IsNullOrWhiteSpace(Token))
        {
            /* An env:/file: reference (#1804) is not plaintext-in-config — no warning for it. */
            usedPlaintext = !DarlingSecretSource.IsReference(Token);
            return DarlingSecretSource.Resolve(Token, "mcp.network.token");
        }

        return null;
    }
}

/// <summary>
/// The embedded web dashboard's config (#1562). Port 5153 keeps the local port family from colliding (Dashboard MCP 5150,
/// Lite MCP 5151, Darling MCP 5152, Darling Web 5153). Loopback-only by default. The optional <see cref="Network"/> block
/// opts into LAN exposure behind a required token, an HMAC session cookie and an in-app CIDR check (managed-mode only).
/// It is separate from <see cref="McpConfig"/> because the two gate different blast radii (MCP's token guards live outbound
/// SQL connections, the dashboard works on the collected store and changes only monitoring settings).
/// </summary>
public sealed class WebConfig
{
    /// <summary>Default OFF — a headless service should not open the dashboard port unless asked.</summary>
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    [JsonPropertyName("port")]
    public int Port { get; set; } = 5153;

    /// <summary>
    /// The externally reachable base URL of this dashboard (#2710), e.g. <c>http://10.0.0.5:5153</c>, used only to build the
    /// triage-page link alert webhooks carry (<c>TriageLink.Build</c>). Empty means alerts carry no link. It is configuration
    /// because what the service binds is not necessarily what recipients can reach (a proxy, a DNS name, TLS on another host
    /// name). File-authoritative, so a store reload (which overwrites only <see cref="Enabled"/>/<see cref="Port"/> here) never
    /// resets it. A value that is not absolute http/https is treated as unset rather than shipping a dead href.
    /// </summary>
    [JsonPropertyName("publicBaseUrl")]
    public string PublicBaseUrl { get; set; } = "";

    /// <summary>
    /// Default off. A loopback-only dashboard needs a token like an exposed one: with no
    /// <see cref="WebNetworkConfig.EncryptedToken"/> or <see cref="WebNetworkConfig.Token"/>, an enabled dashboard does not
    /// start and the log names the settings to add. On, a loopback-only dashboard with no token serves local browsers without
    /// one, for reads only (a change is refused with a message naming the token setting), and every start logs one line saying
    /// so. A configured token always gates. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("allowTokenlessLoopback")]
    public bool AllowTokenlessLoopback { get; set; }

    /// <summary>
    /// Default off, so an upgrade from 3.11 keeps that release's web scope until the operator turns it on. The files this
    /// product writes for a new install (the MSI's darling.json and darling.sample.json) set it true (#6600). On the managed
    /// store the dashboard signs in as the least-privilege <c>web</c> role, which holds no grant for the Admin writes listed in
    /// docs/darling/configuration-web.md. On, the dashboard opens a second small connection pool that signs in as the managed
    /// <c>admin</c> role (the Viewer's login), used only for those writes and their access checks and only for a person signed
    /// in as an admin. Off turns those writes off on the managed store and nothing else: a sign-in that can edit still adds and
    /// edits monitored servers and writes mute rules, dismissals and custom alert rules through the <c>web</c> role's grants.
    /// With OIDC and no <c>roleClaim</c> every signed-in user can edit, so each can add a server whatever this says. A store you
    /// bring yourself is unchanged either way. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("allowAdminWrites")]
    public bool AllowAdminWrites { get; set; }

    /// <summary>
    /// Default off. Adding or editing a server in the web dashboard defaults to Windows authentication, where this service
    /// presents its own computer account to the host the form names. Off, the web add and edit refuse a Windows-authentication
    /// server that also sets <c>trust_server_certificate</c> or an <c>encrypt_mode</c> other than Mandatory or Strict, because the
    /// service could not confirm which server it reached. An edit is judged only when it changes the machine the entry names or
    /// its sign-in and certificate settings (host, port, auth type, <c>trust_server_certificate</c>, <c>encrypt_mode</c> or the
    /// Query Store replica), on the server as it would be saved. SQL authentication and the Entra modes are not affected. Same
    /// rule as <see cref="McpConfig.AllowWindowsAuthOverUnverifiedTls"/>, and the <c>--add-server</c> command is not gated.
    /// File-only and restart-only.
    /// </summary>
    [JsonPropertyName("allowWindowsAuthOverUnverifiedTls")]
    public bool AllowWindowsAuthOverUnverifiedTls { get; set; }

    /// <summary>
    /// Opt-in network exposure for the web dashboard. Omit <c>listen</c> for loopback-only HTTP, which the block's token gates
    /// too. Managed-mode only, and ignored in BYO with a warning. Any missing precondition (token, valid allowFrom, managed)
    /// keeps the dashboard loopback-only plus LogCritical, enforced in the web host and never in the all-fatal
    /// <see cref="DarlingConfig.Validate"/>. See <see cref="WebNetworkConfig"/>.
    /// </summary>
    [JsonPropertyName("network")]
    public WebNetworkConfig? Network { get; set; }
}

/// <summary>
/// #8184: the health port's config. Off by default. The port serves only <c>/livez</c> and <c>/readyz</c>, one word each,
/// with no token, no <c>allowFrom</c> and no TLS, so it carries nothing worth protecting.
/// </summary>
public sealed class HealthConfig
{
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    [JsonPropertyName("port")]
    public int Port { get; set; } = 5154;

    /// <summary>
    /// The address to bind. Empty means <c>0.0.0.0</c> inside a container and <c>127.0.0.1</c> outside one.
    /// </summary>
    [JsonPropertyName("listen")]
    public string Listen { get; set; } = "";

    /// <summary>
    /// The address <paramref name="listen"/> names, or null when it does not parse. Empty resolves by
    /// <paramref name="inContainer"/>: a probe reaches a pod over the pod address, so a container binds every interface.
    /// </summary>
    internal static IPAddress? ResolveListenAddress(string listen, bool inContainer)
    {
        if (string.IsNullOrWhiteSpace(listen))
        {
            return inContainer ? IPAddress.Any : IPAddress.Loopback;
        }

        return IPAddress.TryParse(listen.Trim(), out var address) ? address : null;
    }

    /// <summary>
    /// #8184: what makes the health host refuse to listen, empty when the block is usable or off. Not part of
    /// <see cref="DarlingConfig.Validate"/>: a bad value turns off only the port, with one Critical line, and collection keeps
    /// running. The clash test compares against the <c>web.port</c> and <c>mcp.port</c> the same file read gives
    /// (<paramref name="webPort"/> and <paramref name="mcpPort"/>, null when that block is <c>null</c>), enabled or not, because
    /// the control plane can turn either on later without a restart. A port the control plane later stores is not seen here.
    /// </summary>
    internal static IReadOnlyList<string> Problems(HealthConfig health, int? webPort, int? mcpPort)
    {
        var problems = new List<string>();
        if (!health.Enabled)
        {
            return problems;
        }

        if (health.Port is < 1 or > 65535)
        {
            problems.Add($"health.port must be between 1 and 65535 (got {health.Port}).");
        }
        else if (health.Port == webPort)
        {
            problems.Add($"health.port ({health.Port}) is the same as web.port — give the health listener its own port.");
        }
        else if (health.Port == mcpPort)
        {
            problems.Add($"health.port ({health.Port}) is the same as mcp.port — give the health listener its own port.");
        }

        if (ResolveListenAddress(health.Listen, inContainer: false) is null)
        {
            problems.Add($"health.listen (\"{health.Listen}\") is not an IP address.");
        }

        return problems;
    }
}

/// <summary>
/// #9013: the Prometheus <c>/metrics</c> port's config. Off by default. File-only, and a change needs a restart. Unlike the
/// health port it serves fleet numbers, so it needs a bearer <see cref="Token"/> (a literal, <c>env:</c> or <c>file:</c>) and
/// takes an optional <see cref="AllowFrom"/> address filter. No TLS.
/// </summary>
public sealed class MetricsConfig
{
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    [JsonPropertyName("port")]
    public int Port { get; set; } = 5155;

    /// <summary>
    /// The address to bind. Empty means <c>0.0.0.0</c> inside a container and <c>127.0.0.1</c> outside one.
    /// </summary>
    [JsonPropertyName("listen")]
    public string Listen { get; set; } = "";

    /// <summary>
    /// The bearer token a scraper presents: a literal, <c>env:NAME</c> or <c>file:PATH</c>. Required when the port is on.
    /// </summary>
    [JsonPropertyName("token")]
    public string? Token { get; set; }

    /// <summary>
    /// CIDRs separated by commas, or a JSON array of CIDR strings, like <c>web.network.allowFrom</c>: the converter joins an array
    /// with commas and <see cref="Hosting.CidrAllowList"/> parses either. Empty or absent means no address filter.
    /// </summary>
    [JsonPropertyName("allowFrom")]
    [JsonConverter(typeof(Hosting.CidrListJsonConverter))]
    public string? AllowFrom { get; set; }

    /// <summary>
    /// #9013: what makes the metrics host refuse to listen, empty when the block is usable or off. Not part of
    /// <see cref="DarlingConfig.Validate"/>, for the reason on <see cref="HealthConfig.Problems"/>. <paramref name="healthPort"/>
    /// is null when <c>health.enabled</c> is false (nothing to clash with). Problem texts name the key, never the token value.
    /// <paramref name="resolveSecret"/> defaults to <see cref="DarlingSecretSource.Resolve"/>.
    /// </summary>
    internal static MetricsCheck Check(MetricsConfig m, int? webPort, int? mcpPort, int? healthPort, Func<string, string, string>? resolveSecret = null)
    {
        var problems = new List<string>();
        if (!m.Enabled)
        {
            return new MetricsCheck(problems, null, default, false);
        }

        if (m.Port is < 1 or > 65535)
        {
            problems.Add($"metrics.port must be between 1 and 65535 (got {m.Port}).");
        }
        else if (m.Port == webPort)
        {
            problems.Add($"metrics.port ({m.Port}) is the same as web.port — give the metrics listener its own port.");
        }
        else if (m.Port == mcpPort)
        {
            problems.Add($"metrics.port ({m.Port}) is the same as mcp.port — give the metrics listener its own port.");
        }
        else if (m.Port == healthPort)
        {
            problems.Add($"metrics.port ({m.Port}) is the same as health.port — give the metrics listener its own port.");
        }

        if (HealthConfig.ResolveListenAddress(m.Listen, inContainer: false) is null)
        {
            problems.Add($"metrics.listen (\"{m.Listen}\") is not an IP address.");
        }

        string? token = null;
        var tokenIsLiteral = false;
        if (string.IsNullOrWhiteSpace(m.Token))
        {
            problems.Add("metrics.token is required when metrics.enabled is true.");
        }
        else
        {
            tokenIsLiteral = !DarlingSecretSource.IsReference(m.Token);
            try
            {
                token = (resolveSecret ?? DarlingSecretSource.Resolve)(m.Token, "metrics.token");
            }
            catch (InvalidOperationException ex)
            {
                /* The resolver's message names the setting and the env var or file, never the secret. */
                problems.Add($"metrics.token could not be resolved: {ex.Message}");
            }

            /* #9013: the floor is the shared one (DescribeTokenProblem decides), but the shared text points at --configure-network and
               an "exposed surface", neither of which is the metrics port's, so the floor is named here in the port's own words. Like
               the shared text it never gives the token's length. */
            if (token is not null && DarlingHostBinding.DescribeTokenProblem(token) is not null)
            {
                problems.Add(string.IsNullOrWhiteSpace(token)
                    ? "metrics.token resolves to an empty value."
                    : $"metrics.token is too short or too repetitive: the metrics port needs a token of at least {DarlingHostBinding.MinimumTokenLength} characters, "
                        + $"at least {DarlingHostBinding.MinimumDistinctTokenCharacters} of them different (to make one, see the token note in the README).");
                token = null;
            }
        }

        var allowList = default(CidrAllowList);
        if (!string.IsNullOrWhiteSpace(m.AllowFrom) && !CidrAllowList.TryParse(m.AllowFrom, out allowList))
        {
            problems.Add("metrics.allowFrom is not a comma-separated list of CIDRs (for example \"10.0.0.0/8,192.168.1.0/24\").");
        }

        return new MetricsCheck(problems, problems.Count == 0 ? token : null, allowList, tokenIsLiteral);
    }
}

/// <summary>
/// #9013: the outcome of <see cref="MetricsConfig.Check"/>. <see cref="Token"/> is the resolved token, set only when there
/// are no <see cref="Problems"/>. <see cref="AllowList"/> is <c>default</c> when <c>allowFrom</c> is blank. A class, not a
/// record, so no generated <c>ToString</c> can print the token into a log line.
/// </summary>
internal sealed class MetricsCheck
{
    internal MetricsCheck(IReadOnlyList<string> problems, string? token, CidrAllowList allowList, bool tokenIsLiteral)
    {
        Problems = problems;
        Token = token;
        AllowList = allowList;
        TokenIsLiteral = tokenIsLiteral;
    }

    internal IReadOnlyList<string> Problems { get; }

    internal string? Token { get; }

    internal CidrAllowList AllowList { get; }

    internal bool TokenIsLiteral { get; }
}

/// <summary>
/// Opt-in network exposure for the embedded web dashboard (#1562), the twin of <see cref="McpNetworkConfig"/>. Omit the
/// <c>network</c> object for loopback-only HTTP. With a non-loopback <see cref="Listen"/>, managed mode, a token and a valid
/// <see cref="AllowFrom"/>, the web host binds the network interface behind an in-app CIDR check and a token gate: a browser
/// presents the token once in the sign-in form and gets an HMAC-signed session cookie. While exposed every request
/// authenticates, loopback included. Loopback is exempt from the CIDR test only (#1649). Any missing precondition keeps the
/// dashboard loopback-only plus LogCritical.
///
/// <para>TLS is opt-in via <see cref="Tls"/> (#2562). Without it the token and session cookie cross the segment in the
/// clear, and the web host warns at every exposed start. The MCP endpoint has its own <c>mcp.network.tls</c> block of the
/// same type (#5288), and the two listeners never share a block.</para>
/// </summary>
public sealed class WebNetworkConfig
{
    /// <summary>
    /// Bind IP for the web network listener (a specific IP preferred; <c>0.0.0.0</c> = all interfaces).
    /// Absent or an IPv4 loopback = the default loopback-only dashboard.
    /// </summary>
    [JsonPropertyName("listen")]
    public string? Listen { get; set; }

    /// <summary>
    /// The CIDR(s) the in-app <c>RemoteIpAddress</c> check and the firewall rule allow (e.g. <c>192.168.1.0/24</c>), with
    /// loopback always allowed. Required when exposed.
    ///
    /// <para>#5288: a JSON string holding one CIDR or several separated by commas, or a JSON array of CIDR strings. The property
    /// stays a string (the converter joins an array with commas) and <see cref="Hosting.CidrAllowList"/> is the one parser. Every
    /// entry must be CIDR form (<c>/32</c> for one address) in the same address family as <see cref="Listen"/>. Host bits are
    /// masked rather than refused. One bad entry degrades the whole listener to loopback-only with a Critical line.</para>
    /// </summary>
    [JsonPropertyName("allowFrom")]
    [JsonConverter(typeof(Hosting.CidrListJsonConverter))]
    public string? AllowFrom { get; set; }

    /// <summary>
    /// DPAPI-LocalMachine-protected access token, base64 — produced by <c>--encrypt-password</c>
    /// (preferred over the plaintext <see cref="Token"/>). Read via <see cref="ResolveToken"/>.
    /// </summary>
    [JsonPropertyName("encryptedToken")]
    public string? EncryptedToken { get; set; }

    /// <summary>
    /// The access token as a literal (dev convenience only, the caller warns) or an <c>env:</c>/<c>file:</c> reference (#1804,
    /// <see cref="DarlingSecretSource"/>, which is how the compose distribution mounts it). Prefer <see cref="EncryptedToken"/>
    /// on Windows.
    /// </summary>
    [JsonPropertyName("token")]
    public string? Token { get; set; }

    /// <summary>
    /// Opt-in TLS for the network listener (#2562). Omit for plain HTTP, the right answer on loopback. Supply a certificate
    /// before exposing the dashboard on a segment where the access token in the clear matters. See <see cref="WebTlsConfig"/>.
    /// </summary>
    [JsonPropertyName("tls")]
    public WebTlsConfig? Tls { get; set; }

    /// <summary>
    /// Opt-in per-user OIDC sign-in for the LAN-exposed dashboard (#2550). Omit and the shared token is the only credential.
    /// When configured, the login page also offers SSO sign-in (authorization code + PKCE), and the shared token keeps working
    /// as the scripted-caller and break-glass fallback. See <see cref="WebOidcConfig"/>.
    /// </summary>
    [JsonPropertyName("oidc")]
    public WebOidcConfig? Oidc { get; set; }

    /// <summary>
    /// The reverse proxies in front of the dashboard whose <c>X-Forwarded-For</c>, <c>X-Forwarded-Proto</c> and
    /// <c>X-Forwarded-Host</c> headers the host honors, each an IP or a CIDR. Omit and the headers are ignored from every
    /// source. Needed behind a TLS-terminating proxy: the connection to this host is plain HTTP there, so without it the session
    /// cookie is not marked Secure and the OIDC redirect URI is built as <c>http://</c>. With it, <see cref="AllowFrom"/> is
    /// checked against the forwarded client address, so it has to cover the clients. Parsed by
    /// <c>DarlingHostBinding.TryParseTrustedProxies</c>, and an entry that does not parse keeps the dashboard loopback-only with
    /// a Critical line.
    /// </summary>
    [JsonPropertyName("trustedProxies")]
    public string[]? TrustedProxies { get; set; }

    /// <summary>
    /// True to send <c>Strict-Transport-Security</c> (one year, no subdomains) on every response to an HTTPS request. Off by
    /// default: a browser that has seen it uses HTTPS for every port of this host name for a year and cannot be told otherwise,
    /// including for other services on that name that speak plain HTTP. Turn it on once the dashboard is reached over HTTPS only.
    /// </summary>
    [JsonPropertyName("hsts")]
    public bool Hsts { get; set; }

    /// <summary>
    /// Named access tokens, each with a role (#7735), shaped like <c>mcp.tokens</c>, served beside the shared token
    /// (<see cref="EncryptedToken"/> or <see cref="Token"/>), which stays required and keeps its edit seat. A <c>reader</c> entry
    /// signs a browser in to the read-only seat an OIDC viewer gets. An <c>operator</c> entry gets the edit seat, with writes
    /// stamped with the entry's name. An entry that cannot be served (bad name or role, unreadable or short value, a value or name
    /// another token already has, a value an MCP token has) is left out with one Critical line naming it. File-only and restart-only.
    /// </summary>
    [JsonPropertyName("tokens")]
    public List<WebTokenEntry>? Tokens { get; set; }

    /// <summary>
    /// True when any field is set, the tokens included. NOT the same as "exposed".
    /// </summary>
    [JsonIgnore]
    public bool IsConfigured =>
        !string.IsNullOrWhiteSpace(Listen)
        || !string.IsNullOrWhiteSpace(AllowFrom)
        || !string.IsNullOrWhiteSpace(EncryptedToken)
        || !string.IsNullOrWhiteSpace(Token)
        || (Tls?.IsConfigured ?? false)
        || (Oidc?.IsConfigured ?? false)
        || (TrustedProxies?.Length ?? 0) > 0
        || HasNamedTokens;

    /// <summary>True when <see cref="Tokens"/> has an entry, served or not.</summary>
    [JsonIgnore]
    public bool HasNamedTokens => Tokens is { Count: > 0 } && Tokens.Any(t => t is not null);

    /// <summary>
    /// The access token, preferring <see cref="EncryptedToken"/> (DPAPI-decrypted, Windows-only) over the plaintext
    /// <see cref="Token"/>. <paramref name="usedPlaintext"/> is true when the plaintext fallback is used, so the caller can warn,
    /// like <see cref="McpNetworkConfig.ResolveToken"/>. Null when neither is set.
    /// </summary>
    public string? ResolveToken(out bool usedPlaintext)
    {
        usedPlaintext = false;

        if (!string.IsNullOrWhiteSpace(EncryptedToken))
        {
            /* DarlingSecrets.Unprotect is DPAPI (Windows-only). The network path is managed-mode-only, which is
               itself Windows-gated, so this only runs on Windows; the guard keeps the analyzer (CA1416) honest. */
            if (!OperatingSystem.IsWindows())
            {
                throw new PlatformNotSupportedException(
                    "web.network.encryptedToken requires Windows (DPAPI); use the plaintext \"token\" on other platforms.");
            }

            return DarlingSecrets.Unprotect(EncryptedToken);
        }

        if (!string.IsNullOrWhiteSpace(Token))
        {
            /* An env:/file: reference (#1804) is not plaintext-in-config — no warning for it. */
            usedPlaintext = !DarlingSecretSource.IsReference(Token);
            return DarlingSecretSource.Resolve(Token, "web.network.token");
        }

        return null;
    }
}

/// <summary>
/// One named web dashboard access token (#7735), the twin of <see cref="McpTokenEntry"/>: a <see cref="Name"/> (1 to 64 of
/// <c>A-Za-z0-9._:-</c>, and not a name a built-in writer stamps as itself, <c>Hosting.DarlingWebSeat.BuiltInStamps</c>), the
/// token itself (<see cref="EncryptedToken"/> or <see cref="Token"/>, same rules as <c>web.network</c>'s), and a
/// <see cref="Role"/> of <c>reader</c> (read-only seat) or <c>operator</c> (edit seat). There is no <c>agent</c> seat on the
/// web. Logs and the <c>updated_by</c> stamp record the name, never the value.
/// </summary>
public sealed class WebTokenEntry
{
    /// <summary>Optional server tag ids for a scoped reader: the reader sees the servers under these tags and their descendants, and
    /// nothing else. Null is an unscoped reader. Only a <c>web.network.tokens</c> entry with the reader role carries one.</summary>
    [JsonPropertyName("allowedTagIds")]
    public List<int>? AllowedTagIds { get; set; }

    /// <summary>The <c>reader</c> role: the read-only seat, the one an OIDC viewer gets.</summary>
    public const string ReaderRole = "reader";

    /// <summary>The <c>operator</c> role: the edit seat, the one the shared token and an OIDC admin get.</summary>
    public const string OperatorRole = "operator";

    /// <summary>The role word as served, or null when <paramref name="role"/> names no web seat: <c>reader</c> is
    /// <see cref="ReaderRole"/> and <c>operator</c> is <see cref="OperatorRole"/>, compared ignoring case and surrounding space. Any other
    /// word, <c>agent</c> included, is no web seat.</summary>
    public static string? NormalizeRole(string? role) => (role ?? "").Trim().ToLowerInvariant() switch
    {
        ReaderRole => ReaderRole,
        OperatorRole => OperatorRole,
        _ => null,
    };

    [JsonPropertyName("name")]
    public string? Name { get; set; }

    /// <summary>The DPAPI-encrypted token (Windows), as <c>--encrypt-password</c> writes it. Preferred over <see cref="Token"/>.</summary>
    [JsonPropertyName("encryptedToken")]
    public string? EncryptedToken { get; set; }

    /// <summary>The plaintext token, or an <c>env:</c>/<c>file:</c> reference.</summary>
    [JsonPropertyName("token")]
    public string? Token { get; set; }

    [JsonPropertyName("role")]
    public string? Role { get; set; }

    /// <summary>The token, preferring <see cref="EncryptedToken"/> over <see cref="Token"/>; null when neither is set. Throws when an
    /// encrypted token cannot be read. The error names this entry's own setting, so an operator fixes the right line.</summary>
    public string? ResolveToken()
    {
        var setting = $"web.network.tokens[{Name}]";
        if (!string.IsNullOrWhiteSpace(EncryptedToken))
        {
            if (!OperatingSystem.IsWindows())
            {
                throw new PlatformNotSupportedException(
                    setting + ".encryptedToken requires Windows (DPAPI); use the plaintext \"token\" on other platforms.");
            }

            return DarlingSecrets.Unprotect(EncryptedToken);
        }

        return string.IsNullOrWhiteSpace(Token) ? null : DarlingSecretSource.Resolve(Token, setting + ".token");
    }
}

/// <summary>
/// Opt-in per-user OIDC sign-in for the LAN-exposed web dashboard (#2550): authorization code + PKCE against a standard
/// OpenID Connect provider, resolved via its discovery document. Off when this block is absent. The shared token exchange
/// keeps working beside OIDC as the scripted-caller and break-glass path, so an IdP outage cannot lock the operator out. It
/// lives in darling.json because the client secret needs the same DPAPI treatment as <see cref="WebNetworkConfig.EncryptedToken"/>
/// and the host has to bind before the store is necessarily reachable. File-defined, restart-only.
///
/// <para>Role mapping: with <see cref="RoleClaim"/> unset, every signed-in user gets the shared token's reach (edit). With it
/// set, a claim value in <see cref="AdminRoles"/> gives edit, else a value in <see cref="ViewerRoles"/> gives read-only, else
/// the sign-in is refused (per-user revocation). Matching is case-sensitive ordinal, because role values are identifiers
/// (Entra emits group GUIDs).</para>
/// </summary>
public sealed class WebOidcConfig
{
    /// <summary>
    /// The provider's issuer/authority URL (e.g. <c>https://login.microsoftonline.com/{tenant}/v2.0</c>). Discovery is fetched
    /// from <c>{authority}/.well-known/openid-configuration</c>. Must be <c>https://</c>, and plain <c>http://</c> is accepted only
    /// for a loopback host (a local test IdP), because over HTTP the code exchange and tokens would cross the wire in the clear.
    /// </summary>
    [JsonPropertyName("authority")]
    public string? Authority { get; set; }

    /// <summary>The registered client (application) id. Also the required ID-token audience — an ID token is
    /// minted FOR a client, so there is no separate audience knob to misconfigure.</summary>
    [JsonPropertyName("clientId")]
    public string? ClientId { get; set; }

    /// <summary>
    /// DPAPI-LocalMachine-protected client secret, base64 — produced by <c>--encrypt-password</c>
    /// (preferred over the plaintext <see cref="ClientSecret"/>). Read via <see cref="ResolveClientSecret"/>.
    /// </summary>
    [JsonPropertyName("encryptedClientSecret")]
    public string? EncryptedClientSecret { get; set; }

    /// <summary>
    /// The client secret as a literal (dev convenience only, the caller warns) or an <c>env:</c>/<c>file:</c> reference (#1804).
    /// With no secret at all (and no <see cref="EncryptedClientSecret"/>) the exchange runs as a public client on PKCE alone,
    /// which some providers permit. A confidential client with a secret is the recommended registration.
    /// </summary>
    [JsonPropertyName("clientSecret")]
    public string? ClientSecret { get; set; }

    /// <summary>
    /// Whether the web token sign-in form (<c>POST /auth/login</c>) is open (#8735): <c>on</c> (default, also for a missing or
    /// blank value) accepts it from every connection. <c>loopback</c> accepts it only on a loopback connection (a forwarded
    /// <c>127.0.0.1</c> through a remote trusted proxy is not one, and a sidecar proxy that sends no <c>X-Forwarded-For</c> hides
    /// the client, so use <c>off</c> behind one). <c>off</c> refuses it everywhere, leaving OIDC the only way in. It covers the
    /// shared token, the <c>web.network.tokens</c> entries and the Viewer's managed group tokens, and no MCP token. An unknown
    /// value fails closed as <c>off</c>. File-only and restart-only. It does not count toward <see cref="IsConfigured"/>.
    /// </summary>
    [JsonPropertyName("tokenSignIn")]
    public string? TokenSignIn { get; set; }

    /// <summary>Space-separated scopes. Default <c>openid profile email</c>; <c>openid</c> is always included
    /// even when this names a set without it, because without it there is no ID token and no sign-in.</summary>
    [JsonPropertyName("scopes")]
    public string? Scopes { get; set; }

    /// <summary>
    /// The claim that becomes the seat's identity (the <c>updated_by</c> stamp). Unset uses <c>preferred_username</c> (Entra's
    /// UPN), then <c>email</c>, then <c>sub</c>. When set, that exact claim is required and a token without it refuses the
    /// sign-in rather than silently stamping something else.
    /// </summary>
    [JsonPropertyName("subjectClaim")]
    public string? SubjectClaim { get; set; }

    /// <summary>The ID-token claim carrying role/group membership (e.g. <c>roles</c>, <c>groups</c>). String
    /// or array-of-strings both work. Required whenever <see cref="AdminRoles"/>/<see cref="ViewerRoles"/> are
    /// set, and pointless without them — either half alone is refused as a misconfiguration.</summary>
    [JsonPropertyName("roleClaim")]
    public string? RoleClaim { get; set; }

    /// <summary>Claim values granting the EDIT seat (custom-view CRUD and any future write surface).</summary>
    [JsonPropertyName("adminRoles")]
    public string[]? AdminRoles { get; set; }

    /// <summary>Claim values granting the READ-ONLY seat: the whole read surface plus running composed panels,
    /// no mutations. The SPA already renders this seat (it hides edit affordances when <c>/api/session</c>
    /// reports <c>can_edit: false</c>); the server refuses the writes regardless of what a client sends.</summary>
    [JsonPropertyName("viewerRoles")]
    public string[]? ViewerRoles { get; set; }

    /// <summary>True when any field is set — the "does the operator want OIDC" gate.</summary>
    [JsonIgnore]
    public bool IsConfigured =>
        !string.IsNullOrWhiteSpace(Authority)
        || !string.IsNullOrWhiteSpace(ClientId)
        || !string.IsNullOrWhiteSpace(EncryptedClientSecret)
        || !string.IsNullOrWhiteSpace(ClientSecret)
        || !string.IsNullOrWhiteSpace(Scopes)
        || !string.IsNullOrWhiteSpace(SubjectClaim)
        || !string.IsNullOrWhiteSpace(RoleClaim)
        || AdminRoles is { Length: > 0 }
        || ViewerRoles is { Length: > 0 };

    /// <summary>
    /// The client secret, preferring <see cref="EncryptedClientSecret"/> (DPAPI-decrypted, Windows-only) over the
    /// plaintext/reference <see cref="ClientSecret"/>, like <see cref="WebNetworkConfig.ResolveToken"/>. Null when neither is
    /// set (public-client PKCE-only exchange).
    /// </summary>
    public string? ResolveClientSecret(out bool usedPlaintext)
    {
        usedPlaintext = false;

        if (!string.IsNullOrWhiteSpace(EncryptedClientSecret))
        {
            if (!OperatingSystem.IsWindows())
            {
                throw new PlatformNotSupportedException(
                    "web.network.oidc.encryptedClientSecret requires Windows (DPAPI); use \"clientSecret\" with an env:/file: reference on other platforms.");
            }

            return DarlingSecrets.Unprotect(EncryptedClientSecret);
        }

        if (!string.IsNullOrWhiteSpace(ClientSecret))
        {
            /* An env:/file: reference (#1804) is not plaintext-in-config — no warning for it. */
            usedPlaintext = !DarlingSecretSource.IsReference(ClientSecret);
            return DarlingSecretSource.Resolve(ClientSecret, "web.network.oidc.clientSecret");
        }

        return null;
    }
}

/// <summary>
/// The <c>store</c> form of a <c>tls</c> block (#7718): which Windows certificate store to open and which certificate in it
/// to serve. Exactly one of <see cref="Thumbprint"/> and <see cref="Subject"/> picks it. The service never writes to a store.
/// </summary>
public sealed class WebTlsStoreConfig
{
    /// <summary><c>LocalMachine</c> (the default) or <c>CurrentUser</c>. A service account with no loaded
    /// profile has no useful <c>CurrentUser</c> store, so <c>LocalMachine</c> is what almost every install wants.</summary>
    [JsonPropertyName("location")]
    public string? Location { get; set; }

    /// <summary>The store name, <c>My</c> (Personal) by default.</summary>
    [JsonPropertyName("name")]
    public string? Name { get; set; }

    /// <summary>The exact certificate to serve, as the 40 hex digits of its SHA-1 thumbprint. Spaces and case do
    /// not matter. A thumbprint changes at every renewal; use <see cref="Subject"/> to follow renewals.</summary>
    [JsonPropertyName("thumbprint")]
    public string? Thumbprint { get; set; }

    /// <summary>A DNS name. The service serves the newest certificate (by <c>NotBefore</c>) that is valid now, has
    /// the Server Authentication usage and a private key, and carries this name as a dNSName SAN, so a renewed
    /// certificate is picked up at the next service start without editing the config.</summary>
    [JsonPropertyName("subject")]
    public string? Subject { get; set; }
}

/// <summary>
/// Opt-in TLS for a network listener (#2562, #5288). One type backs both <c>web.network.tls</c> and <c>mcp.network.tls</c>:
/// two separate blocks, each its own fail-closed decision, with no shared block or precedence rule. Omit the <c>tls</c>
/// object for plain HTTP, which is right for a loopback-only listener. Supply a certificate to close the gap the exposure
/// block leaves open: the access token (and the session cookie on the web, every tool result on MCP) crosses the segment in
/// the clear, and the CIDR check bounds who can route to the port, never what an on-path attacker can read.
///
/// <para>Exactly one form at a time: a PKCS#12 bundle (<see cref="PfxPath"/>), a PEM pair (<see cref="CertPath"/> +
/// <see cref="KeyPath"/>, which is what a container mounts), or a Windows certificate-store entry (<see cref="Store"/>,
/// #7718, for a key that is not exportable). Two forms are refused rather than resolved by precedence, see
/// <see cref="Hosting.DarlingWebTls.Describe"/>.</para>
///
/// <para>The product consumes a certificate and does not manage a PKI (no issuance, no ACME, no self-signed fallback). A
/// self-minted certificate would buy encryption without authentication and train the operator to click through a browser
/// warning. An internal CA is the normal answer on a LAN.</para>
///
/// <para>Fail-closed: a missing, unreadable, mismatched or expired certificate keeps the listener loopback-only and logs
/// Critical. It never falls back to serving the LAN over HTTP.</para>
/// </summary>
public sealed class WebTlsConfig
{
    /// <summary>
    /// Path to a PKCS#12 (<c>.pfx</c>/<c>.p12</c>) bundle holding the certificate AND its private key.
    /// Mutually exclusive with <see cref="CertPath"/>/<see cref="KeyPath"/>.
    /// </summary>
    [JsonPropertyName("pfxPath")]
    public string? PfxPath { get; set; }

    /// <summary>
    /// DPAPI-LocalMachine-protected password for <see cref="PfxPath"/>, base64, produced by <c>--encrypt-password</c>. The
    /// preferred slot on Windows. Read via <see cref="ResolvePfxPassword"/>.
    /// </summary>
    [JsonPropertyName("encryptedPfxPassword")]
    public string? EncryptedPfxPassword { get; set; }

    /// <summary>
    /// The PKCS#12 password as a literal (dev convenience only, the caller warns) or an <c>env:</c>/<c>file:</c> reference
    /// (#1804, <see cref="DarlingSecretSource"/>). Omit for a bundle that has no password.
    /// </summary>
    [JsonPropertyName("pfxPassword")]
    public string? PfxPassword { get; set; }

    /// <summary>
    /// Path to a PEM-encoded certificate (the leaf first; a chain may follow). Requires
    /// <see cref="KeyPath"/>, and is mutually exclusive with <see cref="PfxPath"/>.
    /// </summary>
    [JsonPropertyName("certPath")]
    public string? CertPath { get; set; }

    /// <summary>
    /// Path to the PEM-encoded private key for <see cref="CertPath"/>. A separate file because Docker secrets and certificate
    /// tools emit them that way, and the two want different file permissions.
    /// </summary>
    [JsonPropertyName("keyPath")]
    public string? KeyPath { get; set; }

    /// <summary>
    /// A certificate in a Windows certificate store (#7718), used instead of a file. Windows only, and mutually exclusive with
    /// <see cref="PfxPath"/> and <see cref="CertPath"/>/<see cref="KeyPath"/>. The service reads it once, at start.
    /// </summary>
    [JsonPropertyName("store")]
    public WebTlsStoreConfig? Store { get; set; }

    /// <summary>True when any field is set. Drives the "this block is configured" half of the decision — a
    /// block set but unusable must FAIL rather than read as "TLS was never asked for".</summary>
    [JsonIgnore]
    public bool IsConfigured =>
        Store is not null
        || !string.IsNullOrWhiteSpace(PfxPath)
        || !string.IsNullOrWhiteSpace(EncryptedPfxPassword)
        || !string.IsNullOrWhiteSpace(PfxPassword)
        || !string.IsNullOrWhiteSpace(CertPath)
        || !string.IsNullOrWhiteSpace(KeyPath);

    /// <summary>
    /// The PKCS#12 password, preferring <see cref="EncryptedPfxPassword"/> (DPAPI-decrypted, Windows-only) over
    /// <see cref="PfxPassword"/>, like <see cref="WebNetworkConfig.ResolveToken"/>. Null when neither is set, which is correct
    /// for a bundle with no password.
    /// </summary>
    /// <param name="usedPlaintext">True when the plaintext <see cref="PfxPassword"/> literal was used (an
    /// <c>env:</c>/<c>file:</c> reference is not plaintext), so the caller can warn.</param>
    /// <param name="section">Which listener's block this is, <c>"web"</c> (the default) or <c>"mcp"</c>; it only
    /// names the setting in the messages (<c>{section}.network.tls.pfxPassword</c>).</param>
    public string? ResolvePfxPassword(out bool usedPlaintext, string section = "web")
    {
        usedPlaintext = false;

        if (!string.IsNullOrWhiteSpace(EncryptedPfxPassword))
        {
            /* DarlingSecrets.Unprotect is DPAPI (Windows-only). Unlike the token slots this one is reachable
               from the container path too (exposure is honored in a container since #1804), so the guard is a
               real branch here, not just analyzer bookkeeping: say which slot to use instead. */
            if (!OperatingSystem.IsWindows())
            {
                throw new PlatformNotSupportedException(
                    $"{section}.network.tls.encryptedPfxPassword requires Windows (DPAPI); use \"pfxPassword\" with a "
                    + "file:/env: reference on other platforms.");
            }

            return DarlingSecrets.Unprotect(EncryptedPfxPassword);
        }

        if (!string.IsNullOrWhiteSpace(PfxPassword))
        {
            /* An env:/file: reference (#1804) is not plaintext-in-config — no warning for it. */
            usedPlaintext = !DarlingSecretSource.IsReference(PfxPassword);
            return DarlingSecretSource.Resolve(PfxPassword, $"{section}.network.tls.pfxPassword");
        }

        return null;
    }
}

/// <summary>
/// Shared network-exposure helpers for the opt-in store and MCP endpoints. These pure functions are the single source of
/// truth for "is this listen value a network bind?" and "what pg_hba role?", used by the store bootstrap
/// (<see cref="DarlingManagedPostgres"/>), the worker's startup warnings (<see cref="DarlingWorker"/>) and the MCP host. They
/// stay out of the all-fatal <see cref="DarlingConfig.Validate"/> (one entry there kills collection): a typo in an optional,
/// default-off endpoint must degrade to loopback plus LogCritical and keep collecting.
/// </summary>
public static class DarlingNetwork
{
    /// <summary>
    /// Is <paramref name="listen"/> a network (non-loopback) bind, i.e. anything other than the IPv4 loopback range
    /// <c>127.0.0.0/8</c>? Absent or blank is not exposed. Everything else is exposed and gets the full validation: a real IP,
    /// <c>0.0.0.0</c>/<c>::</c>, the IPv6 loopback <c>::1</c> (the store's loopback handling is IPv4-<c>127</c> only), and any
    /// value that is not an IP (<c>localhost</c>, <c>*</c>, a hostname), which the store bind (<see cref="IPAddress.Parse"/>)
    /// rejects by degrading to loopback. Fail-safe: unknown means exposed means validated, never silently bound.
    /// </summary>
    public static bool IsExposedListenAddress(string? listen)
    {
        if (string.IsNullOrWhiteSpace(listen))
        {
            return false;
        }

        if (IPAddress.TryParse(listen.Trim(), out var ip))
        {
            /* The ONLY non-exposed value is an IPv4 address in 127.0.0.0/8 (canonical loopback). */
            return !(ip.AddressFamily == AddressFamily.InterNetwork && ip.GetAddressBytes()[0] == 127);
        }

        /* Not an IP at all (localhost / hostname / "*") — treat as exposed; the store bind degrades to
           loopback because it cannot IPAddress.Parse it. */
        return true;
    }

    /// <summary>
    /// Normalizes <c>postgres.network.role</c> to the pg_hba login role: absent or blank gives <c>viewer</c> (read-only remote),
    /// <c>viewer</c>/<c>admin</c> pass through (case-insensitively), anything else gives null (the store degrades to loopback).
    /// Never returns <c>darling</c> (the superuser is service-only).
    ///
    /// <para>For callers asking whether the store is reachable as admin (<c>DarlingWorker</c>'s startup warning): where both
    /// roles are admitted it answers <c>admin</c>, because write-capable access is reachable from the network.</para>
    /// </summary>
    public static string? NormalizeNetworkRole(string? role)
    {
        var roles = NormalizeNetworkRoles(role);

        /* Count == 0 cannot happen today — the plural returns null or a non-empty list — but this is the one
           caller that would INDEX the result, and a future "return the ones we understood" would turn that
           invariant into an IndexOutOfRangeException at service startup rather than a degrade. Checked here
           because every other caller already checks it. */
        if (roles is null || roles.Count == 0)
        {
            return null;
        }

        return roles.Contains("admin", StringComparer.Ordinal) ? "admin" : roles[0];
    }

    /// <summary>
    /// Every pg_hba login role <c>postgres.network.role</c> admits, in a stable order (#2665). One rule is written per role, so a
    /// team can reach the same store with an <c>admin</c> Viewer and read-only <c>viewer</c> ones.
    ///
    /// <para>Accepts <c>"admin"</c>, <c>"viewer"</c> and <c>"sources"</c> (#5654: every external alert source login, through the
    /// <c>darling_alert_sources</c> group), alone or several separated by a comma, a plus or whitespace (<c>"admin,viewer"</c>).
    /// <c>sources</c> is a token, not a role name: the pg_hba line writes it as <c>+darling_alert_sources</c>
    /// (<c>DarlingManagedPostgres.PgHbaRoleField</c>). A JSON array is not worth a breaking change to a field that has shipped.</para>
    ///
    /// <para>Absent or blank still means <c>viewer</c> alone, so an existing configuration cannot quietly gain admin-capable
    /// network access.</para>
    ///
    /// <para>Returns null when any element is unrecognised, so the store degrades to loopback with the reason named. A typo in
    /// one of two roles must not open the store with the other.</para>
    /// </summary>
    public static IReadOnlyList<string>? NormalizeNetworkRoles(string? role)
    {
        /* Literals rather than DarlingManagedPostgres.ViewerRoleName/AdminRoleName: originally forced
           (the type carried [SupportedOSPlatform("windows")] until #3241 moved the attribute onto its
           Windows-only members, so referencing the consts raised CA1416 here), kept so this classifier
           stays decoupled from the managed store. The names mirror those consts (pinned equal by test). */
        if (string.IsNullOrWhiteSpace(role))
        {
            return new[] { "viewer" };
        }

        var parts = role.Split(
            new[] { ',', '+', ' ', '\t', '\r', '\n' },
            StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        /* Separators and nothing else (",", "+") is NOT the blank case: the operator wrote a value and none
           of it names a role, so it takes the same fail-closed path as a typo rather than being read as the
           viewer default. Guessing here would expose a store off the back of a malformed field. */
        if (parts.Length == 0)
        {
            return null;
        }

        var seen = new List<string>();

        foreach (var part in parts)
        {
            var normalized = part.ToLowerInvariant();

            if (normalized is not ("viewer" or "admin" or "sources"))
            {
                return null;
            }

            if (!seen.Contains(normalized, StringComparer.Ordinal))
            {
                seen.Add(normalized);
            }
        }

        /* Stable order regardless of how it was written, so the generated pg_hba block is identical for
           "admin,viewer" and "viewer,admin" — otherwise the reconciler rewrites the file and reloads the
           server every time somebody reorders the field. Ordinal order: admin, sources, viewer. */
        seen.Sort(StringComparer.Ordinal);
        return seen;
    }
}

/// <summary>Teams/Slack incoming-webhook alert delivery; a channel is enabled by a non-empty URL.</summary>
public sealed class WebhooksConfig
{
    [JsonPropertyName("teamsUrl")]
    public string TeamsUrl { get; set; } = "";

    [JsonPropertyName("teamsProxy")]
    public string TeamsProxy { get; set; } = "";

    [JsonPropertyName("slackUrl")]
    public string SlackUrl { get; set; } = "";

    [JsonPropertyName("slackProxy")]
    public string SlackProxy { get; set; } = "";

    /// <summary>
    /// #7656: the Slack bot token (<c>xoxb-</c>, V252 <c>config_notification.slack_bot_token</c>) the bot posts investigation
    /// threads with. Sealed as the store holds it, in its own slot and to no proxy, and opened by
    /// <see cref="DarlingWebhookSecrets.Open"/>. A value that is not sealed is read as stored and sealed at the next start.
    /// </summary>
    [JsonPropertyName("slackBotToken")]
    public string SlackBotToken { get; set; } = "";

    /// <summary>
    /// #7656: the Slack app-level token (<c>xapp-</c>, V252 <c>config_notification.slack_app_token</c>) a Socket Mode listener connects
    /// with. Sealed and opened as <see cref="SlackBotToken"/> is; stored now, read by nothing beyond the opener yet.
    /// </summary>
    [JsonPropertyName("slackAppToken")]
    public string SlackAppToken { get; set; } = "";

    /* Generic webhook (#1506): POSTs an operator-authored JSON body to any endpoint, so an alert can drive
       automation we ship no adapter for (PagerDuty, Opsgenie, n8n, a GitHub repository_dispatch that re-runs
       a workflow). Enabled by a non-empty URL, like the sibling channels. */

    [JsonPropertyName("genericUrl")]
    public string GenericUrl { get; set; } = "";

    /// <summary>
    /// A JSON object of request headers, e.g. <c>{"Authorization":"Bearer ghp_..."}</c>. A bearer secret, carved out of the
    /// read-only viewer role's column grants alongside <c>generic_url</c> (<c>DarlingManagedRoles.ViewerRestrictedConfigTables</c>).
    /// </summary>
    [JsonPropertyName("genericHeaders")]
    public string GenericHeaders { get; set; } = "";

    /// <summary>The JSON body, with <c>{{metric}}</c>/<c>{{server}}</c>/… placeholders; empty uses the shared default.
    /// <c>{{investigation_json}}</c> (#5821) is the investigation request the alert opened or joined, empty when it opened none.
    /// <c>{{status}}</c> (#6718) is <c>firing</c> on a fire and <c>resolved</c> on a resolution send.</summary>
    [JsonPropertyName("genericBodyTemplate")]
    public string GenericBodyTemplate { get; set; } = "";

    [JsonPropertyName("genericProxy")]
    public string GenericProxy { get; set; } = "";

    /// <summary>
    /// The generic URL's signing keys (#5998, V193): sealed as the store holds them, opened by
    /// <see cref="DarlingWebhookSecrets.Open"/>. Store only: Darling generates the key, so darling.json never carries one and
    /// this is never written to JSON.
    /// </summary>
    [JsonIgnore]
    public WebhookSigningKeys? GenericSigning { get; set; }

    /* PagerDuty webhook — Events API v2. The routing key is a bearer-secret-like opaque token (comparable
       to the Teams/Slack/Generic webhook URLs), so it is stored as a plaintext column in Postgres with a
       column-level REVOKE from the read-only viewer role (DarlingManagedRoles.ViewerRestrictedConfigTables).
       Enabled by a non-empty routing key, like the sibling channels. */

    [JsonPropertyName("pagerDutyRoutingKey")]
    public string PagerDutyRoutingKey { get; set; } = "";

    [JsonPropertyName("pagerDutyUseEuRegion")]
    public bool PagerDutyUseEuRegion { get; set; } = false;

    [JsonPropertyName("pagerDutyProxy")]
    public string PagerDutyProxy { get; set; } = "";

    /// <summary>
    /// Opt-in (V166, <c>config_notification.pagerduty_auto_resolve</c>): the closing edge of an edge-type alert pair is
    /// delivered to PagerDuty as a <c>resolve</c> event that closes the incident its firing edge's trigger opened, instead of
    /// the shipped info-severity trigger that leaves it open. Authoritative in the store, so a reload applies it live.
    /// </summary>
    [JsonPropertyName("pagerDutyAutoResolve")]
    public bool PagerDutyAutoResolve { get; set; } = false;

    /* V187 (#5825): send an alert's resolution to the channels its fire reached, one opt-in per channel, all off by
       default. Stored on the singleton notification row beside the destinations they govern. A route can override
       each for its own destinations; NotificationRouteResolutions holds that rule. */

    /// <summary>Send resolutions to Slack (<c>config_notification.slack_send_resolutions</c>).</summary>
    [JsonPropertyName("slackSendResolutions")]
    public bool SlackSendResolutions { get; set; } = false;

    /// <summary>Send resolutions to Teams (<c>config_notification.teams_send_resolutions</c>).</summary>
    [JsonPropertyName("teamsSendResolutions")]
    public bool TeamsSendResolutions { get; set; } = false;

    /// <summary>Send resolutions to the generic webhook (<c>config_notification.generic_send_resolutions</c>).</summary>
    [JsonPropertyName("genericSendResolutions")]
    public bool GenericSendResolutions { get; set; } = false;
}

public sealed class MonitoredServer
{
    [JsonPropertyName("name")]
    public string Name { get; set; } = "";

    /// <summary>
    /// Which database engine this target runs: <c>"sqlserver"</c> (default) or <c>"postgres"</c> (also postgresql, pg,
    /// aurora-postgresql). It is configuration, not probed, because it must be known before connecting: it decides the driver
    /// and the detection query. An omitted or unrecognized value means SQL Server.
    /// </summary>
    [JsonPropertyName("engine")]
    public string Engine { get; set; } = "sqlserver";

    [JsonPropertyName("host")]
    public string Host { get; set; } = "";

    /// <summary>
    /// TCP port for PostgreSQL targets on a non-default port. <c>0</c> means the driver default, 5432.
    /// <para>Unused for SQL Server, which carries a non-default port in the host as <c>host,1433</c>. A SQL Server entry with a
    /// non-zero <c>port</c> still starts, but <c>--validate-config</c> and the service log warn that it is ignored (#6583), and
    /// <c>add_servers</c> and <c>edit_server</c> refuse it.</para>
    /// </summary>
    [JsonPropertyName("port")]
    public int Port { get; set; }

    /// <summary>Azure SQL Database: the one database this entry monitors (feeds the storage-name identity).</summary>
    [JsonPropertyName("database")]
    public string? Database { get; set; }

    /// <summary>"integrated" (default, recommended for a service account) or "sql".</summary>
    [JsonPropertyName("auth")]
    public string Auth { get; set; } = "integrated";

    [JsonPropertyName("username")]
    public string? Username { get; set; }

    /// <summary>DPAPI-LocalMachine-protected password, base64 — produced by --encrypt-password.</summary>
    [JsonPropertyName("encryptedPassword")]
    public string? EncryptedPassword { get; set; }

    /// <summary>Plaintext password — dev convenience only; the service logs a warning when used.</summary>
    [JsonPropertyName("password")]
    public string? Password { get; set; }

    [JsonPropertyName("readOnlyIntent")]
    public bool ReadOnlyIntent { get; set; }

    [JsonPropertyName("trustServerCertificate")]
    public bool TrustServerCertificate { get; set; }

    /// <summary>Mandatory (default) | Strict | Optional — unknown values fail closed to Mandatory.</summary>
    [JsonPropertyName("encryptMode")]
    public string EncryptMode { get; set; } = "Mandatory";

    [JsonPropertyName("multiSubnetFailover")]
    public bool MultiSubnetFailover { get; set; }

    /// <summary>
    /// #6254: where Query Store is read from instead of this server, a host (<c>host,port</c> allowed) or an availability group
    /// listener name. Empty reads it from the server itself. SQL Server only. The replica connection is
    /// <see cref="MonitoredServerConnection.BuildQueryStoreReplicaConnectionString"/>. It is the last field of
    /// <see cref="ConnectionIdentity"/> and is bound into a sealed password (<see cref="SecretBinding"/>) only when set, so a
    /// change needs the password again and no stored password is sent to a replica host nobody entered it for.
    /// </summary>
    [JsonPropertyName("queryStoreReplica")]
    public string? QueryStoreReplica { get; set; }

    [JsonPropertyName("excludedDatabases")]
    public List<string> ExcludedDatabases { get; set; } = new();

    /// <summary>
    /// #7639: on Azure SQL Database, the databases that get Extended Events sessions (deadlock, blocked process, client timeout,
    /// long query completions), each a database-scoped session that Azure caps per pool. Empty means every database. When set,
    /// only these get a session, and <see cref="ExcludedDatabases"/> still applies and wins. A server-scoped session on a box
    /// SQL Server ignores this. A session already made in a database left off the list stays. The ownerless legacy long-query
    /// session is dropped in every database. Stored in <c>config.config_monitored_servers.xe_session_databases</c> (V247).
    /// </summary>
    [JsonPropertyName("xeSessionDatabases")]
    public List<string> XeSessionDatabases { get; set; } = new();

    /// <summary>
    /// The server's monthly cost/budget in USD, the twin of Lite's <c>ServerConnection.MonthlyCostUsd</c>. User input, not
    /// collected data: every FinOps cost figure is proportional math on this number. 0 hides the cost columns and cards in the
    /// viewer's FinOps tab, like Lite.
    /// </summary>
    [JsonPropertyName("monthlyCostUsd")]
    public decimal MonthlyCostUsd { get; set; }

    /// <summary>
    /// Per-server override of the deadlock/blocking alert delivery mode (#1236). Null inherits <see cref="AlertsConfig.DeliveryMode"/>.
    /// Populated from <c>config_monitored_servers.alert_delivery_mode_override</c> at read time and resolved per fired alert by
    /// <c>AlertDeliveryModeResolver</c>.
    /// </summary>
    [JsonPropertyName("alertDeliveryModeOverride")]
    [JsonConverter(typeof(JsonStringEnumConverter))]
    public AlertNotificationMode? AlertDeliveryModeOverride { get; set; }

    /// <summary>
    /// #6771: this server's own plan-capture setting, read from <c>config_monitored_servers.capture_plans</c>. Null uses
    /// <see cref="DarlingConfig.CapturePlans"/>, true keeps plan XML for this server whatever that says, false collects
    /// statistics without plan XML. Store-only: darling.json has no per-server counterpart.
    /// </summary>
    [JsonIgnore]
    public bool? CapturePlans { get; set; }

    [JsonIgnore]
    public bool UsesSqlAuth => string.Equals(Auth, "sql", StringComparison.OrdinalIgnoreCase);

    /// <summary>Microsoft Entra service principal (application/client id + client secret) — non-interactive,
    /// so it fits a headless collector. The client id is carried in <see cref="Username"/> and the secret in
    /// <see cref="EncryptedPassword"/> (same DPAPI shape as a SQL password), so it needs no new config field.
    /// #3484.</summary>
    [JsonIgnore]
    public bool UsesServicePrincipal => string.Equals(Auth, "serviceprincipal", StringComparison.OrdinalIgnoreCase);

    /// <summary>Azure managed identity (system- or user-assigned) — non-interactive and secret-less. A
    /// user-assigned identity names its client id in <see cref="Username"/>; a system-assigned one leaves it
    /// blank. #3484.</summary>
    [JsonIgnore]
    public bool UsesManagedIdentity => string.Equals(Auth, "managedidentity", StringComparison.OrdinalIgnoreCase);

    /// <summary>Either of the two non-interactive Microsoft Entra modes. The INTERACTIVE Entra modes (MFA,
    /// device-code, default-credential) are deliberately not supported for an unattended service — they need a
    /// broker or a signed-in user; Lite offers them, the headless collector does not.</summary>
    [JsonIgnore]
    public bool UsesEntra => UsesServicePrincipal || UsesManagedIdentity;

    /// <summary>True when the connect path must have a resolved secret in hand. SQL auth (password) and
    /// service principal (client secret) both carry one in <see cref="EncryptedPassword"/>/<see cref="Password"/>;
    /// integrated and managed identity carry none.</summary>
    [JsonIgnore]
    public bool RequiresResolvedSecret => UsesSqlAuth || UsesServicePrincipal;

    /// <summary>
    /// <see cref="Engine"/> parsed. Anything unrecognized resolves to <see cref="CollectorTargetEngine.SqlServer"/> rather than
    /// throwing, so a typo in one entry cannot stop the service monitoring everything else. The mismatch surfaces at once, since
    /// the SQL Server detection query fails against a Postgres target.
    /// </summary>
    [JsonIgnore]
    public CollectorTargetEngine TargetEngine => MonitoredEngineKind.ParseConfiguredEngine(Engine);

    /// <summary>True when this entry targets PostgreSQL, so the SQL Server-only config is inapplicable.</summary>
    [JsonIgnore]
    public bool IsPostgres => TargetEngine == CollectorTargetEngine.PostgreSql;

    /// <summary>Display name falls back to the host.</summary>
    [JsonIgnore]
    public string DisplayName => string.IsNullOrWhiteSpace(Name) ? Host : Name;

    /// <summary>
    /// The canonical storage identity (<c>host[:database][:pg][:port][:RO]</c>), hashed to server_id via the shared
    /// ServerIdHelper, so this entry derives the same id Lite would.
    ///
    /// <para>#2218: engine and port are passed so a PostgreSQL instance cannot collide with a SQL Server on the same host, or
    /// with another PostgreSQL instance on that host. Both are inert for a SQL Server entry (<c>Engine</c> folds to no token and
    /// <c>Port</c> stays 0, since SQL Server carries its port in <c>Host</c>), so its name is unchanged.</para>
    /// </summary>
    [JsonIgnore]
    public string StorageName => PerformanceMonitor.Common.ServerIdHelper.BuildStorageName(
        Host, Database, ReadOnlyIntent, Engine, Port);

    /// <summary>
    /// <c>config_monitored_servers.server_id</c> as read from the store, or null for an entry with no store row yet (a
    /// <c>darling.json</c> bootstrap entry before the first seed).
    ///
    /// <para>Not settable from the file (<see cref="JsonIgnore"/>): the registry is authoritative for identity once seeded, and
    /// a pinned <c>server_id</c> in the file would be a second authority that could disagree silently.</para>
    /// </summary>
    [JsonIgnore]
    public int? StoredServerId { get; set; }

    /// <summary>
    /// <c>config_monitored_servers.plan_force_bot_enabled</c> as read from the store, write-gate 2 of the #2138 two-gate
    /// contract. A live force on this server requires the global <c>forcePlanBot</c> gates and this flag.
    ///
    /// <para>Not settable from the file (<see cref="JsonIgnore"/>), the <see cref="StoredServerId"/> reasoning applied to a write
    /// authorization: a file knob would be a silent no-op on every seeded box (#2254), the worst case for a gate on writes to a
    /// production server. The seed always writes false, and opting a server in is a store write.</para>
    /// </summary>
    [JsonIgnore]
    public bool PlanForceBotEnabled { get; set; }

    /// <summary>
    /// The remediation credential's login name (<c>config_monitored_servers.remediation_username</c>), the second, per-server,
    /// opt-in identity a #2138 phase-1 action runs as.
    ///
    /// <para>The monitoring credential is never used for a write. The write travels on its own identity or not at all, with no
    /// fallback: null means this server has no phase-1 surface (see
    /// <see cref="PerformanceMonitor.Analysis.OperatorRemediationGate.SurfaceFor"/>).</para>
    ///
    /// <para>Presence is the auth mode, with no <c>remediationAuth</c> sibling. An integrated remediation identity would be the
    /// service account, which is the monitoring identity, so a remediation credential is always SQL auth.</para>
    ///
    /// <para>Settable from the file, unlike <see cref="PlanForceBotEnabled"/>: that flag is an arm state and a file knob would
    /// be a silent no-op on a seeded box (#2254), while this is a credential, and the container deploy has no viewer to type one
    /// into. It is not only a seed value (#6262): when both keys are present,
    /// <c>StoreConfigProvider.SyncRemediationLoginsAsync</c> sets or replaces the registered server's login on every start, only
    /// on the server that pairs with this entry and connects the same way. Absent keys never clear it, and one key alone changes
    /// nothing (it is logged), so removing the keys disarms nothing. To stop agent actions on a server, turn off its action
    /// switches or agent changes service-wide (neither covers operator remediation from the Viewer). To remove the login so
    /// neither agents nor operators can use it, take both keys out of the file and run, as the store owner,
    /// <c>UPDATE config_monitored_servers SET remediation_username = NULL, remediation_encrypted_password = NULL,
    /// modified_at = now() AT TIME ZONE 'UTC' WHERE name = 'alpha-sql-01'</c>. Services sharing a store should declare the same
    /// logins, because each copies its own file on start.</para>
    /// </summary>
    [JsonPropertyName("remediationUsername")]
    public string? RemediationUsername { get; set; }

    /// <summary>
    /// The remediation credential's secret: an <c>env:</c>/<c>file:</c> reference (resolved by <c>DarlingSecretSource</c>) or a
    /// DPAPI-LocalMachine blob, base64, from <c>--encrypt-password</c> like <see cref="EncryptedPassword"/>. Only a reference
    /// works for every action (#6262): a Level 3 server action (#5632) refuses any other form as <c>credential_not_reference</c>.
    /// A blob opens for operator remediation (#2138), but the agent server actions (plan force, plan eviction, session kill)
    /// accept only a reference, and <c>--validate-config</c> and the service warn about a blob. A plain password is not copied
    /// into the store. There is no plaintext sibling (unlike <see cref="Password"/>), because a wrong monitoring password fails
    /// a read and a wrong remediation password fails a write to a production server.
    /// </summary>
    [JsonPropertyName("remediationEncryptedPassword")]
    public string? RemediationEncryptedPassword { get; set; }

    /// <summary>
    /// The login the PostgreSQL hypothetical-index check runs under (<c>config_monitored_servers.hypothetical_index_username</c>,
    /// #6170), a third identity beside the monitoring and remediation logins, set up the way the remediation login is.
    ///
    /// <para>The check plans statements from <c>pg_stat_statements</c>, and planning can evaluate a function a database role
    /// created when its arguments are constants, under the roles of the login that plans. So it never runs under the monitoring
    /// login, which usually holds <c>pg_monitor</c> or <c>pg_read_all_stats</c>. This login needs only CONNECT, USAGE on the
    /// schemas and SELECT on the tables of the statements to test. Null means the check is refused on this server with a message
    /// saying what to set up. No fallback.</para>
    ///
    /// <para>Always SQL auth. Read at seed time, and (#6262) when both keys are in the file they are applied to the registered
    /// server on every start (<c>StoreConfigProvider.SyncHypotheticalIndexLoginsAsync</c>), only on the server that pairs with
    /// this entry and connects the same way. The file never clears the slot, because an owner's UPDATE on the store row is a
    /// documented way to set it too. Only an <c>env:</c> or <c>file:</c> reference is written.</para>
    /// </summary>
    [JsonPropertyName("hypotheticalIndexUsername")]
    public string? HypotheticalIndexUsername { get; set; }

    /// <summary>
    /// The password of <see cref="HypotheticalIndexUsername"/> as an <c>env:NAME</c> or <c>file:path</c> reference, read on the Darling
    /// host when the check runs. Only a reference is accepted: a stored password is refused, as it is for the remediation login.
    /// </summary>
    [JsonPropertyName("hypotheticalIndexEncryptedPassword")]
    public string? HypotheticalIndexEncryptedPassword { get; set; }

    /// <summary>
    /// The AWS IAM role Darling assumes to reach this Amazon RDS or Aurora target (#5452), as a role ARN such as
    /// <c>arn:aws:iam::123456789012:role/darling-monitor</c>. Unset means the process's own AWS credentials. PostgreSQL targets only.
    ///
    /// <para>darling.json seeds only a new row: the seed is <c>ON CONFLICT DO NOTHING</c> (<c>StoreConfigProvider</c>), so
    /// changing this in the file does not move a stored server. Edit it from the web, the MCP tool or the desktop viewer.</para>
    /// </summary>
    [JsonPropertyName("awsRoleArn")]
    public string? AwsRoleArn { get; set; }

    /// <summary>
    /// The external ID sent with the AssumeRole call for <see cref="AwsRoleArn"/> (#5452), when the role's trust policy
    /// asks for one. Needs a role. Seeds a new row only, like the role.
    /// </summary>
    [JsonPropertyName("awsExternalId")]
    public string? AwsExternalId { get; set; }

    /// <summary>
    /// The Azure resource id of a PostgreSQL flexible server (#12299), which Azure Monitor metrics are read for:
    /// <c>/subscriptions/{guid}/resourceGroups/{group}/providers/Microsoft.DBforPostgreSQL/flexibleServers/{name}</c>. The name
    /// must be the first label of <see cref="Host"/>, which must end <c>.postgres.database.azure.com</c>. Seeds a new row only.
    /// </summary>
    [JsonPropertyName("azureResourceId")]
    public string? AzureResourceId { get; set; }

    /// <summary>
    /// The role and external ID as one value, trimmed, or null when no role is set (an external ID with no role is
    /// never used). Two servers with the same key share one assumed-role session.
    /// </summary>
    [JsonIgnore]
    public Targets.AwsRoleKey? AwsRoleKey
    {
        get
        {
            var role = AwsRoleSettings.Normalize(AwsRoleArn);
            return role is null ? null : new Targets.AwsRoleKey(role, AwsRoleSettings.Normalize(AwsExternalId));
        }
    }

    /// <summary>
    /// Whether this server is armed for operator-initiated remediation: both halves of the credential are present. A one-sided
    /// credential is a misconfiguration, so it reads as unarmed rather than something to attempt and fail at against production.
    /// </summary>
    [JsonIgnore]
    public bool HasRemediationCredential =>
        !string.IsNullOrWhiteSpace(RemediationUsername) &&
        !string.IsNullOrWhiteSpace(RemediationEncryptedPassword);

    /// <summary>
    /// Whether darling.json itself declares <see cref="EncryptedPassword"/> as it stands: the same <c>env:</c>/<c>file:</c>
    /// reference or old-format (DPAPI) value, in this slot, for this server id (#5240, #5366). It lets such a reference resolve
    /// when it names one of the service's own configuration files or secrets
    /// (<see cref="DarlingSecrets.ResolvePassword(MonitoredServer, out bool, IPasswordKeyRing?)"/>) and lets an old-format value
    /// open without a pin. Every other owned reference is refused where it resolves. A sealed value is never marked.
    ///
    /// <para>Set in two places, never from a stored value. <see cref="DarlingConfig.Parse"/> sets it on an entry read from the
    /// file. <c>StoreConfigProvider.BuildServerFromRow</c> sets it on a server built from a store row only when a file entry with
    /// the same server id declares the same text in this slot, so a row naming another server's reference is not marked.
    /// <see cref="JsonIgnore"/>: the file cannot set it and it is not stored.</para>
    /// </summary>
    [JsonIgnore]
    internal bool EncryptedPasswordDeclaredByFile { get; set; }

    /// <summary>True when darling.json declares the reference in <see cref="EncryptedPassword"/> for this server with connection
    /// settings that differ from this row's (#9693). It never lets the reference resolve: it only chooses the refusal's sentence.
    /// Set where a server is built from a store row (<c>StoreConfigProvider.MarkSlotsTheFileDeclares</c>), never from a stored value.</summary>
    [JsonIgnore]
    internal bool EncryptedPasswordDeclaredForOtherSettings { get; set; }

    /// <summary><see cref="EncryptedPasswordDeclaredByFile"/> for <see cref="RemediationEncryptedPassword"/>.</summary>
    [JsonIgnore]
    internal bool RemediationEncryptedPasswordDeclaredByFile { get; set; }

    /// <summary><see cref="EncryptedPasswordDeclaredByFile"/> for <see cref="HypotheticalIndexEncryptedPassword"/> (#6170).</summary>
    [JsonIgnore]
    internal bool HypotheticalIndexEncryptedPasswordDeclaredByFile { get; set; }

    /// <summary>
    /// The connection as the store row holds it, read once by <see cref="ServerConnectionIdentity.FromStoredColumns"/> from the
    /// raw columns (null text and a null port are not defaulted). Null for an entry read from darling.json, whose own properties
    /// are the connection (#5366).
    /// </summary>
    [JsonIgnore]
    internal ServerConnectionIdentity? StoredIdentity { get; set; }

    /// <summary>The pin taken at upgrade for the <c>encryptedPassword</c> slot, when the store holds one (#5366).</summary>
    [JsonIgnore]
    internal LegacyPin? SecretPin { get; set; }

    /// <summary>The pin taken at upgrade for the remediation slot, when the store holds one (#5366).</summary>
    [JsonIgnore]
    internal LegacyPin? RemediationPin { get; set; }

    /// <summary>True while the one-time pin step is waiting to run when the configuration is read (#5456, #9749). It is a fact about the
    /// service, not about one slot: it covers the <c>encryptedPassword</c> and remediation slots alike. An old-format password with no pin
    /// then opens once the step has run, so its refusal says to wait and is not a failure that needs an operator.</summary>
    [JsonIgnore]
    internal bool SecretPinWaiting { get; set; }

    /// <summary>
    /// The connection settings this server's saved password is bound to (#5366). Throws <see cref="ArgumentException"/> when a
    /// field is not valid text; the resolver treats that as the saved password not matching this connection.
    /// </summary>
    [JsonIgnore]
    internal ServerConnectionIdentity ConnectionIdentity => StoredIdentity ?? ServerConnectionIdentity.FromStoredColumns(
        Host, Port, Engine, Database, ReadOnlyIntent, Auth, Username, EncryptMode, TrustServerCertificate, MultiSubnetFailover,
        QueryStoreReplica);

    /// <summary>The binding a sealed <c>encryptedPassword</c> must have been sealed for.</summary>
    [JsonIgnore]
    internal PasswordBinding SecretBinding => PasswordBinding.ForServer(ConnectionIdentity);

    /// <summary>The binding a sealed remediation password must have been sealed for.</summary>
    [JsonIgnore]
    internal PasswordBinding RemediationBinding => PasswordBinding.ForRemediation(ConnectionIdentity, RemediationUsername);

    /// <summary>
    /// This server's <c>server_id</c>: the stored value when there is one, otherwise derived from <see cref="StorageName"/>.
    ///
    /// <para>This is the single place a monitored server's identity is decided (#2218, #2158), so a stored surrogate is useful
    /// only if nothing re-derives it behind the store's back. The store is preferred over the derivation, which keeps a stored id
    /// that no longer matches its host working.</para>
    /// </summary>
    [JsonIgnore]
    public int ServerId =>
        StoredServerId ?? PerformanceMonitor.Common.ServerIdHelper.GetDeterministicHashCode(StorageName);
}

/// <summary>
/// Declared peer stores (#2339), the <c>peers</c> block. A fleet split across several boxes gives every box a store that
/// knows only its own slice, so an agent asking the wrong endpoint gets a not-found indistinguishable from "nobody monitors
/// it". Declaring the siblings makes the split legible in the MCP instructions, <c>list_servers</c> and the
/// server-resolution miss message.
///
/// <para>Disclosure only: a peer is a name and a sentence, this service never contacts one, and cross-store reads are a much
/// larger surface. <see cref="Validate"/> refuses text that looks like a connection string or credential, because everything
/// here is sent verbatim to every connected MCP client.</para>
///
/// <para>File-only (not seeded into the store): it describes the deployment topology of this box, which a peer's Viewer must
/// not edit. An edit takes effect on restart.</para>
/// </summary>
public sealed class PeersConfig
{
    /// <summary>
    /// One sentence naming what THIS store monitors — the anchor everything else is relative to
    /// ("the 42 us-east-1 SQL Server primaries"). Optional; omit it and the peer list is still disclosed.
    /// </summary>
    [JsonPropertyName("thisStoreCovers")]
    public string ThisStoreCovers { get; set; } = "";

    /// <summary>
    /// A short label naming this store itself (#3500), such as "the use1 store", where <see cref="ThisStoreCovers"/> stays the
    /// sentence. When set, every fleet-level store self-alert fires under this label instead of the constant "Monitor Store", so
    /// two stores' identical self-alerts are distinguishable and downstream dedup does not collide them.
    ///
    /// <para>Opt-in, and setting it is accepting a re-key. The label is part of the self-alerts' delivery fingerprint, so
    /// changing it orphans every open downstream work item keyed on the old one. A hostname fallback is not taken for that
    /// reason: it would re-key every existing install silently on upgrade.</para>
    ///
    /// <para>Mute rules match the alert row's spelling: a rule scoped to "Monitor Store" stops matching the moment this is set,
    /// so re-scope it to the label. A label equal to a monitored server's display name is not policed (the registry is
    /// store-authoritative, so validation cannot see it) but would make the two indistinguishable on every shared surface. Do not
    /// reuse one.</para>
    ///
    /// <para>File-only like its siblings. Trimmed, blank means unset, and an edit takes effect on restart.</para>
    /// </summary>
    [JsonPropertyName("storeName")]
    public string StoreName { get; set; } = "";

    /// <summary>The sibling Darling stores. Empty (the default) = nothing declared, and every surface behaves as before.</summary>
    [JsonPropertyName("stores")]
    public List<PeerStoreConfig> Stores { get; set; } = new();

    /* Substrings that mean the operator pasted a credential or a whole connection string into a field whose
       entire purpose is to be broadcast. Matched case-insensitively against every peer string. Deliberately
       a short, high-signal list rather than a secret detector: it catches the realistic mistake (copying a
       peer's connectionString in as its description) without pretending to be a scanner. */
    private static readonly string[] CredentialShapedTokens =
    {
        "password=", "pwd=", "connectionstring", "integrated security=", "accountkey=", "secretaccesskey",
    };

    /// <summary>
    /// Validates a peers block and returns human-readable problems (empty is valid). Fatal, like the rest of
    /// <see cref="DarlingConfig.Validate"/>, for two shapes: a peer that cannot be named, and any peer text that looks like it
    /// carries a secret (failing open would broadcast it). A peer with a name but no <c>covers</c> sentence is allowed and
    /// renders as just the name.
    /// </summary>
    public static IReadOnlyList<string> Validate(PeersConfig? peers)
    {
        var problems = new List<string>();
        if (peers is null)
        {
            return problems;
        }

        // Checked first, before anything can short-circuit. An explicit `"stores": null` in the JSON (System.Text.Json assigns null
        // over the property initializer) must not skip the credential guard on the one field still disclosed in that config (#2339).
        var selfText = peers.ThisStoreCovers ?? "";
        var selfOffending = CredentialShapedTokens.FirstOrDefault(
            t => selfText.Contains(t, StringComparison.OrdinalIgnoreCase));

        if (selfOffending is not null)
        {
            problems.Add(
                $"peers.thisStoreCovers contains '{selfOffending}'. The peers block is DISCLOSURE ONLY — its text " +
                "is sent verbatim to every connected MCP client — so it must carry no connection string and no " +
                "credential.");
        }

        /* storeName gets the same unconditional guard, in the same pre-early-return position, for a stronger
           version of the same reason: it is not only disclosed to MCP clients, it rides OUT on every
           self-alert delivery channel (#3500) — Teams, Slack, PagerDuty, the generic webhook, email. */
        var storeNameText = peers.StoreName ?? "";
        var storeNameOffending = CredentialShapedTokens.FirstOrDefault(
            t => storeNameText.Contains(t, StringComparison.OrdinalIgnoreCase));

        if (storeNameOffending is not null)
        {
            problems.Add(
                $"peers.storeName contains '{storeNameOffending}'. The store label is sent verbatim on every " +
                "self-alert delivery channel and to every connected MCP client, so it must carry no connection " +
                "string and no credential. Name the box, not how to reach it.");
        }

        if (peers.Stores is null)
        {
            return problems;
        }

        for (int i = 0; i < peers.Stores.Count; i++)
        {
            var peer = peers.Stores[i];
            if (peer is null)
            {
                continue;
            }

            var label = string.IsNullOrWhiteSpace(peer.Name) ? $"peers.stores[{i}]" : $"peer '{peer.Name.Trim()}'";

            if (string.IsNullOrWhiteSpace(peer.Name))
            {
                problems.Add(
                    $"{label}: name is required — it is what an agent tells its human to point at, so a peer " +
                    "with only a description cannot be acted on.");
            }

            foreach (var value in PeerStrings(peer))
            {
                var offending = CredentialShapedTokens.FirstOrDefault(
                    t => value.Contains(t, StringComparison.OrdinalIgnoreCase));

                if (offending is not null)
                {
                    /* #4316 round 1 (M3): index, never label — label can BE the offending text (peer.Name is
                       exactly the field this check inspects), and a config-validation problem list is the kind
                       of thing that ends up pasted into a support ticket or a log. */
                    problems.Add(
                        $"peers.stores[{i}]: peer text contains '{offending}'. The peers block is DISCLOSURE ONLY — " +
                        "its text is sent verbatim to every connected MCP client — so it must carry no connection " +
                        "string and no credential. Describe what the peer monitors, not how to reach it.");
                    break;
                }
            }
        }

        return problems;
    }

    /// <summary>The credential-shaped substring <paramref name="text"/> carries, or null. The front door's store names use the
    /// same list, because a store name goes into a header and a page address.</summary>
    internal static string? FindCredentialShapedToken(string text)
        => CredentialShapedTokens.FirstOrDefault(t => text.Contains(t, StringComparison.OrdinalIgnoreCase));

    private static IEnumerable<string> PeerStrings(PeerStoreConfig peer)
    {
        yield return peer.Name ?? "";
        yield return peer.Covers ?? "";

        foreach (var match in peer.Matches ?? new List<string>())
        {
            yield return match ?? "";
        }
    }
}

/// <summary>
/// One declared peer store: what to call it, what it covers in prose, and optionally which server names it
/// owns. No address and no credential by design — see <see cref="PeersConfig"/>.
/// </summary>
public sealed class PeerStoreConfig
{
    /// <summary>
    /// What to call this store — whatever an operator would recognize (the box name, "the use1 store").
    /// Required: it is the actionable half of the disclosure.
    /// </summary>
    [JsonPropertyName("name")]
    public string Name { get; set; } = "";

    /// <summary>
    /// A short sentence naming what that store monitors ("the readable replicas of the use1 primaries, from
    /// us-east-2"). Human prose — never parsed, only shown.
    /// </summary>
    [JsonPropertyName("covers")]
    public string Covers { get; set; } = "";

    /// <summary>
    /// Optional server-name substrings this peer declares it monitors (<c>"use1"</c>, <c>"-replica"</c>), matched
    /// case-insensitively. The only machine-checked field: it lets a resolution miss name the peer that owns the server. Blank
    /// entries are dropped, since an empty substring matches every name. No globbing or regex, because a substring answers the
    /// question asked (which region or role does this name belong to?). A peer that declares none is still disclosed everywhere.
    /// </summary>
    [JsonPropertyName("matches")]
    public List<string> Matches { get; set; } = new();
}

/// <summary>
/// Read admission (#5506). A read whose route took 2 seconds or more at its window size is a long read. At most
/// <see cref="MaxHeavyReads"/> run at once, up to 16 more wait up to 45 seconds, and past that a read is refused as busy.
/// Short reads never wait. The limit is per service process: the MCP and web hosts share it, and the WPF viewer, which reads
/// the store directly, is not counted. File-only, read when each host starts.
/// </summary>
public sealed class ReadsConfig
{
    /// <summary>How many long reads run at once (default 4, #7357). 0 turns the limit off.</summary>
    [JsonPropertyName("maxHeavyReads")]
    public int MaxHeavyReads { get; set; } = ReadAdmission.DefaultMaxHeavyReads;
}

/// <summary>
/// The <c>frontDoor</c> block of darling.json (#6840): this process holds no monitoring database and forwards the MCP and
/// web surfaces to the stores in <see cref="Stores"/>.
///
/// <para>File-only and separate from <see cref="PeersConfig"/>, whose text goes verbatim to every MCP client and whose
/// validator refuses secrets, while this block holds every peer's access token. No read surface returns it. Each token is an
/// <c>*EncryptedToken</c> (DPAPI), a plain <c>*Token</c>, or an <c>env:</c>/<c>file:</c> reference, resolved like
/// <see cref="McpTokenEntry.ResolveToken"/>. An edit takes effect on restart.</para>
/// </summary>
public sealed class FrontDoorConfig
{
    /// <summary>Seconds between directory refreshes when <c>refreshSeconds</c> is omitted.</summary>
    public const int DefaultRefreshSeconds = 300;

    /// <summary>The shortest refresh a config may ask for.</summary>
    public const int MinRefreshSeconds = 30;

    /// <summary>The longest refresh a config may ask for.</summary>
    public const int MaxRefreshSeconds = 3600;

    /// <summary>Seconds a fan-out waits for one store when <c>peerTimeoutSeconds</c> is omitted.</summary>
    public const int DefaultPeerTimeoutSeconds = 150;

    /// <summary>The shortest peer timeout a config may ask for.</summary>
    public const int MinPeerTimeoutSeconds = 30;

    /// <summary>The longest peer timeout a config may ask for.</summary>
    public const int MaxPeerTimeoutSeconds = 600;

    /// <summary>Off unless set: an absent block, or <c>"enabled": false</c>, is today's single-store behavior.</summary>
    [JsonPropertyName("enabled")]
    public bool Enabled { get; set; }

    /// <summary>Seconds between reads of each store's server list.</summary>
    [JsonPropertyName("refreshSeconds")]
    public int RefreshSeconds { get; set; } = DefaultRefreshSeconds;

    /// <summary>Seconds one forwarded call to a store may take before the front door gives up on it.</summary>
    [JsonPropertyName("peerTimeoutSeconds")]
    public int PeerTimeoutSeconds { get; set; } = DefaultPeerTimeoutSeconds;

    /// <summary>The directory refresh interval a caller uses: <see cref="RefreshSeconds"/> held between the limits. <c>Validate</c> does
    /// not run in the processes that host the front door's directory and MCP router, so a 0 here would refresh without a pause and a
    /// negative value would stop the host (#6840).</summary>
    internal TimeSpan EffectiveRefreshInterval() =>
        TimeSpan.FromSeconds(Math.Clamp(RefreshSeconds, MinRefreshSeconds, MaxRefreshSeconds));

    /// <summary>The per-call deadline a caller uses: <see cref="PeerTimeoutSeconds"/> held between the limits, for the same reason.</summary>
    internal TimeSpan EffectivePeerTimeout() =>
        TimeSpan.FromSeconds(Math.Clamp(PeerTimeoutSeconds, MinPeerTimeoutSeconds, MaxPeerTimeoutSeconds));

    /// <summary>The Darling stores this front door routes to.</summary>
    [JsonPropertyName("stores")]
    public List<FrontDoorStoreConfig> Stores { get; set; } = new();

    /// <summary>The valid store entries as routing records, in file order. An entry that fails validation is left out, so a
    /// caller that has not validated never sees a half-built store.</summary>
    /* The same name twice (names compare ignoring case) is one store, the first entry: this host does not validate the file, Validate
       refuses the duplicate, and a second entry would otherwise break the peer client's name table at start and make two rows share one
       entry's health and server list. */
    internal IReadOnlyList<FrontDoorStore> ToStores()
        => (Stores ?? new()).Select(s => s?.ToStore()).Where(s => s is not null).Select(s => s!)
            .GroupBy(s => s.Name, StringComparer.OrdinalIgnoreCase).Select(g => g.First()).ToList();

    /// <summary>Notes for the log that are not refusals (D3): a plain-http address to a store that is not on this machine sends
    /// that store's token in clear text. Guidance only, like the MCP listener without TLS. Names the store, never an address.</summary>
    public IReadOnlyList<string> Warnings()
    {
        var warnings = new List<string>();
        foreach (var store in Stores ?? new())
        {
            if (store is null || string.IsNullOrWhiteSpace(store.Name))
            {
                continue;
            }

            foreach (var (setting, url) in new[] { ("mcpUrl", store.McpUrl), ("webUrl", store.WebUrl) })
            {
                if (FrontDoorStoreConfig.TryParseUrl(url, out var uri) && uri.Scheme == Uri.UriSchemeHttp && !uri.IsLoopback)
                {
                    warnings.Add($"frontDoor.stores['{store.Name.Trim()}'].{setting} is plain http to a host that is not this machine, " +
                        "so the store's access token crosses the network in clear text. Use https if the store serves it.");
                }
            }
        }

        return warnings;
    }

    /// <summary>
    /// Validates a front-door block; returns human-readable problems (empty = valid). Nothing is checked when the block is off.
    /// A problem never carries a URL's text or a token.
    /// </summary>
    public static IReadOnlyList<string> Validate(FrontDoorConfig? frontDoor)
    {
        var problems = new List<string>();
        if (frontDoor is null || !frontDoor.Enabled)
        {
            return problems;
        }

        if (frontDoor.RefreshSeconds is < MinRefreshSeconds or > MaxRefreshSeconds)
        {
            problems.Add($"frontDoor.refreshSeconds must be between {MinRefreshSeconds} and {MaxRefreshSeconds} (got {frontDoor.RefreshSeconds}).");
        }

        if (frontDoor.PeerTimeoutSeconds is < MinPeerTimeoutSeconds or > MaxPeerTimeoutSeconds)
        {
            problems.Add($"frontDoor.peerTimeoutSeconds must be between {MinPeerTimeoutSeconds} and {MaxPeerTimeoutSeconds} (got {frontDoor.PeerTimeoutSeconds}).");
        }

        if (frontDoor.Stores is not { Count: > 0 })
        {
            problems.Add("frontDoor.stores needs at least one store when frontDoor.enabled is true.");
            return problems;
        }

        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i < frontDoor.Stores.Count; i++)
        {
            var store = frontDoor.Stores[i];
            if (store is null)
            {
                problems.Add($"frontDoor.stores[{i}] is empty.");
                continue;
            }

            /* The index names the entry, never the name: a name that fails the credential check can BE the offending text. */
            var label = $"frontDoor.stores[{i}]";
            var name = store.Name?.Trim() ?? "";
            if (!FrontDoorStoreConfig.NamePattern.IsMatch(name))
            {
                problems.Add($"{label}: name is required, 1 to 64 characters of A-Z, a-z, 0-9, '.', '_' and '-'. It goes into a request header and a page address.");
            }
            else if (PeersConfig.FindCredentialShapedToken(name) is not null)
            {
                problems.Add($"{label}: name looks like it carries a credential. A store name is shown on every page and sent in a header, so name the store, not how to reach it.");
            }
            else if (!seen.Add(name))
            {
                problems.Add($"{label}: name is used by another store (names are compared ignoring case).");
            }

            if (string.IsNullOrWhiteSpace(store.McpUrl))
            {
                problems.Add($"{label}: mcpUrl is required.");
            }
            else if (FrontDoorStoreConfig.UrlProblem(store.McpUrl) is { } mcpProblem)
            {
                problems.Add($"{label}: mcpUrl {mcpProblem}");
            }

            if (!string.IsNullOrWhiteSpace(store.WebUrl) && FrontDoorStoreConfig.UrlProblem(store.WebUrl) is { } webProblem)
            {
                problems.Add($"{label}: webUrl {webProblem}");
            }

            if (string.IsNullOrWhiteSpace(store.McpEncryptedToken) && string.IsNullOrWhiteSpace(store.McpToken))
            {
                problems.Add($"{label}: an MCP token is required (mcpEncryptedToken, or mcpToken as text or an env:/file: reference).");
            }

            /* A store with a web address and no web token would answer 502 on every web request at run time. */
            if (!string.IsNullOrWhiteSpace(store.WebUrl)
                && string.IsNullOrWhiteSpace(store.WebEncryptedToken) && string.IsNullOrWhiteSpace(store.WebToken))
            {
                problems.Add($"{label}: a web token is required when webUrl is set (webEncryptedToken, or webToken as text or an env:/file: reference).");
            }

            if (!string.IsNullOrWhiteSpace(store.CertificateSha256) && FrontDoorStoreConfig.NormalizePin(store.CertificateSha256) is null)
            {
                problems.Add($"{label}: certificateSha256 must be the certificate's SHA-256 thumbprint, 64 hex characters (colons and spaces allowed).");
            }
        }

        return problems;
    }
}

/// <summary>One store a front door routes to: a name, the address of its MCP endpoint and (optionally) its web dashboard, the
/// access tokens, and an optional certificate pin. See <see cref="FrontDoorConfig"/>.</summary>
public sealed class FrontDoorStoreConfig
{
    internal static readonly System.Text.RegularExpressions.Regex NamePattern =
        new("^[A-Za-z0-9._-]{1,64}$", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    /// <summary>The store's name: 1 to 64 of <c>A-Za-z0-9._-</c>. It is the <c>X-Darling-Store</c> header value and the page address's store.</summary>
    [JsonPropertyName("name")]
    public string? Name { get; set; }

    /// <summary>The store's MCP endpoint, an absolute http or https URL with no query. Required.</summary>
    [JsonPropertyName("mcpUrl")]
    public string? McpUrl { get; set; }

    /// <summary>The store's operator-role MCP token, DPAPI-encrypted. Preferred over <see cref="McpToken"/>.</summary>
    [JsonPropertyName("mcpEncryptedToken")]
    public string? McpEncryptedToken { get; set; }

    /// <summary>The store's operator-role MCP token as text, or an <c>env:</c>/<c>file:</c> reference.</summary>
    [JsonPropertyName("mcpToken")]
    public string? McpToken { get; set; }

    /// <summary>The store's agent-role MCP token, DPAPI-encrypted. Preferred over <see cref="McpAgentToken"/>.</summary>
    [JsonPropertyName("mcpEncryptedAgentToken")]
    public string? McpEncryptedAgentToken { get; set; }

    /// <summary>The store's agent-role MCP token as text, or an <c>env:</c>/<c>file:</c> reference.</summary>
    [JsonPropertyName("mcpAgentToken")]
    public string? McpAgentToken { get; set; }

    /// <summary>The store's web dashboard, an absolute http or https URL with no query. Optional: a store without it has no web pages through the front door.</summary>
    [JsonPropertyName("webUrl")]
    public string? WebUrl { get; set; }

    /// <summary>The token the front door signs in to the store's web dashboard with, DPAPI-encrypted. Preferred over <see cref="WebToken"/>.</summary>
    [JsonPropertyName("webEncryptedToken")]
    public string? WebEncryptedToken { get; set; }

    /// <summary>The web sign-in token as text, or an <c>env:</c>/<c>file:</c> reference.</summary>
    [JsonPropertyName("webToken")]
    public string? WebToken { get; set; }

    /// <summary>The SHA-256 of the store's certificate (64 hex characters). When set, only that certificate is accepted and the
    /// chain is not consulted, which is how a store with a self-signed certificate is reached. Absent: the system's trust decides.</summary>
    [JsonPropertyName("certificateSha256")]
    public string? CertificateSha256 { get; set; }

    internal static bool TryParseUrl(string? text, out Uri uri)
    {
        if (!string.IsNullOrWhiteSpace(text)
            && Uri.TryCreate(text.Trim(), UriKind.Absolute, out var parsed)
            && (parsed.Scheme == Uri.UriSchemeHttp || parsed.Scheme == Uri.UriSchemeHttps))
        {
            uri = parsed;
            return true;
        }

        uri = null!;
        return false;
    }

    /// <summary>What is wrong with a store address, as the tail of a sentence, or null when it is usable. Never echoes the address.</summary>
    internal static string? UrlProblem(string text)
    {
        if (!TryParseUrl(text, out var uri))
        {
            return "must be an absolute http or https URL.";
        }

        if (uri.Query.Length > 0)
        {
            return "must not have a query string.";
        }

        if (uri.UserInfo.Length > 0)
        {
            return "must not carry a user name or password.";
        }

        return null;
    }

    /// <summary>A pin as 64 upper-case hex characters (colons and spaces dropped), or null when it is not one.</summary>
    internal static string? NormalizePin(string? pin)
    {
        var hex = new string((pin ?? "").Where(c => c != ':' && !char.IsWhiteSpace(c)).ToArray());
        return hex.Length == 64 && hex.All(Uri.IsHexDigit) ? hex.ToUpperInvariant() : null;
    }

    /// <summary>The routing record for this entry, or null when it is not usable (no valid name or MCP address, or a pin that is not 64 hex characters).</summary>
    internal FrontDoorStore? ToStore()
    {
        var name = Name?.Trim() ?? "";
        if (!NamePattern.IsMatch(name) || !TryParseUrl(McpUrl, out var mcp))
        {
            return null;
        }

        /* A pin that is set and is not a pin is not "no pin": dropping it would reach the store under the system's chain
           trust, which is what the pin was written to exclude, and only the worker validates this file. */
        var pin = NormalizePin(CertificateSha256);
        if (!string.IsNullOrWhiteSpace(CertificateSha256) && pin is null)
        {
            return null;
        }

        var web = TryParseUrl(WebUrl, out var webUri) ? webUri : null;
        return new FrontDoorStore(name, mcp, web, pin);
    }

    /// <summary>The MCP token for the role, preferring the encrypted form; null when none is set. Throws when an encrypted token
    /// cannot be read or a reference cannot be resolved.</summary>
    internal string? ResolveMcpToken(bool agentRole)
        => agentRole
            ? ResolveSecret(McpEncryptedAgentToken, McpAgentToken, "mcpEncryptedAgentToken", "mcpAgentToken")
            : ResolveSecret(McpEncryptedToken, McpToken, "mcpEncryptedToken", "mcpToken");

    /// <summary>The web sign-in token, preferring the encrypted form; null when none is set.</summary>
    internal string? ResolveWebToken()
        => ResolveSecret(WebEncryptedToken, WebToken, "webEncryptedToken", "webToken");

    /* The same resolution as McpTokenEntry.ResolveToken, with this entry's own setting in each error. */
    private string? ResolveSecret(string? encrypted, string? plain, string encryptedKey, string plainKey)
    {
        var setting = $"frontDoor.stores[{Name}]";
        if (!string.IsNullOrWhiteSpace(encrypted))
        {
            if (!OperatingSystem.IsWindows())
            {
                throw new PlatformNotSupportedException(
                    $"{setting}.{encryptedKey} requires Windows (DPAPI); use the plaintext \"{plainKey}\" on other platforms.");
            }

            return DarlingSecrets.Unprotect(encrypted);
        }

        return string.IsNullOrWhiteSpace(plain) ? null : DarlingSecretSource.Resolve(plain, $"{setting}.{plainKey}");
    }
}
