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
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The bundled-Postgres bootstrap, the zero-admin default (<c>postgres.managed = true</c>). <see cref="EnsureRunningAsync"/> unpacks the
/// runtime, runs initdb on first run, starts the server (pg_ctl), creates the <c>darling</c> database and returns the connection string.
/// <see cref="StopIfStartedByThisProcessAsync"/> never stops a server this process did not start.
///
/// <para>Auth is scram-sha-256 with a generated password, never trust (trust gives superuser to any local loopback client). The credential
/// lives in a DPAPI-LocalMachine file (<c>pg-credential.dpapi</c>) so the Viewer on the same machine can derive the connection string.</para>
///
/// <para>The store binds <c>127.0.0.1</c>, forced every start through the <c>-o</c> override so <c>ALTER SYSTEM</c> cannot change it. A
/// <c>postgres.network</c> block (darling-network-endpoints) adds the bind IP, cert, <c>hostssl</c> pg_hba block and firewall rule. Invalid
/// config degrades to loopback with LogCritical, never ssl=off while exposed.</para>
///
/// <para>The conf append is marker-guarded and re-checked every start, so a crash between initdb and the append heals.</para>
///
/// <para>Managed mode is Windows-only (DPAPI, ACLs). The platform annotation sits on the lifecycle members because a member cannot widen a
/// type-level annotation.</para>
/// </summary>
public sealed partial class DarlingManagedPostgres
{
    /// <summary>The cluster's bootstrap superuser AND the store's database name — the managed twin of the sample's unmanaged string.</summary>
    public const string UserName = "darling";

    public const string DatabaseName = "darling";

    /// <summary>DPAPI-LocalMachine blob holding the generated password, beside (not inside) the data directory.</summary>
    public const string CredentialFileName = "pg-credential.dpapi";

    /// <summary>
    /// DPAPI-LocalMachine blobs for the least-privilege logins (<see cref="DarlingManagedRoles"/>): <c>admin</c> reads both schemas and
    /// writes <c>config</c> (the Viewer's default identity), <c>viewer</c> reads only. A deleted file regenerates and the superuser re-asserts the password.
    /// </summary>
    public const string AdminCredentialFileName = "pg-admin-credential.dpapi";

    public const string ViewerCredentialFileName = "pg-viewer-credential.dpapi";

    /// <summary>
    /// DPAPI-LocalMachine blob for the <c>web</c> login, the web dashboard host's store identity for the writes its pages make, which the
    /// read-only <c>viewer</c> login does not hold. Only the in-service web host reads it, so like the mcp credential it is hardened non-interactive.
    /// </summary>
    public const string WebCredentialFileName = "pg-web-credential.dpapi";

    /// <summary>
    /// DPAPI-LocalMachine blob for the <c>mcp</c> login (darling-network-endpoints). Hardened non-interactive
    /// (<see cref="DarlingFileSecurity.HardenFile"/> with <c>allowInteractiveRead: false</c>) because only the in-service MCP host reads it.
    /// </summary>
    public const string McpCredentialFileName = "pg-mcp-credential.dpapi";

    /// <summary>The least-privilege login role names provisioned into the managed cluster (V8 hardening;
    /// <c>mcp</c> added for the network endpoints, D3-role).</summary>
    public const string AdminRoleName = "admin";

    public const string ViewerRoleName = "viewer";

    public const string WebRoleName = "web";

    public const string McpRoleName = "mcp";

    /// <summary>
    /// The <c>ApplicationName</c> of the web dashboard's and MCP server's store connections (#4442), so <c>pg_stat_activity</c> shows which
    /// surface opened a backend. A bring-your-own store's role names are the operator's choice, so the role name cannot tell.
    /// </summary>
    public const string WebApplicationName = "PerformanceMonitorDarling-Web";

    public const string McpApplicationName = "PerformanceMonitorDarling-Mcp";

    /// <summary>#6600: the <c>ApplicationName</c> of the web dashboard's second, small pool, which signs in as the managed <c>admin</c> role for the
    /// Admin writes. Its own name tells it apart from the read pool's <see cref="WebApplicationName"/> in the store's <c>pg_stat_activity</c>.</summary>
    public const string WebAdminApplicationName = "PerformanceMonitorDarling-WebAdmin";

    /// <summary>#6600: the most connections the web dashboard's admin pool opens. The pool serves only a signed-in admin's writes and their
    /// access checks, so a handful is enough, and every pooled connection is a postgres.exe process.</summary>
    internal const int WebAdminMaxPoolSize = 4;

    /// <summary>#7223: the pool bound every managed role connection string takes unless its caller names a smaller one (the web admin pool's
    /// <see cref="WebAdminMaxPoolSize"/>). One definition, so a change here moves the owner string and all five stored-credential builders (#1559, #2819).</summary>
    internal const int DefaultMaxPoolSize = 24;

    /// <summary>
    /// The <c>ApplicationName</c> of the service's own collection-loop store connection (#4479), applied through
    /// <see cref="Storage.DarlingStoreConnection.WithApplicationName"/> when the connection string carries none.
    /// </summary>
    public const string ServiceApplicationName = PerformanceMonitor.Darling.Storage.StoreSessionNames.ServicePrefix;

    /// <summary>The CLI verbs' store connections (#4479) — <c>darling.exe --add-server</c> and friends,
    /// each a one-shot process distinct from the running service.</summary>
    public const string CliApplicationName = "PerformanceMonitorDarling-Cli";

    /// <summary>The managed-runtime bootstrap/upgrade's own store connections (#4479) — the migration
    /// snapshot read, the TimescaleDB bridge/update, and the pg_upgrade identity read, all of which open a
    /// connection before the collection loop's own data source exists.</summary>
    public const string UpgradeApplicationName = "PerformanceMonitorDarling-Upgrade";

    /// <summary>
    /// The search path the managed connection strings carry, so pooled connections resolve bare table names to collect/config. Pinned
    /// to <c>PgSchemaGenerator.SearchPath</c> by a test.
    /// </summary>
    public const string SearchPath = DarlingStoreConnection.StoreSearchPath;

    /// <summary>The server log pg_ctl appends to, beside (not inside) the data directory.</summary>
    public const string ServerLogFileName = "pg.log";

    /// <summary>Marker line guarding the idempotent postgresql.conf append.</summary>
    public const string ConfMarker = "# Managed by PerformanceMonitor Darling -- do not remove this block";

    /// <summary>
    /// Marker for the v2 worker-sizing conf block. A separate versioned block so clusters initialized before it self-heal on the next start:
    /// <see cref="EnsureConfAppended"/> checks each marker independently and never rewrites a block in place.
    /// </summary>
    public const string ConfMarkerV2 = "# Managed by PerformanceMonitor Darling (v2 worker sizing) -- do not remove this block";

    /// <summary>
    /// Marker for the v3 memory-sizing conf block (derived from host RAM). Separate from v2 for the same reason: an existing cluster gains it
    /// on its next service-owned start, never by an in-place rewrite.
    /// </summary>
    public const string ConfMarkerV3 = "# Managed by PerformanceMonitor Darling (v3 memory sizing) -- do not remove this block";

    /// <summary>
    /// Marker for the v4 write-throughput block. The default <c>max_connections</c> and <c>max_wal_size</c> forced back-to-back checkpoints
    /// and backend spawn failures (Windows error 487) during a fleet's first-bootstrap write burst.
    /// </summary>
    public const string ConfMarkerV4 = "# Managed by PerformanceMonitor Darling (v4 write throughput) -- do not remove this block";

    /// <summary>
    /// Marker for the v5 co-located-sizing override (#1559). postgresql.conf takes the last occurrence of a setting, so appending
    /// supersedes v3's old shared_buffers rule without rewriting v3.
    /// </summary>
    public const string ConfMarkerV5 = "# Managed by PerformanceMonitor Darling (v5 co-located sizing) -- do not remove this block";

    /// <summary>
    /// Marker for the v6 log-rotation block (#1652): pg_ctl's single <c>pg.log</c> grew unbounded on the data volume.
    /// <c>logging_collector</c> is restart-only, so it applies on the start right after the append, which runs before pg_ctl start.
    /// </summary>
    public const string ConfMarkerV6 = "# Managed by PerformanceMonitor Darling (v6 log rotation) -- do not remove this block";

    /// <summary>
    /// Marker for the v7 compression-memory override (#1777): restates only <c>maintenance_work_mem</c> so stores whose v3 block used the old
    /// rule adopt the raised floor (last occurrence wins).
    /// </summary>
    public const string ConfMarkerV7 = "# Managed by PerformanceMonitor Darling (v7 compression memory) -- do not remove this block";

    /// <summary>
    /// Marker for the v8 hardware-sizing block (#2845), keyed on <see cref="ConfHardwareFingerprintPrefix"/>, a line recording the inputs
    /// the settings were derived under, so a resized host re-derives. Its worker pair raises v2's floor with RAM and wins by coming later.
    /// </summary>
    public const string ConfMarkerV8 = "# Managed by PerformanceMonitor Darling (v8 hardware sizing) -- do not remove this block";

    /// <summary>
    /// Pins the session zone to UTC: initdb takes <c>timezone</c> from the host OS, so a naive UTC column compared with <c>now()</c> is
    /// hours off on a non-UTC host. Does not replace bound parameters (<c>StoreSqlClockDisciplineTests</c>). Managed stores only.
    /// </summary>
    public const string ConfMarkerV9 = "# Managed by PerformanceMonitor Darling (v9 session time zone) -- do not remove this block";

    /// <summary>
    /// Marker for the v10 message-locale block (#3053): pins <c>lc_messages</c> so severity labels stay untranslated
    /// (<c>FEHLER:</c> for <c>ERROR:</c>), which <see cref="StoreLogClassifier"/> anchors on. Adopted or restored data directories need it
    /// even though <see cref="InitializeClusterAsync"/> passes <c>--locale=C</c>.
    ///
    /// <para><c>postgresql.auto.conf</c> wins, and the pin is not forced through <c>-o</c> (diagnostic fidelity, not a security boundary).
    /// SIGHUP-context: the adopted-listener path in <see cref="EnsureRunningAsync"/> waits for the next service-owned start.</para>
    /// </summary>
    public const string ConfMarkerV10 = "# Managed by PerformanceMonitor Darling (v10 message locale) -- do not remove this block";

    /// <summary>
    /// Marker for the v11 job-execution-logging block (#3175): pins <c>timescaledb.enable_job_execution_logging</c> on so
    /// <c>timescaledb_information.job_history</c> records each run. It has its own marker because <see cref="EnsureConfAppended"/> skips a
    /// block whose marker it finds, and the setting first shipped in the v1 block (#1681). The v1 block stays frozen
    /// (<c>ConfV1Block_ContentIsFrozen_ANewSettingNeedsItsOwnMarker</c>) because re-appending it would replace the list-valued
    /// <c>shared_preload_libraries</c>, re-assert loopback and override a hand-edited <c>port</c>.
    ///
    /// <para>SIGHUP-context. On the adopted-listener path in <see cref="EnsureRunningAsync"/> the heal waits for the next service-owned start
    /// (no reload is issued, since signalling a server this service did not start is like stopping one). <c>postgresql.auto.conf</c> still
    /// wins, so the read-side check reports the effective value and source.</para>
    /// </summary>
    public const string ConfMarkerV11 = "# Managed by PerformanceMonitor Darling (v11 job execution logging) -- do not remove this block";

    /// <summary>
    /// Marker for the v12 WAL-sizing block (#3802): derives <c>max_wal_size</c> and <c>min_wal_size</c> from the free space on the data
    /// volume, re-derived on service-owned starts when the <see cref="ConfWalSizingStampPrefix"/> line differs. It supersedes v4's fixed
    /// <c>max_wal_size</c> (<see cref="BuildWriteThroughputConfAppend"/>) by last occurrence (#3745).
    ///
    /// <para><c>max_wal_size = clamp(free / 8, 1 GB, 16 GB)</c> floored to the ladder 1, 2, 4, 8, 16 GB, and
    /// <c>min_wal_size = max(80 MB, max_wal_size / 4)</c>. The 16 GB ceiling is the maintainer's figure from #3802. Below 32 GB free the
    /// result lands under v4's 4 GB on purpose. The ladder, not the raw quotient, because free disk moves by gigabytes between starts and
    /// would append on nearly every start. <see cref="ConfHasCurrentWalSizingStamp"/> compares the last stamp in the file.</para>
    ///
    /// <para><c>checkpoint_completion_target</c> is pinned at 0.9 only where the default is not already 0.9 (changed in PostgreSQL 14). An
    /// unreadable <c>PG_VERSION</c> counts as pre-14.</para>
    ///
    /// <para><c>postgresql.auto.conf</c> still wins (<see cref="LogWalSizingAutoConfOverrides"/> warns per key). An unreadable data volume
    /// changes nothing. SIGHUP-context, so the adopted-listener path in <see cref="EnsureRunningAsync"/> waits for the next start.</para>
    /// </summary>
    public const string ConfMarkerV12 = "# Managed by PerformanceMonitor Darling (v12 wal sizing) -- do not remove this block";

    /// <summary>
    /// The v13 marker (#3899): preloads <c>pg_stat_statements</c> so the store keeps per-statement timings.
    /// <see cref="StoreStatementStats"/> creates the extension and reader function on each start once the preload is live.
    ///
    /// <para>A merge, never a literal: <c>shared_preload_libraries</c> is list-valued and the last occurrence replaces the list, so the
    /// block restates the effective list plus <see cref="StatementStatisticsLibrary"/> (<see cref="MergePreloadLibraries"/>).</para>
    ///
    /// <para><c>track_utility = off</c> is a security setting: pg_stat_statements keeps utility text with literals, so an
    /// <c>ALTER ROLE ... PASSWORD '...'</c> would be kept verbatim (#3910).</para>
    ///
    /// <para>Postmaster-context, so the adopted-listener path in <see cref="EnsureRunningAsync"/> waits for the next service-owned start.
    /// An <c>ALTER SYSTEM</c> override or later assignment wins and is logged, never edited
    /// (<see cref="LogStatementStatisticsPreloadCoverage"/>).</para>
    /// </summary>
    public const string ConfMarkerV13 = "# Managed by PerformanceMonitor Darling (v13 statement statistics) -- do not remove this block";

    /// <summary>
    /// The v14 marker (#3909): a <c>maintenance_work_mem</c> line PostgreSQL 17 accepts, for a data directory still on 17 whose effective
    /// value exceeds 17's Windows limit of 2097151 kB (18 accepts the 2048 MB the v3/v7/v8 blocks derived, 17 refuses it at startup).
    /// Keyed on the value, not the marker, because <see cref="HealLegacyMaintenanceWorkMem"/> must run before anything can start the
    /// cluster. It carries no fingerprint or stamp line, so the v8 and v12 checks never see it.
    /// </summary>
    public const string ConfMarkerV14 = "# Managed by PerformanceMonitor Darling (v14 PostgreSQL 17 maintenance_work_mem limit) -- do not remove this block";

    /// <summary>
    /// The v15 marker (#4246): <c>wal_compression = lz4</c> only. <c>FPI_FOR_HINT</c> full-page images were most of the WAL bytes (data
    /// checksums force an image on a page's first hint-bit change). lz4 costs less CPU than zstd for this volume and ships in the bundled
    /// runtime (<c>default_toast_compression = lz4</c>, v1).
    ///
    /// <para>The checkpoint interval ships separately as <see cref="ConfMarkerV16"/>: a longer <c>checkpoint_timeout</c> lengthens each
    /// sync phase, which risks <see cref="DarlingSelfAlertEvaluator.CheckpointSyncBarMs"/> (#4037, #3892, #9549). <c>max_wal_size</c> stays
    /// with <see cref="ConfMarkerV12"/>. A changed value needs a new marker, since this block heals by its marker's absence.</para>
    /// </summary>
    public const string ConfMarkerV15 = "# Managed by PerformanceMonitor Darling (v15 WAL compression) -- do not remove this block";

    /// <summary>
    /// The v16 marker (#4246): <c>checkpoint_timeout = 15min</c> only, up from the 5-minute default.
    ///
    /// <para>A longer interval puts more files into each sync phase. <see cref="DarlingSelfAlertEvaluator.CheckpointSyncBarMs"/> (#4037)
    /// is the read deadline that long sync phases killed (#3892). A store that regresses past it needs a shorter interval, not a self-alert
    /// override. A changed value needs a new marker, since this block heals by its marker's absence.</para>
    /// </summary>
    public const string ConfMarkerV16 = "# Managed by PerformanceMonitor Darling (v16 checkpoint interval) -- do not remove this block";

    /// <summary>
    /// The v17 marker: <c>log_line_prefix = '%m [%p] %a '</c>, adding <c>application_name</c> (#4486) so the store's log says which
    /// connection wrote each line. <c>postgresql.auto.conf</c> wins where this prefix is set through <c>ALTER SYSTEM</c>.
    ///
    /// <para><c>application_name</c> is client-set free text, empty or containing spaces, brackets, colons or text that looks like a log
    /// field (<c>LOG:</c>). Every reader of the store log (<see cref="StoreLogClassifier"/>, the start-up log tail, <c>get_store_log</c>,
    /// <c>PgLogEntryAssembler</c>, <c>PgPlanCaptureCollector</c>) must accept a name between the pid and the severity, including the empty
    /// one (<c>'%m [%p]  LOG:'</c>). A changed value needs a new marker, since this block heals by its marker's absence.</para>
    /// </summary>
    public const string ConfMarkerV17 = "# Managed by PerformanceMonitor Darling (v17 log line prefix) -- do not remove this block";

    /// <summary>
    /// The v18 marker (part of #5097): loads <c>auto_explain</c> so a store statement over ten seconds leaves its plan in the store's own log,
    /// which the log-sweep keeps in redacted form.
    ///
    /// <para>A merge, never a literal (the v13 rule): the block restates the effective <c>shared_preload_libraries</c> plus
    /// <see cref="StatementStatisticsLibrary"/> and <see cref="AutoExplainLibrary"/>, <c>auto_explain</c> last
    /// (<see cref="MergePreloadLibraryNames(string?, string[])"/>).</para>
    ///
    /// <para>Non-obvious settings:
    /// <list type="bullet">
    /// <item><description><c>log_analyze = off</c>: on, instrumentation runs on every statement (31% throughput loss at threshold 0).
    /// <c>log_timing</c> and <c>log_buffers</c> need it, so they are not set.</description></item>
    /// <item><description><c>log_format = json</c>: the one form the store-log reader parses and redacts.</description></item>
    /// <item><description><c>log_verbose = on</c>: prints the query identifier while <c>compute_query_id</c> is active, joining a plan to its
    /// pg_stat_statements row.</description></item>
    /// <item><description><c>log_parameter_max_length = 0</c>: load-bearing. The default, -1, writes every bind value into the plan.
    /// </description></item>
    /// </list></para>
    ///
    /// <para>Postmaster-context: the adopted-listener case waits for the next service-owned start, as for v13. A missing
    /// <c>lib\auto_explain.dll</c> stops the store at its next start, and the pre-start <c>postgres -C</c> validation returns before preload
    /// libraries load, so it cannot catch it. The guard is the packaging check in <c>Darling/tools/fetch-pg-runtime.ps1</c>
    /// (<c>pg_stat_statements</c> has the same dependency).</para>
    /// </summary>
    public const string ConfMarkerV18 = "# Managed by PerformanceMonitor Darling (v18 slow-statement plans) -- do not remove this block";

    /// <summary>
    /// Every marker this class appends to postgresql.conf, in append order (#4214). Generic scans walk this list so a second
    /// setting-to-marker list cannot drift. v1 is included though it sets none of the checked settings, so a scan never lands in its span.
    /// </summary>
    internal static readonly string[] AllManagedConfMarkers =
    [
        ConfMarker, ConfMarkerV2, ConfMarkerV3, ConfMarkerV4, ConfMarkerV5, ConfMarkerV6, ConfMarkerV7,
        ConfMarkerV8, ConfMarkerV9, ConfMarkerV10, ConfMarkerV11, ConfMarkerV12, ConfMarkerV13, ConfMarkerV14,
        ConfMarkerV15, ConfMarkerV16, ConfMarkerV17, ConfMarkerV18,
    ];

    /// <summary>
    /// Prefix of the v8 fingerprint line, the record of what the sizing beneath it was derived from. <see cref="ConfHasCurrentHardwareFingerprint"/>
    /// compares the last occurrence, not any, so a resize back to an earlier size re-derives instead of finding the stale earlier fingerprint.
    /// </summary>
    public const string ConfHardwareFingerprintPrefix = "# darling-hardware-fingerprint: ";

    /// <summary>
    /// Prefix of the v12 stamp line (#3802): the <c>max_wal_size</c> rung, the <c>min_wal_size</c> that follows, and the PostgreSQL major,
    /// compared against the last occurrence (<see cref="ConfHasCurrentWalSizingStamp"/>). Neither this nor
    /// <see cref="ConfHardwareFingerprintPrefix"/> is a substring of the other (a pin holds it), or the v8 check would read the v12 line.
    /// It records outputs where v8 records inputs, because the raw free-disk figure moves on every start and the rung does not.
    /// </summary>
    public const string ConfWalSizingStampPrefix = "# darling-wal-sizing: ";

    /// <summary>
    /// Markers delimiting the managed network access block in pg_hba.conf (darling-network-endpoints, D5). <see cref="ReconcilePgHba"/>
    /// replaces only the lines between them, leaving the operator's entries and initdb's loopback defaults alone.
    /// </summary>
    public const string PgHbaBeginMarker = "# BEGIN PerformanceMonitor Darling network access -- managed block, do not edit";

    public const string PgHbaEndMarker = "# END PerformanceMonitor Darling network access";

    /// <summary>The self-signed store TLS cert + key (PEM), generated beside the data directory for
    /// verify-full when exposed (darling-network-endpoints, D6). Delete both to rotate.</summary>
    public const string ServerCertFileName = "server.crt";

    public const string ServerKeyFileName = "server.key";

    /// <summary>~10-year self-signed validity (D6): a home-lab cert the operator pins; delete-to-rotate.</summary>
    private const int ServerCertValidityYears = 10;

    private const string PasswordAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    private const int PasswordLength = 32;

    /* Process budgets. pg_ctl start/stop get -w -t 60 of their own, so the outer budget only
       has to outlive them; initdb on a cold disk can take tens of seconds. */
    private static readonly TimeSpan s_initDbTimeout = TimeSpan.FromSeconds(180);

    /* #2185: `--version` prints one line and exits, so this bounds a diagnostic probe, not real work. Short
       on purpose — it runs while a startup failure is already being reported. */
    private static readonly TimeSpan s_versionProbeTimeout = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan s_pgCtlTimeout = TimeSpan.FromSeconds(90);

    /// <summary>#11703: the longest the stop of the store waits for pg_ctl, which the Windows service's shutdown timeout has to cover.</summary>
    internal static TimeSpan StopTimeout => s_pgCtlTimeout;

    private static readonly TimeSpan s_statusTimeout = TimeSpan.FromSeconds(30);

    /* #4215: `postgres -C <key> -D <data>` parses every configuration file and exits — the same shape of
       probe as s_versionProbeTimeout, so it gets the same short budget. */
    private static readonly TimeSpan s_confValidateTimeout = TimeSpan.FromSeconds(15);

    private const int PgCtlWaitSeconds = 60;

    private readonly PostgresConfig _config;

    private readonly ILogger _logger;

    private readonly string _runtimeRoot;

    private readonly string _runtimeZipPath;

    private readonly string _dataDirectory;

    private readonly string _credentialPath;

    private readonly string _serverLogPath;

    private readonly DarlingStoreUpgrade _storeUpgrade;

    private bool _startedByThisProcess;

    /// <summary>#12009: this service found a postmaster already running that it recorded starting in an earlier run, whose
    /// starting process is gone, so it stops it at shutdown. Separate from <see cref="_startedByThisProcess"/>, which other code
    /// reads as "the listen and ssl options of this start applied to the running server", and that is not true of an
    /// adopted one.</summary>
    private bool _stopsAdoptedServer;

    /// <summary>Test-only seam (#12009): the process recorded as the one that started the server, in place of this process.
    /// A live test sets a process that has exited, which is what a service process that died leaves in the record.</summary>
    internal DarlingPostmasterOwnership.ProcessIdentity? TestOnlyStarterIdentity { get; set; }

    /// <summary>Test-only seam (#11691): how often a start that outlasted pg_ctl's wait looks at the postmaster it left
    /// running. Two seconds in production.</summary>
    internal TimeSpan TestOnlyRecoveryPollInterval { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>Test-only seam (#11691): how often that wait logs its progress. One minute in production.</summary>
    internal TimeSpan TestOnlyRecoveryLogInterval { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>What the runtime probe did with the shipped zip this start (#1706) — non-null only when a
    /// newer runtime was extracted, and its PreviousBinDirectory is pg_upgrade's --old-bindir.</summary>
    private DarlingStoreUpgrade.RuntimeAdvance? _runtimeAdvance;

    /// <summary>Whether this instance has run the retained-copy sweep. A service start is one instance, and the
    /// worker re-enters <see cref="EnsureRunningAsync"/> on the same instance when a retryable failure sends it
    /// round again, so the sweep runs once per instance or a retried start would count as two of the starts a
    /// rollback copy is kept for.</summary>
    private bool _retainedSweepDone;

    /// <summary>Whether the last <see cref="TryHardenDirectory"/> wrote the folder's ACL (true) or found it already hardened.</summary>
    private bool _storeFolderLockWrote;

    /// <summary>The bundled runtime's identity, read once the runtime is settled and used by the post-start
    /// verification and the same-major TimescaleDB update.</summary>
    private int _bundledMajor;

    private string? _bundledTimescaleVersion;

    [SupportedOSPlatform("windows")]
    public DarlingManagedPostgres(PostgresConfig config, ILogger logger, string? runtimeRootOverride = null)
    {
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _runtimeRoot = runtimeRootOverride ?? Path.Combine(AppContext.BaseDirectory, "pg-runtime");
        /* The zip is always the runtime root's SIBLING — that is the shipped layout (both beside the
           service binary), and deriving it from the override rather than hardcoding AppContext keeps an
           overridden runtime a complete, self-consistent deployment. The store-upgrade path (#1706) needs
           exactly that: a staged runtime plus the zip that supersedes it. */
        _runtimeZipPath = runtimeRootOverride is null
            ? Path.Combine(AppContext.BaseDirectory, "pg-runtime.zip")
            : Path.Combine(
                Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(runtimeRootOverride)))
                    ?? AppContext.BaseDirectory,
                "pg-runtime.zip");
        _dataDirectory = ResolveDataDirectory(config);
        _credentialPath = CredentialPathFor(_dataDirectory);
        _serverLogPath = Path.Combine(ParentOf(_dataDirectory), ServerLogFileName);
        _storeUpgrade = new DarlingStoreUpgrade(_logger);
    }

    /// <summary>True when THIS process started the server — the only case shutdown may stop it.</summary>
    public bool StartedByThisProcess => _startedByThisProcess;

    /// <summary>True when the server was already running and this service took over its stop (#12009): it recorded starting that
    /// postmaster in an earlier run and the process that started it is gone. Shutdown then stops it too.</summary>
    public bool OwnsAdoptedServer => _stopsAdoptedServer;

    /// <summary>
    /// #12009: the one decision of whether a postmaster found already running is this service's own to stop, from the record and
    /// the processes now running, logged in one line. Never throws: any failure to read a fact is "not provably ours".
    /// </summary>
    [SupportedOSPlatform("windows")]
    private void ResolveAdoptedOwnership()
    {
        var verdict = DarlingPostmasterOwnership.Verdict.UnreadableRecord;
        var recordPath = DarlingPostmasterOwnership.RecordPathFor(_dataDirectory);
        try
        {
            var record = DarlingPostmasterOwnership.ReadRecord(recordPath);
            var livePid = DarlingStoreUpgrade.FindLivePostmaster(_dataDirectory);
            var live = livePid is null ? DarlingPostmasterOwnership.ProcessProbe.Absent : DarlingPostmasterOwnership.Probe(livePid.Value);
            var starter = record.Kind == DarlingPostmasterOwnership.RecordKind.Present
                ? DarlingPostmasterOwnership.Probe(record.Owner.ProcessId)
                : DarlingPostmasterOwnership.ProcessProbe.Absent;
            verdict = DarlingPostmasterOwnership.Decide(record, livePid, live, starter);

            if (verdict == DarlingPostmasterOwnership.Verdict.Owned)
            {
                _stopsAdoptedServer = true;

                /* This process is now the one that started it as far as the next start can tell. Left naming the dead process,
                   a second service process beside this one would find the same record, see its starter gone and stop the
                   server under this one. */
                DarlingPostmasterOwnership.WriteRecord(
                    recordPath, record.Postmaster, TestOnlyStarterIdentity ?? DarlingPostmasterOwnership.CurrentProcess());
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidOperationException or System.ComponentModel.Win32Exception)
        {
            if (!_stopsAdoptedServer)
            {
                verdict = DarlingPostmasterOwnership.Verdict.UnreadableRecord;
            }

            _logger.LogWarning("The postmaster owner record could not be read or updated: {Message}", ex.Message);
        }

        _logger.LogInformation("{Decision}", DarlingPostmasterOwnership.Describe(verdict, _dataDirectory));
    }

    /// <summary>
    /// #12009: records the postmaster this process just started (or is waiting on) and this process as its starter, so a later start can tell that
    /// postmaster from an unrelated one and take over its stop if this process dies. A failure is a warning: the server runs either way.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private void RecordOwnedPostmaster()
    {
        try
        {
            var pid = DarlingStoreUpgrade.FindLivePostmaster(_dataDirectory);
            var probe = pid is null ? DarlingPostmasterOwnership.ProcessProbe.Absent : DarlingPostmasterOwnership.Probe(pid.Value);
            if (pid is null || probe.Kind != DarlingPostmasterOwnership.ProbeKind.Present)
            {
                _logger.LogWarning("The postmaster owner record was not written: the postmaster on {DataDirectory} could not be identified.", _dataDirectory);
                return;
            }

            DarlingPostmasterOwnership.WriteRecord(
                DarlingPostmasterOwnership.RecordPathFor(_dataDirectory),
                new DarlingPostmasterOwnership.ProcessIdentity(pid.Value, probe.StartUtcTicks),
                TestOnlyStarterIdentity ?? DarlingPostmasterOwnership.CurrentProcess());
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidOperationException or System.ComponentModel.Win32Exception)
        {
            _logger.LogWarning("The postmaster owner record was not written: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// What this start's store-runtime reconcile did (#1706), carried out of the bootstrap so the worker can raise a self-alert once the alert engine
    /// is up. The store is down while an upgrade runs, so its start can only be a log line. Both terminal states happen with a live store.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal DarlingStoreUpgrade.StoreUpgradeOutcome LastUpgradeOutcome { get; private set; }
        = DarlingStoreUpgrade.StoreUpgradeOutcome.None;

    /// <summary>
    /// What this start did to the store's TimescaleDB extension (#3908), carried out of the bootstrap beside
    /// <see cref="LastUpgradeOutcome"/> and alerted on separately.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal DarlingStoreUpgrade.TimescaleUpdateOutcome LastTimescaleOutcome { get; private set; }
        = DarlingStoreUpgrade.TimescaleUpdateOutcome.None;

    public string DataDirectory => _dataDirectory;

    /// <summary>What <see cref="WriteManagedConfFile"/> did with <c>darling-managed.conf</c> on this start (#4215), so <c>DarlingWorker</c> can fold a
    /// hand edit's changed keys into the stored verdict rows without re-reading the file. Null when the service-owned conf-write path never ran (the
    /// adopted-listener branch of <see cref="EnsureRunningAsync"/>).</summary>
    [SupportedOSPlatform("windows")]
    internal ManagedConfWriteResult? LastManagedConfWriteResult { get; private set; }

    /// <summary>Test-only seam (#5459): what the data volume holds, for every <see cref="TryReadDataVolumeSpace"/>
    /// call this instance makes that does not pass its own reader. A live test sets it per instance to say what
    /// free space each service start sees, because a CI runner's own free space cannot be steered to a ladder
    /// edge. Null in production, which reads the real volume.</summary>
    internal Func<string, (long AvailableFreeBytes, long TotalBytes)>? TestOnlyVolumeSpaceReader { get; set; }

    /// <summary>Whether this start ran PostgreSQL on <see cref="ManagedConfFile.LastGoodFileName"/> instead of the file
    /// <see cref="WriteManagedConfFile"/> rendered (#4215): set only in the recovery branch of <see cref="EnsureManagedConfReadyAsync"/>, which copies
    /// the last-good file back over the rejected one. Reset at the top of every call so a later clean start clears it without a process restart.</summary>
    [SupportedOSPlatform("windows")]
    internal bool LastStartUsedLastGoodManagedConf { get; private set; }

    /// <summary>The #4215/#4336 migration's outcome for THIS start — null when
    /// <see cref="MigrateManagedConfAsync"/> never ran this start (the adopted-listener branch; a Verified
    /// conf runs Step B instead). Carried out of the bootstrap the same way
    /// <see cref="LastManagedConfWriteResult"/> already is.</summary>
    [SupportedOSPlatform("windows")]
    internal ManagedConfMigrationOutcome? LastManagedConfVerification { get; private set; }

    /// <summary>
    /// #5654: the network reconcile's inputs from a start whose pg_hba pass left the alert sources line out because
    /// <c>darling_alert_sources</c> had extra members. <see cref="ReconcileNetworkAfterRoleProvisioningAsync"/> reruns the pass from these.
    /// </summary>
    private (string BinDirectory, NetworkPlan Plan, string OwnerConnectionString)? _alertSourceLineRerun;

    /// <summary>null/empty dataDirectory means %ProgramData%\PerformanceMonitorDarling\pg (created with inherited ACLs).</summary>
    public static string ResolveDataDirectory(PostgresConfig config)
    {
        if (config is null)
        {
            throw new ArgumentNullException(nameof(config));
        }

        return string.IsNullOrWhiteSpace(config.DataDirectory)
            ? Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),
                "PerformanceMonitorDarling", "pg")
            /* Trimmed (round-1 security review, #4280 Low 3): Path.GetFullPath keeps a trailing separator, and
               every caller that builds a "-D" argument from this value quotes it as `"{path}"` — a trailing
               backslash then escapes that closing quote. Hardening only: every one of those callers already
               fails its own first use of the broken value long before anything downstream reads it. */
            : Path.TrimEndingDirectorySeparator(Path.GetFullPath(config.DataDirectory));
    }

    public static string CredentialPathFor(string dataDirectory)
        => Path.Combine(ParentOf(dataDirectory), CredentialFileName);

    /// <summary>Path to the <c>admin</c> role's DPAPI credential, beside the data directory.</summary>
    public static string AdminCredentialPathFor(string dataDirectory)
        => Path.Combine(ParentOf(dataDirectory), AdminCredentialFileName);

    /// <summary>Path to the <c>viewer</c> role's DPAPI credential, beside the data directory.</summary>
    public static string ViewerCredentialPathFor(string dataDirectory)
        => Path.Combine(ParentOf(dataDirectory), ViewerCredentialFileName);

    /// <summary>Path to the <c>web</c> role's DPAPI credential, beside the data directory.</summary>
    public static string WebCredentialPathFor(string dataDirectory)
        => Path.Combine(ParentOf(dataDirectory), WebCredentialFileName);

    /// <summary>Path to the <c>mcp</c> role's DPAPI credential, beside the data directory (darling-network-endpoints).</summary>
    public static string McpCredentialPathFor(string dataDirectory)
        => Path.Combine(ParentOf(dataDirectory), McpCredentialFileName);

    /// <summary>
    /// 32 characters from [A-Za-z0-9] via the crypto RNG (~190 bits). Alphanumeric only, so the password survives initdb's --pwfile line, the
    /// connection string and any conf/pgpass surface without escaping.
    /// </summary>
    public static string GeneratePassword()
        => RandomNumberGenerator.GetString(PasswordAlphabet, PasswordLength);

    /// <summary>
    /// The three settings the v12 block may author, so the keys <see cref="FindWalSizingAutoConfOverrides"/> looks for in
    /// <c>postgresql.auto.conf</c>: an <c>ALTER SYSTEM</c> on any of them outranks the block, and the start says so.
    /// </summary>
    internal static readonly string[] WalSizingSettingNames = { "max_wal_size", "min_wal_size", "checkpoint_completion_target" };

    /// <summary>Files a half-made initdb folder never holds but a store that has run (<c>postmaster.opts</c>) or a restored base backup (<c>backup_label</c>) does (#7191).</summary>
    private static readonly string[] InterruptedInitdbStoreEvidenceFiles = ["postmaster.opts", "backup_label"];

    /// <summary>
    /// Test-only seam (#4215): applied to the freshly rendered text in <see cref="WriteManagedConfFile"/> to prove the rejected-value
    /// fallback. <c>AsyncLocal</c> because xunit parallelizes test classes. Internal, so only <c>Darling.Tests</c> reaches it.
    /// </summary>
    internal static readonly AsyncLocal<Func<string, string>?> TestOnlyRenderOverride = new();

    internal static readonly TimeSpan s_firstConnectionRetryDelay = TimeSpan.FromSeconds(2);

    /// <summary>The settings files in the data directory the managed server reads at start: <c>postgresql.conf</c>, the
    /// <c>postgresql.auto.conf</c> read after it, <c>pg_hba.conf</c>, <c>pg_ident.conf</c> and the one file the service's
    /// own <c>include</c> line names (<see cref="ManagedConfFile.FileName"/>).</summary>
    private static readonly string[] StoreConfFileNames =
    [
        "postgresql.conf",
        "postgresql.auto.conf",
        "pg_hba.conf",
        "pg_ident.conf",
        ManagedConfFile.FileName,
    ];

    private static readonly HashSet<string> PgHbaKeywords = new(StringComparer.Ordinal) { "all", "sameuser", "samerole", "samegroup", "replication" };
}
