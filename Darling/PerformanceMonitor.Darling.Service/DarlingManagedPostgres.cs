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

    /* ===================== v18 slow-statement plans (auto_explain, part of #5097) ===================== */

    /// <summary>
    /// The v18 block: <c>shared_preload_libraries</c> restated as the effective list plus <see cref="StatementStatisticsLibrary"/> and
    /// <see cref="AutoExplainLibrary"/> (last), then the <c>auto_explain.*</c> settings (see <see cref="ConfMarkerV18"/>).
    /// </summary>
    public static string BuildSlowPlanConfAppend(string? effectivePreloadList)
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV18).Append('\n');
        builder.Append(PreloadSetting).Append(" = '")
            .Append(EscapeConfValue(MergePreloadLibraries(
                effectivePreloadList, StatementStatisticsLibrary, AutoExplainLibrary)))
            .Append("'\n");
        builder.Append(AutoExplainLibrary).Append(".log_min_duration = 10s\n");
        builder.Append(AutoExplainLibrary).Append(".log_analyze = off\n");
        builder.Append(AutoExplainLibrary).Append(".log_format = json\n");
        builder.Append(AutoExplainLibrary).Append(".log_nested_statements = off\n");
        builder.Append(AutoExplainLibrary).Append(".log_verbose = on\n");
        builder.Append(AutoExplainLibrary).Append(".log_settings = on\n");
        builder.Append(AutoExplainLibrary).Append(".log_parameter_max_length = 0\n");
        return builder.ToString();
    }

    /// <summary>
    /// The three settings the v12 block may author, so the keys <see cref="FindWalSizingAutoConfOverrides"/> looks for in
    /// <c>postgresql.auto.conf</c>: an <c>ALTER SYSTEM</c> on any of them outranks the block, and the start says so.
    /// </summary>
    internal static readonly string[] WalSizingSettingNames = { "max_wal_size", "min_wal_size", "checkpoint_completion_target" };

    /// <summary>
    /// The idempotent first run: unpack the runtime, initdb if there is no cluster, self-heal the conf append, start the server if nothing is
    /// listening on the data directory, create the darling database and return the connection string. Throws actionably on any failure.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public async Task<string> EnsureRunningAsync(CancellationToken cancellationToken)
    {
        var stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        var binDirectory = await EnsureRuntimeAsync(cancellationToken);
        var runtimeCheckMs = ElapsedMs(ref stepStart);

        /* Create the directory that holds the data dir + the DPAPI credential files, then LOCK it
           down (V8 hardening): strip the inherited world-readable ACLs %ProgramData% would otherwise
           give it, leaving SYSTEM + Administrators + the service account, plus operator-group traverse so
           the operator's Viewer can reach the admin/viewer credential files beside the data directory.
           Checked every start (self-healing, like the conf append) so an existing loose install is
           tightened too: the folder's ACL is read first and written, with the push to every file below it, only
           when it differs from the hardened one (#11674). Done BEFORE initdb so the data-dir subtree inherits the
           locked-down ACL. */
        var storeLink = ParentOf(_dataDirectory);
        Directory.CreateDirectory(storeLink);

        /* A store folder that is a link is used only when the link, the folder it sits in and the folder it points to
           are trusted (an earlier release started on one). From here on the real folder is the one that is judged and
           locked, through a handle opened on it without following a further link. */
        if (ResolveStoreFolder(storeLink, _logger, out var storeFolder) is { } linkProblem)
        {
            throw new InvalidOperationException(
                $"Refusing to initialize or start the managed store under {storeLink}: {linkProblem}. A store folder that is " +
                "a junction or symbolic link is used only when the link points straight at a folder, the link and that " +
                "folder are owned by SYSTEM, Administrators or this service, and the folder the link sits in cannot be " +
                "changed by Users, Everyone or Authenticated Users. Set the data directory in darling.json to the real " +
                $"folder, or from an ELEVATED prompt remove the link (rmdir \"{storeLink}\" removes the link and leaves the " +
                "folder it points to as it is).");
        }

        /* #7363: a store folder that is a drive root (a data directory at D:\pg) is never locked. The lock protects the
           folder's ACL and writes entries that every file and folder below it inherits, and on a drive root that is
           every file and folder on the drive. */
        var viaLink = !string.Equals(storeFolder, storeLink, StringComparison.Ordinal);
        _storeFolderLockWrote = false;
        stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        var storeFolderLocked = LockStoreFolder(storeFolder, viaLink, _dataDirectory, _logger, TryHardenDirectory);
        var storeLockMs = ElapsedMs(ref stepStart);
        var storeLockOutcome = !storeFolderLocked ? StoreLockNotLocked : _storeFolderLockWrote ? StoreLockWritten : StoreLockAlreadyHardened;

        /* The data directory, pg.log, server.key and the log folder are the names the service writes into and opens
           again on every start: refuse ones another user made first, before initdb or the server touches them. */
        stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        RefuseUntrustedStoreContents(storeLink);
        var contentsCheckMs = ElapsedMs(ref stepStart);

        /* Age out any pre-upgrade rollback copy BEFORE this start's own upgrade can create a new one.
           Running it afterwards would bump the brand-new copy's counter on the very start that produced
           it, costing it one of the two starts it is supposed to survive. Once per instance, for the same
           reason: a re-entry after a retryable failure is the same start, not another one. */
        long retainedSweepMs = 0;
        if (!_retainedSweepDone)
        {
            stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
            _storeUpgrade.SweepRetainedDataDirectories(_dataDirectory);
            _retainedSweepDone = true;
            retainedSweepMs = ElapsedMs(ref stepStart);
        }

        /* The install directory's own housekeeping report, beside the store's. Deliberately adjacent: the
           two answer the same operator question about two different parents, and a field instance proved
           that reporting only the data directory's siblings leaves directories under the install directory
           completely unmentioned. Never throws, never deletes. */
        stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        DarlingInstallDirectoryReport.Report(AppContext.BaseDirectory, _logger);
        var installReportMs = ElapsedMs(ref stepStart);

        LogStartSteps(_logger, runtimeCheckMs, storeLockMs, storeLockOutcome, contentsCheckMs, retainedSweepMs, installReportMs);

        /* Declared before the upgrade branch (#4280 round-2 part 2, item 2), not called eagerly: cert
           generation only needs to run once BuildServerRuntimeOptions or the auto.conf carry trial actually
           needs the SSL options, and BuildNetworkPlan itself never throws, so deferring it costs nothing.
           NetworkPlan/NetworkMode stay private to this class — every consumer outside it (UpgradeContext's own
           delegate included) sees only the Func<string> built from networkPlan.Value below. */
        var networkPlan = new Lazy<NetworkPlan>(BuildNetworkPlan);

        DiscardInterruptedInitdb(_dataDirectory, _logger);

        /* #3908: whether this start found a cluster, captured before initdb can create one. A new cluster has no
           extension for the quiesced update to move. */
        var existingCluster = File.Exists(Path.Combine(_dataDirectory, "PG_VERSION"));
        if (!existingCluster)
        {
            /* No cluster at the data directory, but one beside it under a name the upgrade's directory swap
               gives a moved-aside store: the store is that sibling, not a fresh install. Initializing here
               would write a new superuser credential over the store's own, and the retention sweep would
               later delete the store as an expired rollback copy. Refused for good, not retried: nothing
               changes between attempts but an operator's hand. The credential file alone is not evidence
               either way, because it is written before initdb (see InitializeClusterAsync). */
            var displaced = DarlingStoreUpgrade.FindDisplacedStoreCopies(_dataDirectory);
            if (displaced.Count > 0)
            {
                throw new InvalidOperationException(DarlingStoreUpgrade.DescribeDisplacedStore(_dataDirectory, displaced));
            }

            RefuseInitdbOnUnlockedStoreFolder(storeFolder, storeFolderLocked, _dataDirectory);
            await InitializeClusterAsync(binDirectory, cancellationToken);

            /* Read here too, so this first start records the new store's TimescaleDB state under this runtime and
               the second start has nothing to read (#3908). */
            _bundledTimescaleVersion = ReadBundledTimescaleVersion(binDirectory);
        }
        else
        {
            /* #1706: an EXISTING data directory may have been created by an older PostgreSQL than the one
               the package now ships. This is the only window in which an in-place major upgrade can run —
               nothing is connected, and both runtimes are on disk. It either upgrades, does nothing, or
               reverts and leaves the store exactly as it was. */
            /* #3909: before ANYTHING can start this cluster on PostgreSQL 17 binaries (the upgrade's old-cluster
               start just below, a reverted upgrade's restart, or a plain start of a store still on 17), make
               sure its conf is one 17 will open. Legacy conf only (#4215): once the conf has migrated,
               maintenance_work_mem's value lives in darling-managed.conf, which this heal never touches — a
               migrated store's cap is the render's own job, not this append. */
            if (ManagedConfMigrationState.Classify(_dataDirectory) == ManagedConfMigrationState.Kind.Legacy)
            {
                HealLegacyMaintenanceWorkMem(_dataDirectory);
            }

            await EnsureDataDirectoryMajorAsync(binDirectory, networkPlan, cancellationToken);
        }

        /* #4280: a server CarryAutoConfAsync's auto.conf trial left on a private port (the confirmed stop in
           its own try/finally failed) must be stopped before IsRunningAsync below, which cannot tell it apart
           from the store's own postmaster — pg_ctl status answers "running" for a postmaster on ANY port.
           Unconditional: an absent marker (the overwhelmingly common case — the trial confirms its own stop)
           is a no-op read, same as the existing post-Timescale-update call further down. */
        if (!await _storeUpgrade.StopQuiescedUpdateOrphanAsync(binDirectory, _dataDirectory))
        {
            throw new InvalidOperationException(QuiescedOrphanMessage(binDirectory));
        }

        /* #4280 item 4: a "carrying" marker here means a PREVIOUS start's carry never reached trial-passed —
           crash, power loss, or an SCM kill between the marker write and the trial. Read once and kept for the
           real-start fallback below too: nothing between here and there touches this marker, and a
           "trial-passed" marker is this same call's own carry (or a previous one that got as far as a verified
           trial), which item 4 leaves alone — only item 2's fallback, at the real start, consumes that one. */
        var autoConfCarryMarker = _storeUpgrade.TryReadAutoConfCarryMarker(_dataDirectory);
        if (autoConfCarryMarker is { State: DarlingStoreUpgrade.AutoConfCarryStateCarrying })
        {
            /* #4280 item 2: a failed reset (the header-only write itself threw) never blocks the start — the
               unverified settings ride into the real start either way, same as before this recovery existed.
               Only clear the marker when the reset actually ran, so a write failure leaves it for the next
               start to retry rather than losing track of the stuck carry. */
            if (await _storeUpgrade.ResetAutoConfCarryAsync(
                _dataDirectory, autoConfCarryMarker.Value,
                "a previous start's postgresql.auto.conf carry never finished"))
            {
                autoConfCarryMarker = null;
            }
        }

        /* #4215: the classifier reads the conf's own state ONCE, before the
           legacy appenders can run. Only a Legacy conf (a v-marker present, or the include missing) may
           append — a PendingVerify/Verified/MigratedUnstamped conf already carries the migrated file, and
           EnsureConfAppended appends at the END of postgresql.conf, which would override both the managed
           file's values AND any operator line this migration moved below the include. */
        var confState = ManagedConfMigrationState.Classify(_dataDirectory);
        if (confState == ManagedConfMigrationState.Kind.Legacy)
        {
            EnsureConfAppended(_dataDirectory);
        }

        var password = ReadStoredPassword();

        /* #3908: move the store's TimescaleDB extension to this runtime's version BEFORE the store opens, on a
           private port with TimescaleDB's background workers off, so the only sessions are the update's own. After
           the conf append, so the cluster starts on the conf it will run with; before the network plan and the
           start, so the configured port is unbound and no web, MCP or Viewer session can reach it. Gated on the
           data directory's record (DarlingStoreUpgrade.NeedsQuiescedTimescaleUpdate): a store already on the
           runtime's version costs nothing, and one not read yet (a new store's second start included) costs one
           extra start and stop. Never on a server
           this service did not start, which cannot be quiesced; the post-start read reports that one. It never
           reverts the runtime: every store this service has shipped is on a TimescaleDB whose libraries the
           runtime carries, so a store whose update failed opens on its own version, and the alert says so. */
        var alreadyRunning = await IsRunningAsync(binDirectory, cancellationToken);

        /* A re-entry (the worker's bootstrap retry) finds the server this process already started. The quiesced
           step cannot run under it, and the attempt that did run it holds the outcome to report. */
        if (!(alreadyRunning && _startedByThisProcess))
        {
            LastTimescaleOutcome = DarlingStoreUpgrade.TimescaleUpdateOutcome.None;
        }

        /* The data directory's major must be the runtime's: after an upgrade whose runtime revert could not run
           (#3927), a start here would put the new binaries on the old cluster. */
        if (existingCluster
            && !alreadyRunning
            && _bundledMajor > 0
            && DarlingStoreUpgrade.TryReadDataDirectoryMajor(_dataDirectory) == _bundledMajor
            && DarlingStoreUpgrade.NeedsQuiescedTimescaleUpdate(DarlingStoreUpgrade.ReadTimescaleRecord(_dataDirectory), _bundledTimescaleVersion))
        {
            LastTimescaleOutcome = await _storeUpgrade.UpdateTimescaleQuiescedAsync(
                binDirectory, _dataDirectory, password, _bundledTimescaleVersion!, cancellationToken);

            /* It confirms its own stop. When it could not, one more attempt, and then a refusal rather than
               adopting the private-port server as the store. */
            if (!await _storeUpgrade.StopQuiescedUpdateOrphanAsync(binDirectory, _dataDirectory))
            {
                throw new InvalidOperationException(QuiescedOrphanMessage(binDirectory));
            }
        }

        /* Resolve the opt-in network exposure (darling-network-endpoints) BEFORE start so listen_addresses
           and the ssl trio can ride the -o runtime override. Fail-closed: an invalid/incomplete exposure
           config (or a cert-gen failure) returns a LOOPBACK plan carrying the degrade reason, logged
           critical here; the reconcile below then runs the FULL disable-reconcile (loopback listen + pg_hba
           block removed + reload + verify), so a previously-exposed cluster actually closes. The whole
           network path is caught internally (BuildNetworkPlan swallows cert-gen failure into a degrade;
           ReconcileNetworkAsync never throws) because EnsureRunningAsync's contract is throw => service-exit,
           and a typo in an optional, default-off endpoint must NEVER take collection down (Round 4 #3). */
        if (networkPlan.Value.DegradeReason is not null)
        {
            _logger.LogCritical(
                "Store network exposure DISABLED (degraded to loopback-only): {Reason}. Fix postgres.network and restart to expose the store.",
                networkPlan.Value.DegradeReason);
        }

        if (alreadyRunning)
        {
            /* Already running — a previous service crash's surviving postmaster, or an operator
               started it by hand. Use it. _startedByThisProcess stays false (it also says whether the listen and ssl
               options applied to this server). Whether this service stops it at shutdown is the separate
               _stopsAdoptedServer, set only for the postmaster this service itself recorded starting, whose starter
               is gone (#12009). A re-entry on an instance that already owns the server decides nothing again. */
            if (!_startedByThisProcess && !_stopsAdoptedServer)
            {
                ResolveAdoptedOwnership();
            }
        }
        else
        {
            /* #4215: the one service-owned settings file, rendered and validated right before the start it
               takes effect on — never for the adopted-listener branch above, which does not start anything
               this file could take effect on until the next service-owned start anyway. Skipped
               on Legacy (no managed file exists yet — the old blocks are still what's in force) and on
               PendingVerify (a crash left the migrated files exactly where the last attempt wrote them; Step A
               must not re-derive before the stamp exists, or ResumePending's before/after comparison below
               would be comparing against a snapshot the render itself just changed). */
            if (confState == ManagedConfMigrationState.Kind.Verified || confState == ManagedConfMigrationState.Kind.MigratedUnstamped)
            {
                await EnsureManagedConfReadyAsync(binDirectory, _dataDirectory, cancellationToken);
            }

            try
            {
                await StartServerAsync(binDirectory, networkPlan.Value, cancellationToken);
            }
            catch (Exception) when (ShouldFallBackToHeaderOnly(autoConfCarryMarker, cancellationToken))
            {
                /* #4280 item 2: the trial proved these names alone, on a private port with its own SSL
                   options — the real start can still fail for a reason outside that scope (the configured
                   port, the actual network exposure, timing). One retry on an empty postgresql.auto.conf,
                   the same recovery the trial's own combined check uses; a second failure throws as-is,
                   unwrapped, same as before this fallback existed. */
                /* autoConfCarryMarker! — ShouldFallBackToHeaderOnly above already proved this non-null (its
                   whole first clause is a null-checking pattern match on it); the compiler cannot see that
                   through the opaque method call the way it narrows an inline `is {...}` pattern. If the
                   reset itself could not write header-only, retrying against the same unwritable file cannot
                   help — rethrow the original start failure rather than mask it behind a doomed retry. */
                if (!await _storeUpgrade.ResetAutoConfCarryAsync(
                    _dataDirectory, autoConfCarryMarker!.Value,
                    "the real start failed even though these settings passed an isolated trial"))
                {
                    throw;
                }

                await StartServerAsync(binDirectory, networkPlan.Value, cancellationToken);
            }

            _startedByThisProcess = true;
            RecordOwnedPostmaster();

            /* Guarded — Legacy and PendingVerify never ran EnsureManagedConfReadyAsync above, so
               darling-managed.conf may not exist yet on this start. Copying a missing file would throw and take
               the whole start down over what SaveLastGoodManagedConf's own doc comment already treats as a
               no-op-worthy failure. On a Verified confState this start's server started on a FRESH render
               that Step B (MigrateManagedConfAsync, below) has not verified yet (#4336) — saving here would
               let a render Step B goes on to reject become the fallback a future rejected render restores
               to. That save happens only once Step B verifies, further down. Every other confState (Legacy,
               PendingVerify, MigratedUnstamped) has no Step B to wait on, so the save still belongs here. */
            if (confState != ManagedConfMigrationState.Kind.Verified
                && File.Exists(Path.Combine(_dataDirectory, ManagedConfFile.FileName)))
            {
                SaveLastGoodManagedConf(_dataDirectory);
            }
        }

        /* Covers all three ways this point is reached with nothing left pending: already running (no start
           attempted here), the real start succeeding outright, or the fallback's retry succeeding (which
           already deleted the marker as part of ResetAutoConfCarryAsync above — a harmless no-op here). */
        if (autoConfCarryMarker is not null)
        {
            DarlingStoreUpgrade.TryDeleteAutoConfCarryMarker(_dataDirectory);
        }

        var connectionString = BuildConnectionString(_config.Port, password);
        await EnsureDatabaseAsync(connectionString, cancellationToken);

        /* #1706: everything a major upgrade needs from a LIVE server — verify it landed and run the post-upgrade
           analyze staging. Deliberately AFTER the start above rather than inside the upgrade, so the server this
           process started stays one this process will stop. The TimescaleDB update this used to include runs
           before the start now (#3908). */
        if (_bundledMajor > 0)
        {
            LastUpgradeOutcome = await _storeUpgrade.CompleteAfterStartAsync(
                LastUpgradeOutcome,
                connectionString,
                binDirectory,
                _config.Port,
                UserName,
                password,
                _bundledMajor,
                cancellationToken);
        }

        /* #3908: read back where the store's TimescaleDB ended up, record it, and settle what this start reports. */
        if (!string.IsNullOrEmpty(_bundledTimescaleVersion))
        {
            var (timescale, installed) = await _storeUpgrade.VerifyTimescaleAfterStartAsync(
                connectionString, _dataDirectory, _bundledTimescaleVersion, LastTimescaleOutcome, cancellationToken);
            LastTimescaleOutcome = timescale;

            /* A major upgrade's own alert names the TimescaleDB versions too. pg_upgrade restored the store's
               version and the quiesced update moved it, or did not: report where it ended up, and leave the
               extension out of that alert when it did not move, so the two alerts cannot disagree. */
            if (LastUpgradeOutcome.Status == DarlingStoreUpgrade.StoreUpgradeStatus.Succeeded && installed is not null)
            {
                LastUpgradeOutcome = LastUpgradeOutcome with
                {
                    ToTimescale = string.Equals(installed, LastUpgradeOutcome.FromTimescale, StringComparison.Ordinal) ? null : installed,
                };
            }
        }

        /* Reconcile pg_hba + reload + verify, the adopted-listener guard, and the firewall against the LIVE
           server — symmetric (present when exposed, absent when loopback/degraded). Never throws (Round 4 #3):
           a network reconcile failure logs + degrades, it does not abort the bootstrap. */
        await ReconcileNetworkAsync(binDirectory, networkPlan.Value, connectionString, cancellationToken);

        /* Only when THIS process started the server — an adopted listener's conf takes effect
           on the next service-owned start, same rule EnsureManagedConfReadyAsync above already follows, and
           the migration's own re-snapshot needs a server that is actually up on the files this start wrote. */
        if (_startedByThisProcess)
        {
            var migrationOutcome = await MigrateManagedConfAsync(confState, connectionString, cancellationToken);

            /* #4336: a bootstrap retry can land here on a Verified confState with no write result (Step B's
               own null-return case, above) — nothing new to report, not a fact that the earlier attempt's
               outcome is now unknown. Keep the prior non-null outcome rather than erasing it with null. */
            if (migrationOutcome is not null || LastManagedConfVerification is null)
            {
                LastManagedConfVerification = migrationOutcome;
            }

            /* #7446: a store whose conf was still the legacy blocks (every new store, and each one upgrading from a
               build before the managed file) was started on those blocks, and the migration above has just written
               darling-managed.conf, which carries the telemetry level. Have the server read it now so the level is
               off on this first start, not only on the next. Only on a Legacy start whose migration verified: a Verified
               outcome means the file equals the one in force apart from added keys (ManagedOnlyKeys), so the reload
               changes nothing else. A Failed or Unknown outcome leaves the files unverified, and before this change
               such a start could not alter the running server, so it still does not. Every other confState started
               on the migrated files already (PendingVerify, MigratedUnstamped) or on a file Step B owns (Verified),
               so a reload would add nothing and could apply a hand edit. */
            if (confState == ManagedConfMigrationState.Kind.Legacy
                && migrationOutcome is { Status: ManagedConfVerificationStatus.Verified })
            {
                await ReloadConfAndWaitAsync(connectionString, cancellationToken);
            }
        }

        /* #7446: the extension's telemetry job follows the telemetry level in force. Never fails the start. */
        await ReconcileTelemetryJobAsync(connectionString, cancellationToken);

        return connectionString;
    }

    /// <summary>
    /// pg_ctl stop -m fast, ONLY when this process started the server. Never throws (a failed stop at shutdown is a warning) and never takes
    /// the already-cancelled stopping token.
    /// </summary>
    public async Task StopIfStartedByThisProcessAsync()
    {
        /* #12009: also the server this service took over from an earlier run of itself (_stopsAdoptedServer). */
        if (!_startedByThisProcess && !_stopsAdoptedServer)
        {
            return;
        }

        _startedByThisProcess = false;
        _stopsAdoptedServer = false;
        try
        {
            var binDirectory = Path.Combine(_runtimeRoot, "pgsql", "bin");
            var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
            var (exitCode, output) = await RunToolAsync(
                pgCtl,
                $"stop -D \"{_dataDirectory}\" -m fast -w -t {PgCtlWaitSeconds}",
                s_pgCtlTimeout,
                CancellationToken.None);

            if (exitCode == 0)
            {
                _logger.LogInformation("Managed Postgres stopped (fast shutdown)");

                /* The record names a postmaster that is gone: nothing is left for a later start to take over. */
                try
                {
                    File.Delete(DarlingPostmasterOwnership.RecordPathFor(_dataDirectory));
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    _logger.LogDebug("The postmaster owner record could not be removed: {Message}", ex.Message);
                }
            }
            else
            {
                /* {ExitCode} stays the raw int so structured sinks keep a numeric field to filter on;
                   the decoded meaning rides its own field. */
                _logger.LogWarning(
                    "Managed Postgres stop reported exit code {ExitCode} ({ExitCodeMeaning}): {Output}",
                    exitCode,
                    DarlingToolExitCode.Describe(exitCode),
                    DarlingToolExitCode.FormatOutput(output, exitCode));
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Managed Postgres stop failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Locates pg-runtime\pgsql\bin beside the service, self-healing by extracting pg-runtime.zip when only the zip is present. Neither
    /// present is a packaging problem, not a retry loop.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task<string> EnsureRuntimeAsync(CancellationToken cancellationToken)
    {
        var pgsqlDirectory = Path.Combine(_runtimeRoot, "pgsql");
        var binDirectory = Path.Combine(pgsqlDirectory, "bin");
        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");

        /* #4934: a runtime update that died between the rescue and a good extract leaves no pg_ctl.exe here
           and the store's own runtime in pg-runtime-prev. Put it back first, so the branch below takes the
           normal path (and retries the update) instead of the first-run extract. */
        await _storeUpgrade.TryRestoreRescuedRuntimeAsync(_runtimeRoot, _runtimeZipPath, _dataDirectory, cancellationToken);

        if (File.Exists(pgCtl))
        {
            /* #1706: an extracted runtime is NOT refreshed by a deploy — this early return is exactly why a
               field store ran its original PostgreSQL and TimescaleDB forever. Compare the shipped zip
               against the stamp recorded at extraction time; a difference means the package carries a new
               runtime, and the rescued previous one becomes pg_upgrade's --old-bindir. */
            /* #3908: a server the quiesced TimescaleDB update left on its private port is stopped first. Adopted,
               it would defer the runtime update below and every one after it, and the normal start could not
               reach it on the configured port. */
            if (!await _storeUpgrade.StopQuiescedUpdateOrphanAsync(binDirectory, _dataDirectory))
            {
                throw new InvalidOperationException(QuiescedOrphanMessage(binDirectory));
            }

            if (File.Exists(_runtimeZipPath))
            {
                _runtimeAdvance = await _storeUpgrade.TryAdvanceRuntimeAsync(
                    _runtimeRoot, _runtimeZipPath, _dataDirectory, TryIsRunningAsync, cancellationToken);
            }

            DarlingStoreUpgrade.PinLegacyRuntimeStamp(_runtimeRoot, _logger);
            return binDirectory;
        }

        if (File.Exists(_runtimeZipPath))
        {
            /* #3908: an existing store whose runtime folder is gone (a clean reinstall of this release over a
               later one) must not get a runtime that cannot open its TimescaleDB. The swap path already refuses
               that; this is the same check for the path that extracts with nothing to swap. */
            if (DarlingStoreUpgrade.MissingTimescaleLibraries(_dataDirectory, _runtimeZipPath) is { Count: > 0 } missing)
            {
                throw new InvalidOperationException(
                    $"The store at {_dataDirectory} is on TimescaleDB {string.Join(" or ", missing)} (recorded in {Path.Combine(_dataDirectory, DarlingStoreUpgrade.TimescaleRecordFileName)}), " +
                    $"and {_runtimeZipPath} carries no libraries for it, so the runtime it would extract could not open the store. " +
                    "Install a release whose runtime carries that TimescaleDB version, or restore the pg-runtime folder that last opened this store. Nothing has been extracted or changed.");
            }

            _logger.LogInformation("Extracting the bundled Postgres runtime from {Zip} (first run)", _runtimeZipPath);
            await Task.Run(
                () => ZipFile.ExtractToDirectory(_runtimeZipPath, _runtimeRoot, overwriteFiles: true),
                cancellationToken);

            if (File.Exists(pgCtl))
            {
                /* Stamp the extraction so a later package that ships a different runtime is detectable. */
                File.WriteAllText(
                    Path.Combine(_runtimeRoot, DarlingStoreUpgrade.RuntimeStampFileName),
                    DarlingStoreUpgrade.ComputeFileHash(_runtimeZipPath));
                /* #3908: a fresh install needs the pin too. Its store is created on this runtime's TimescaleDB,
                   which a rolled-back 3.3-3.8 runtime cannot load. */
                DarlingStoreUpgrade.PinLegacyRuntimeStamp(_runtimeRoot, _logger);
                return binDirectory;
            }

            throw new InvalidOperationException(
                $"Extracted {_runtimeZipPath} but {pgCtl} is still missing — the archive does not contain pgsql\\bin. " +
                "Rebuild it with Darling\\tools\\fetch-pg-runtime.ps1 and redeploy.");
        }

        throw new InvalidOperationException(
            $"Managed Postgres runtime not found: neither {pgsqlDirectory} nor {_runtimeZipPath} exists. " +
            "Packaging builds pg-runtime.zip with Darling\\tools\\fetch-pg-runtime.ps1 and ships it beside the service binary; " +
            "put it there, or set postgres.managed = false and point postgres.connectionString at your own PostgreSQL.");
    }

    /// <summary>
    /// First-run initdb. The credential is generated and DPAPI-persisted BEFORE initdb runs: reversed, a crash after a successful initdb would
    /// leave a cluster whose password nobody knows. initdb does not clean up its partial directory when killed, which
    /// <see cref="RunInitdbWithMarkerAsync"/> and <see cref="DiscardInterruptedInitdb"/> cover (#7191).
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task InitializeClusterAsync(string binDirectory, CancellationToken cancellationToken)
    {
        _logger.LogInformation("Initializing managed Postgres cluster in {DataDirectory} (first run)", _dataDirectory);

        var password = GeneratePassword();
        /* The SUPERUSER credential — locked to SYSTEM + Administrators + the service account, NEVER an
           interactive user (post-split the Viewer connects as admin/viewer, never darling). Created with that
           ACL, so it never carries the folder's for the moment before a harden. */
        WriteHardenedText(_credentialPath, DarlingSecrets.Protect(password));
        TryHardenCredentialFile(_credentialPath, allowInteractiveRead: false);

        /* --pwfile is the non-interactive way to hand initdb the superuser password; the file
           lives next to the (equally sensitive, DPAPI-protected) credential for its few seconds
           of life and is deleted in finally. Alphanumeric-only password, UTF8 no BOM — a BOM
           would corrupt the first (and only) line initdb reads. Same restrictive ACL: it briefly
           holds the superuser password in the clear. */
        var passwordFile = Path.Combine(ParentOf(_dataDirectory), "pg-pwfile.tmp");
        WriteHardenedText(passwordFile, password + "\n");
        TryHardenCredentialFile(passwordFile, allowInteractiveRead: false);
        try
        {
            var initDb = Path.Combine(binDirectory, "initdb.exe");
            var (exitCode, output) = await RunInitdbWithMarkerAsync(
                _dataDirectory,
                () => RunToolAsync(
                    initDb,
                    $"-D \"{_dataDirectory}\" -U {UserName} -A scram-sha-256 --pwfile=\"{passwordFile}\" -E UTF8 --locale=C --data-checksums",
                    s_initDbTimeout,
                    cancellationToken));

            if (exitCode != 0)
            {
                /* #2185: on a LOADER status, gather the evidence ourselves rather than asking the operator
                   to run two commands and report back. That thread took four exchanges and the decisive fact
                   — `initdb --version` working while the bootstrap died — only ever existed in the reporter's
                   shell. Two extra process launches on a path that has already failed fatally is free. */
                var runtimeProbe = DarlingToolExitCode.IsLoaderStatus(exitCode)
                    ? await ProbeRuntimeBinariesAsync(binDirectory, cancellationToken)
                    : string.Empty;

                throw new InvalidOperationException(
                    BuildInitDbFailureMessage(exitCode, initDb, _dataDirectory, output, runtimeProbe));
            }
        }
        finally
        {
            try
            {
                File.Delete(passwordFile);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                _logger.LogWarning("Could not delete the temporary password file {Path} — delete it by hand", passwordFile);
            }
        }

        _logger.LogInformation("Managed Postgres cluster initialized (scram-sha-256, data checksums, UTF8/C locale)");
    }

    /// <summary>Files a half-made initdb folder never holds but a store that has run (<c>postmaster.opts</c>) or a restored base backup (<c>backup_label</c>) does (#7191).</summary>
    private static readonly string[] InterruptedInitdbStoreEvidenceFiles = ["postmaster.opts", "backup_label"];

    /// <summary><see cref="EnsureConfAppended(string)"/> with the data-volume read replaceable, so a test can say
    /// what free space each start sees (#5459). Production always passes null.</summary>
    [SupportedOSPlatform("windows")]
    internal void EnsureConfAppended(string dataDirectory, Func<string, (long AvailableFreeBytes, long TotalBytes)>? readVolumeSpace)
    {
        var confPath = Path.Combine(dataDirectory, "postgresql.conf");
        if (!File.Exists(confPath))
        {
            throw new InvalidOperationException(
                $"{confPath} is missing although PG_VERSION exists — the data directory looks damaged. " +
                "Stop the service, move/delete the data directory to re-initialize (destroys collected history), " +
                "or restore it from backup.");
        }

        var conf = File.ReadAllText(confPath);
        if (!conf.Contains(ConfMarker, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildConfAppend(_config.Port));
            _logger.LogInformation("Appended managed settings to postgresql.conf (timescaledb preload, port {Port}, loopback only)", _config.Port);
        }

        /* Checked independently of the v1 marker: clusters initialized before the worker sizing
           existed have v1 but not v2, and heal here on their next start. */
        if (!conf.Contains(ConfMarkerV2, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildWorkerSizingConfAppend());
            _logger.LogInformation("Appended v2 worker sizing to postgresql.conf (derived from {Hypertables} hypertables; effective from the next PostgreSQL restart)", TimescaleSupport.HypertableTables.Count);
        }

        /* Checked independently of v1/v2: an already-provisioned cluster has v1 + v2 but not v3, and heals
           by GAINING the memory block here on its next start. shared_buffers is restart-only, so it applies
           whenever the service next owns the start — exactly the worker-sizing story. Derived from the host's
           physical RAM at runtime (SCALE-READINESS for the up-to-500-servers store, not a fix for pressure). */
        if (!conf.Contains(ConfMarkerV3, StringComparison.Ordinal))
        {
            var ramBytes = GetTotalPhysicalMemoryBytes();
            File.AppendAllText(confPath, BuildMemorySizingConfAppend(ramBytes));
            var derived = DeriveMemorySettings(ramBytes);
            _logger.LogInformation(
                "Appended v3 memory sizing to postgresql.conf (host RAM {RamMb} MB -> shared_buffers {SharedBuffers}MB, effective_cache_size {EffectiveCache}MB, maintenance_work_mem {Maintenance}MB, work_mem {WorkMem}MB; effective from the next PostgreSQL restart)",
                ramBytes / (1024L * 1024L), derived.SharedBuffersMb, derived.EffectiveCacheSizeMb, derived.MaintenanceWorkMemMb, derived.WorkMemMb);
        }

        /* Checked independently of v1/v2/v3: an already-provisioned cluster heals by GAINING the
           write-throughput block (connection headroom + WAL ceiling) on its next start. */
        if (!conf.Contains(ConfMarkerV4, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildWriteThroughputConfAppend());
            _logger.LogInformation(
                "Appended v4 write throughput to postgresql.conf (max_connections 200, max_wal_size 4GB; effective from the next PostgreSQL restart)");
        }

        /* Checked independently of v1-v4: a cluster provisioned under the old min(25%, 8 GB)
           shared_buffers rule heals DOWN to the co-located cap (last-occurrence-wins override). */
        if (!conf.Contains(ConfMarkerV5, StringComparison.Ordinal))
        {
            var v5RamBytes = GetTotalPhysicalMemoryBytes();
            File.AppendAllText(confPath, BuildColocatedSizingConfAppend(v5RamBytes));
            _logger.LogInformation(
                "Appended v5 co-located sizing to postgresql.conf (shared_buffers = {SharedBuffers}MB, capped at min(25% RAM, 1GB); effective from the next PostgreSQL restart)",
                DeriveMemorySettings(v5RamBytes).SharedBuffersMb);
        }

        /* Checked independently of v1-v5: an existing cluster heals by GAINING the log-rotation block
           (#1652). logging_collector is restart-only, and this append runs before pg_ctl start, so it is
           effective immediately on this very start. */
        if (!conf.Contains(ConfMarkerV6, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildLogRotationConfAppend());
            _logger.LogInformation(
                "Appended v6 log rotation to postgresql.conf (logging collector, 7-file weekday ring under {LogDir}; pg.log keeps only pg_ctl and pre-collector startup lines)",
                Path.Combine(dataDirectory, "log"));
        }

        /* Checked independently of v1-v6: a store whose v3 block wrote maintenance_work_mem under the old
           min(5% RAM, 1 GB) rule heals UP to the measured 1.5 GB compression floor (last-occurrence-wins
           override, #1777). This is what carries the fix to EXISTING stores — the formula alone would only
           ever have reached a fresh initdb. */
        if (!conf.Contains(ConfMarkerV7, StringComparison.Ordinal))
        {
            var v7RamBytes = GetTotalPhysicalMemoryBytes();
            File.AppendAllText(confPath, BuildCompressionMemoryConfAppend(v7RamBytes));
            _logger.LogInformation(
                "Appended v7 compression memory to postgresql.conf (maintenance_work_mem = {Maintenance}MB from min(max(5% RAM, 1536MB), 25% RAM, 2047MB); TimescaleDB compression sorts on this setting)",
                DeriveMemorySettings(v7RamBytes).MaintenanceWorkMemMb);
        }

        /* v8 (#2845): the ONE block not keyed on a version marker. Every check above asks "is this marker
           absent?", which is true exactly once in a cluster's life, so none of them notices that the host
           it derived from has been replaced underneath it. This asks "was the sizing derived under the
           hardware we are on now?" by comparing the LAST fingerprint in the file, and re-states the
           host-derived settings when it was not.

           Runs unconditionally rather than only for pre-existing clusters, including straight after a
           fresh initdb has just written v3 with identical values. The redundant first block is the price of
           a simple invariant — after any start, the conf carries a fingerprint for the CURRENT host — and
           without recording one on the first start there would be nothing for the second start to compare
           against. It converges immediately: the next start finds its own fingerprint and rewrites nothing.

           REPLACES rather than appends (#4207). A fingerprint change used to append a fresh block, and
           because the fingerprint includes the worker count, which moves with the hypertable count, each
           field store had grown three copies by the time #4207 was filed. ReplaceOrAppendHardwareSizingBlock
           rewrites the FIRST existing block in place and drops every other copy, so any fingerprint change —
           a resize or a hypertable-count change alike — now costs one rewritten block, never a growing file.
           That also removes the one remaining reason #2845 considered for splitting the worker count into
           its own fingerprint (so a hypertable-count change would not re-trigger the memory lines): with an
           in-place rewrite a worker-only change is exactly as cheap as a memory-only one, so the single
           fingerprint stays single rather than gaining a second axis with nothing left to buy. */
        /* INVARIANT this check depends on: `conf` was read ONCE at the top of this method, before v1-v7
           may have appended. That is safe only because none of them emits a line carrying
           ConfHardwareFingerprintPrefix, so nothing appended above can change this answer. A future version
           block that DID write a fingerprint line would be silently invisible here and the staleness check
           would quietly stop checking — re-read the file at that point rather than adding the block above.
           v12 (#3802) is the second every-start heal and carries its OWN stamp under ConfWalSizingStampPrefix,
           which is not a substring of this prefix (pinned), so it neither disturbs this read nor is disturbed
           by it; it runs below and reads the same once-read `conf` under the same reasoning. */
        var hypertableCount = TimescaleSupport.HypertableCount;
        var v8Authoritative = TryGetAuthoritativePhysicalMemoryBytes(out var v8RamBytes);
        var v8Fingerprint = BuildHardwareFingerprint(v8RamBytes, hypertableCount);
        if (!v8Authoritative)
        {
            /* No authoritative RAM reading, so we cannot tell whether the hardware changed. Leave whatever
               block is currently in force alone rather than re-deriving from the best-effort guess: the
               guess is a live GC figure well under true RAM, and unlike the marker-gated blocks this check
               runs on EVERY start, so acting on it would both append a block per blip and shrink the
               planner's cache estimate on a box that is fine. */
            _logger.LogWarning(
                "Skipped the v8 hardware-sizing check: total physical memory could not be read authoritatively, so a hardware change cannot be distinguished from a failed reading. The existing sizing block stays in force.");
        }
        else
        {
            /* Quantize ONCE here and pass the result down, so the values logged are necessarily the values
               written. Deriving the log line separately from the raw reading made them disagree near a GB
               boundary — a 31.5 GB host writes effective_cache_size 24576MB but logged 24192MB, a number that
               appears nowhere in the file. QuantizeRam is idempotent, so the call below still quantizes and
               still gets the same answer. Built unconditionally (not only once ShouldAppendHardwareSizing
               says yes): #4207's stale-content condition needs the text THIS build would write to compare
               against what is already there, so the decision itself depends on this value. */
            var v8QuantizedRam = QuantizeRam(v8RamBytes);
            var v8Append = BuildHardwareSizingConfAppend(v8QuantizedRam, hypertableCount);

            if (ShouldAppendHardwareSizing(conf, v8Authoritative, v8Fingerprint, v8Append))
            {
                /* Which of #4207's three conditions fired, for the log line below. Classified against the
                   same `conf` snapshot ShouldAppendHardwareSizing just decided on, in the same priority
                   order that function checks them in — not against the re-read below, though the answer is
                   identical either way (see the INVARIANT comment above: none of v1-v7 can introduce, remove
                   or move a v8 span). */
                var v8Reason =
                    !ConfHasCurrentHardwareFingerprint(conf, v8Fingerprint) ? "hardware fingerprint changed"
                    : FindHardwareSizingBlockSpans(conf).Count > 1 ? "duplicate v8 blocks found, #4207"
                    : "existing block content is stale, #4207";

                /* Re-read rather than reuse the `conf` snapshot from the top of this method: v1-v7 above may
                   have just appended their own healing blocks straight to disk (File.AppendAllText, bypassing
                   `conf` entirely), and rewriting the whole file from the stale snapshot would silently drop
                   them. None of v1-v7 can itself contain a v8 span, so this re-read cannot move or hide one. */
                var v8CurrentConf = File.ReadAllText(confPath);
                var v8PriorCopies = FindHardwareSizingBlockSpans(v8CurrentConf).Count;
                File.WriteAllText(confPath, ReplaceOrAppendHardwareSizingBlock(v8CurrentConf, v8Append));

                var v8Settings = DeriveMemorySettings(v8QuantizedRam);
                var v8Workers = DeriveWorkerSettings(hypertableCount, v8QuantizedRam);
                _logger.LogInformation(
                    "{Action} v8 hardware sizing in postgresql.conf ({Reason}; host RAM {RamMb} MB, {Hypertables} hypertables -> effective_cache_size {EffectiveCache}MB, maintenance_work_mem {Maintenance}MB, work_mem {WorkMem}MB, timescaledb.max_background_workers {BgWorkers}, max_worker_processes {WorkerProcesses}; shared_buffers deliberately NOT re-derived, see #2845){CollapseNote}",
                    v8PriorCopies == 0 ? "Appended" : "Rewrote", v8Reason, v8QuantizedRam / (1024L * 1024L), hypertableCount,
                    v8Settings.EffectiveCacheSizeMb, v8Settings.MaintenanceWorkMemMb, v8Settings.WorkMemMb,
                    v8Workers.MaxBackgroundWorkers, v8Workers.MaxWorkerProcesses,
                    v8PriorCopies > 1 ? $" (collapsed {v8PriorCopies} copies into 1, #4207)" : string.Empty);
            }
        }

        /* Checked independently of v1-v8, and placed AFTER v8 on purpose: v8 keys on the last fingerprint
           line in the text it read at the top of this method, so a block appended before it must not carry
           one. Every block from here down carries no sizing and no fingerprint, which is what keeps that
           check reading what it thinks it reads. Effective on this start (SIGHUP-context, appended before
           pg_ctl start). */
        if (!conf.Contains(ConfMarkerV9, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildTimeZoneConfAppend());
            _logger.LogInformation(
                "Appended v9 session time zone to postgresql.conf (timezone = 'UTC'): the store's timestamp columns hold naive UTC, so a host-derived session zone would shift any comparison against now() and render timestamptz output on a different clock than the collected data.");
        }

        /* Checked independently of v1-v9: a data directory this build's initdb did not create heals by
           GAINING the message-locale block (#3053). PostgreSQL translates the SEVERITY LABEL as well as the
           body, so a translated catalogue writes a token StoreLogClassifier does not recognise — which then
           cannot reach its unclassified-retained residue class and is counted as routine with its text
           dropped. The initdb call already passes --locale=C, so this states the parser's dependency rather
           than repairing a fresh install; see ConfMarkerV10 for what that distinction does and does not buy.
           SIGHUP-context and appended before pg_ctl start, so effective on this very start. */
        if (!conf.Contains(ConfMarkerV10, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildMessageLocaleConfAppend());
            _logger.LogInformation(
                "Appended v10 message locale to postgresql.conf (lc_messages = 'C'): PostgreSQL translates its severity labels under lc_messages, and the store's own log parser matches them as English tokens.");
        }

        /* Checked independently of v1-v10: an existing cluster heals by GAINING the job-execution-logging
           block (#3175). This setting was written into the v1 block by #1681, and the v1 check above is the
           one that a pre-existing cluster always answers "present" — so the GUC only ever reached a fresh
           initdb, and every store older than that release has had timescaledb_information.job_history empty
           the whole time. Its own marker is the whole fix; see ConfMarkerV11 for why widening v1's match
           would have re-applied that shared block's list-valued shared_preload_libraries and its
           listen_addresses, both measured to change behaviour. SIGHUP-context and appended before pg_ctl
           start, so effective on this very start when the service owns it. */
        if (!conf.Contains(ConfMarkerV11, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildJobExecutionLoggingConfAppend());
            _logger.LogInformation(
                "Appended v11 job execution logging to postgresql.conf ({Setting} = on): timescaledb_information.job_history records one row per background-job run, and without this it stays EMPTY — a maximum over it returns no rows, which reads as 'no run exceeded the line' rather than 'this instrument is off'. Logging starts from this start onward if the service owns it, otherwise from the next start it owns; runs before that point wrote nothing and CANNOT be recovered. job_stats remains the unconditional surface for a store that has not yet healed.",
                StoreSelfMetrics.JobExecutionLoggingSetting);
        }

        /* v12 (#3802): the second every-start heal, keyed like v8 on a stamp rather than on its marker's
           absence, because what it derives from — the free space on the data volume — is a property of the box
           that changes under a running store. It re-states max_wal_size (superseding v4's fixed 4GB by
           last-occurrence-wins) and min_wal_size from that headroom, on a power-of-two ladder so ordinary
           free-disk drift is not a change; and it pins checkpoint_completion_target only on a pre-14 major,
           where the default was 0.5. Placed LAST, after v9-v11, for the reason those are placed after v8: it
           carries a stamp line, and every block between v8 and here must not. Its stamp sits under its own
           prefix, so the v8 read above is untouched (pinned: neither prefix is a substring of the other).

           Two inputs, both read from the data directory handed in rather than from the field, so the store
           upgrade's callback (#1706) sizes the freshly-initdb'd cluster from ITS volume and ITS major.
           The major comes from PG_VERSION — readable without executing anything, the DarlingStoreUpgrade rule
           — and an unreadable one derives as 0, which pins the checkpoint target (a no-op on 14+, the fix
           on anything older). The disk figure is the gate: without an authoritative reading of the data volume this does NOTHING,
           exactly as v8 does without an authoritative RAM reading, because re-deriving a production WAL ceiling
           from a figure we could not read is worse than leaving the block in force. All three settings are
           SIGHUP-context and this runs before pg_ctl start, so a service-owned start applies them at once. */
        var v12Major = DarlingStoreUpgrade.TryReadDataDirectoryMajor(dataDirectory) ?? 0;
        if (!TryReadDataVolumeSpace(dataDirectory, out var v12FreeBytes, out var v12TotalBytes, readVolumeSpace))
        {
            _logger.LogWarning(
                "Skipped the v12 WAL-sizing check: the free space on the volume holding {DataDirectory} could not be read, so a change in headroom cannot be distinguished from a failed reading. The WAL settings currently in force (the last v12 block if one exists, otherwise v4's max_wal_size = 4GB) stay in force.",
                dataDirectory);
        }
        else
        {
            var v12Settings = DeriveWalSettings(v12FreeBytes);
            var v12Stamp = BuildWalSizingStamp(v12Settings, v12Major);
            var v12CheckpointNote = DescribeCheckpointCompletionTarget(v12Major);

            /* The ALTER SYSTEM check runs whether or not the block is re-authored: the override outranks the
               block on every start, not only on the start that writes it, and an operator reading the log
               for "why is the effective value not what the product derived" needs the answer on the start
               they are looking at. */
            LogWalSizingAutoConfOverrides(dataDirectory, v12Settings);

            var v12SameStamp = ConfHasCurrentWalSizingStamp(conf, v12Stamp);
            long v12InForceMaxWalMb = 0;
            long v12InForceMinWalMb = 0;
            var v12WithinDrift = !v12SameStamp
                && ConfHasWalSizingStampWithinDrift(conf, v12FreeBytes, v12Major, out v12InForceMaxWalMb, out v12InForceMinWalMb);
            if (!v12SameStamp && !v12WithinDrift)
            {
                File.AppendAllText(confPath, BuildWalSizingConfAppend(v12FreeBytes, v12TotalBytes, v12Major));
                _logger.LogInformation(
                    "Appended v12 WAL sizing to postgresql.conf: max_wal_size {MaxWal}MB, min_wal_size {MinWal}MB from {FreeGb} GB free of {TotalGb} GB on the data volume (free / {Divisor} on the 1 GB..16 GB power-of-two ladder; supersedes v4's fixed 4GB by last-occurrence-wins); checkpoint_completion_target {CheckpointNote}. SIGHUP-context, so effective on this start when the service owns it.",
                    v12Settings.MaxWalSizeMb, v12Settings.MinWalSizeMb, FormatGb(v12FreeBytes), FormatGb(v12TotalBytes), WalSizingFreeDiskDivisor, v12CheckpointNote);
            }
            else
            {
                /* The self-proving shape (#3802): a re-derivation that changes nothing still says what it
                   derived and from what, so a start with no append is distinguishable from a start that never
                   checked. */
                if (!v12WithinDrift)
                {
                    _logger.LogInformation(
                        "Managed store WAL sizing (v12): max_wal_size {MaxWal}MB, min_wal_size {MinWal}MB from {FreeGb} GB free of {TotalGb} GB on the data volume — unchanged, the block in force is kept (the same rung: this reading derives the block in force); checkpoint_completion_target {CheckpointNote}.",
                        v12Settings.MaxWalSizeMb, v12Settings.MinWalSizeMb, FormatGb(v12FreeBytes), FormatGb(v12TotalBytes), v12CheckpointNote);
                }
                else
                {
                    /* #5459: the block kept is the stamp's, not this reading's. Near a rung the two differ, so
                       the line names the values in force and the value this reading derives, and says the
                       reading is inside the drift tolerance, rather than naming a size that is not in force. */
                    _logger.LogInformation(
                        "Managed store WAL sizing (v12): max_wal_size {InForceMaxWal}MB, min_wal_size {InForceMinWal}MB in force and kept; this reading ({FreeGb} GB free of {TotalGb} GB on the data volume) derives max_wal_size {MaxWal}MB, min_wal_size {MinWal}MB, which is within the drift tolerance of the block in force; checkpoint_completion_target {CheckpointNote}.",
                        v12InForceMaxWalMb, v12InForceMinWalMb, FormatGb(v12FreeBytes), FormatGb(v12TotalBytes),
                        v12Settings.MaxWalSizeMb, v12Settings.MinWalSizeMb, v12CheckpointNote);
                }
            }
        }

        /* v13 (#3899): statement statistics. Keyed on its marker's absence like v9-v11, and placed after v12
           because, like them, it carries no fingerprint or stamp line for either every-start check to misread.
           The ONE block that re-reads the file instead of trusting `conf`: its preload value is MERGED from the
           effective list, and on a fresh cluster that list was written by the v1 append above, after `conf`
           was read. The once-read text would hold only initdb's commented default, and a merge from it would
           write a list without timescaledb. The re-read follows include directives (ReadConfAssignments), so a
           list set in an included file above the block is merged rather than replaced. Restart-only, and
           appended before pg_ctl start, so a service-owned start loads the library on this start. The coverage
           check after it runs on EVERY start, because the block restates the list once and an edit made after
           that is the one it would otherwise silently override. */
        if (!conf.Contains(ConfMarkerV13, StringComparison.Ordinal))
        {
            var preloadChain = ReadConfAssignments(confPath, PreloadSetting);
            var effectivePreload = preloadChain.Count == 0 ? null : preloadChain[^1].Value;
            if (!IsValidPreloadList(effectivePreload))
            {
                /* The list in force is one PostgreSQL rejects, so it has been loading nothing from it; the block
                   below restates it as a valid list, which changes what loads at the next start. Said, not done
                   silently. */
                _logger.LogWarning(
                    "{File} line {Line} set shared_preload_libraries = '{Value}', which is not a list PostgreSQL accepts, so the store has been loading no library from it. The v13 block below restates it as '{Corrected}', which loads from the next start.",
                    preloadChain[^1].File, preloadChain[^1].Line, effectivePreload, MergePreloadLibraries(effectivePreload));
            }

            File.AppendAllText(confPath, BuildStatementStatisticsConfAppend(effectivePreload));
            _logger.LogInformation(
                "Appended v13 statement statistics to postgresql.conf (shared_preload_libraries = '{Libraries}', {Library}.track_utility = off): the store keeps per-statement timings, so a slow web-viewer or MCP read can be named by get_store_query_stats instead of guessed at. The preload is restart-only: it loads on this start when the service owns it, otherwise on the next start it owns.",
                MergePreloadLibraries(effectivePreload), StatementStatisticsLibrary);
        }

        /* v14 (#3909): keyed on the effective VALUE, not on its marker, so it heals once and then finds its own line
           in force. HealLegacyMaintenanceWorkMem runs the same check before the store upgrade's old-cluster start,
           which this method runs too late for; here it covers every other start of a store still on 17, the
           restart after a reverted upgrade included. Carries no fingerprint or stamp line for v8 or v12 to read. */
        if (FindLegacyMaintenanceWorkMemOverLimit(dataDirectory) is { } v14OverLimit)
        {
            File.AppendAllText(confPath, BuildLegacyMaintenanceWorkMemCapConfAppend());
            LogLegacyMaintenanceWorkMemCap(v14OverLimit);
        }

        /* v15 (#4246): keyed on its marker's absence like v9-v11 and v13, and placed last so it stays the
           block this method appends LAST on any start that fires it, matching its place at the end of
           AllManagedConfMarkers. Carries no fingerprint or stamp line, so v8 and v12 read exactly what they
           did before this block existed. wal_compression is superuser-context (confirmed live, not sighup),
           but still takes effect from postgresql.conf on a reload, and this is appended before pg_ctl start,
           so a service-owned start applies it on the very start that writes the block. */
        if (!conf.Contains(ConfMarkerV15, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildWalVolumeConfAppend());
            _logger.LogInformation(
                "Appended v15 WAL compression to postgresql.conf (wal_compression = lz4): most of this store's WAL is full-page images, and compression shrinks every one of them. Effective on this start when the service owns it.");
        }

        /* v16 (#4246): keyed on its marker's absence like v9-v11, v13 and v15, and placed last so it stays
           the block this method appends LAST on any start that fires it, matching its place at the end of
           AllManagedConfMarkers. Carries no fingerprint or stamp line, so v8 and v12 read exactly what they
           did before this block existed. checkpoint_timeout is sighup-context, but like the other sighup
           settings this service manages, this is appended before pg_ctl start, so a service-owned start
           applies it on the very start that writes the block. */
        if (!conf.Contains(ConfMarkerV16, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildCheckpointIntervalConfAppend());
            _logger.LogInformation(
                "Appended v16 checkpoint interval to postgresql.conf (checkpoint_timeout = 15min): a longer interval re-images each hot page less often, cutting write-ahead log volume. Effective on this start when the service owns it.");
        }

        /* v17: keyed on its marker's absence like v9-v11, v13, v15 and v16, and placed last so it stays the
           block this method appends LAST on any start that fires it, matching its place at the end of
           AllManagedConfMarkers. Carries no fingerprint or stamp line, so v8 and v12 read exactly what they
           did before this block existed. log_line_prefix is sighup-context, but like the other sighup
           settings this service manages, this is appended before pg_ctl start, so a service-owned start
           applies it on the very start that writes the block. */
        if (!conf.Contains(ConfMarkerV17, StringComparison.Ordinal))
        {
            File.AppendAllText(confPath, BuildLogLinePrefixConfAppend());
            _logger.LogInformation(
                "Appended v17 log line prefix to postgresql.conf (log_line_prefix = '%m [%p] %a '): the store's own log now names the application behind each line. Effective on this start when the service owns it.");
        }

        /* v18 (part of #5097): auto_explain. Keyed on its marker's absence and placed after v17, so it is the
           block this method appends LAST, matching its place at the end of AllManagedConfMarkers. Like v13 it
           RE-READS the preload chain instead of trusting `conf`: `conf` predates the v1 and v13 appends this
           same call may have just made, and a merge from it would drop timescaledb. It adds no restart, stop
           or reload: this runs before pg_ctl start, so a start the service owns loads the library, and the
           adopted-listener case waits for the next one. */
        if (!conf.Contains(ConfMarkerV18, StringComparison.Ordinal))
        {
            var v18PreloadChain = ReadConfAssignments(confPath, PreloadSetting);
            var v18EffectivePreload = v18PreloadChain.Count == 0 ? null : v18PreloadChain[^1].Value;
            File.AppendAllText(confPath, BuildSlowPlanConfAppend(v18EffectivePreload));
            _logger.LogInformation(
                "Appended v18 slow-statement plans to postgresql.conf (shared_preload_libraries = '{Libraries}', auto_explain.log_min_duration = 10s): a store statement that runs past ten seconds will leave its plan in the store's log. The preload is restart-only: it loads on this start when the service owns it, otherwise on the next start it owns.",
                MergePreloadLibraries(v18EffectivePreload, StatementStatisticsLibrary, AutoExplainLibrary));
        }

        LogStatementStatisticsPreloadCoverage(dataDirectory);
    }

    /// <summary>
    /// Test-only seam (#4215): applied to the freshly rendered text in <see cref="WriteManagedConfFile"/> to prove the rejected-value
    /// fallback. <c>AsyncLocal</c> because xunit parallelizes test classes. Internal, so only <c>Darling.Tests</c> reaches it.
    /// </summary>
    internal static readonly AsyncLocal<Func<string, string>?> TestOnlyRenderOverride = new();

    /// <summary>
    /// Detects and, when required, performs the in-place major upgrade of an EXISTING data directory (#1706). The same major does nothing.
    /// An older one runs the orchestrated pg_upgrade, or on any failure reverts and keeps the old major. A newer one than the bundled runtime
    /// REFUSES to start, because older binaries cannot open a newer cluster and starting anyway is how a downgrade corrupts a store.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task EnsureDataDirectoryMajorAsync(string binDirectory, Lazy<NetworkPlan> networkPlan, CancellationToken cancellationToken)
    {
        var dataMajor = DarlingStoreUpgrade.ParseDataDirectoryMajor(
            await File.ReadAllTextAsync(Path.Combine(_dataDirectory, "PG_VERSION"), cancellationToken));
        var (bundledMajor, probeExitCode) = await ReadRuntimeMajorAsync(binDirectory, cancellationToken);

        if (DarlingStoreUpgrade.MustRefuseUnidentifiableRuntime(dataMajor, bundledMajor))
        {
            /* #1738: this exact pairing — the store's need KNOWN, the runtime unidentifiable — was logged
               as "skipping the runtime version check. The store starts normally." and was followed
               one second later by the bootstrap dying on exit code -1073741515 (STATUS_DLL_NOT_FOUND). The
               degrade was backwards: the version check could not run BECAUSE the binaries could not run, which
               is the strongest possible evidence they must not be used, not a reason to wave them through.
               Refusing here costs nothing that proceeding would have saved — the start was going to fail
               regardless — and it converts a cryptic Win32 status code into a message naming the rescued
               runtime to restore. #2186 finished the thought: the refusal used to assert that the binaries
               did not run without ever saying HOW it knew, so the one piece of evidence it held — the probe's
               own exit code — died in a local variable. It is now quoted, decoded, and diagnosed. */
            throw new InvalidOperationException(
                $"The store's data directory {_dataDirectory} is PostgreSQL {dataMajor}, but the runtime at {binDirectory} could not be identified — pg_ctl --version exited {DarlingToolExitCode.Describe(probeExitCode)} instead of reporting a version. " +
                "A runtime that cannot report its own version cannot start this store either, so the service is stopping here rather than failing deeper with a Win32 error code. " +
                $"This usually means the wrong package was deployed. Restore the previous runtime from {PreviousRuntimeHint()} over {Path.GetDirectoryName(binDirectory)}, or redeploy a package whose PostgreSQL major is {dataMajor} or newer, then restart the service. " +
                "The data directory has not been touched." +
                DarlingToolExitCode.Diagnose(probeExitCode, Path.Combine(binDirectory, "pg_ctl.exe")));
        }

        if (dataMajor is null || bundledMajor is null)
        {
            _logger.LogWarning(
                "Could not determine the store's PostgreSQL major (data directory: {Data}, bundled runtime: {Bundled}) — skipping the runtime version check. The store starts normally.",
                dataMajor?.ToString(CultureInfo.InvariantCulture) ?? "unreadable",
                bundledMajor?.ToString(CultureInfo.InvariantCulture) ?? "unreadable");
            return;
        }

        _bundledMajor = bundledMajor.Value;
        _bundledTimescaleVersion = ReadBundledTimescaleVersion(binDirectory);

        if (dataMajor == bundledMajor)
        {
            return;
        }

        if (dataMajor > bundledMajor)
        {
            throw new InvalidOperationException(
                $"The store data directory {_dataDirectory} was created by PostgreSQL {dataMajor}, but this package bundles PostgreSQL {bundledMajor}. " +
                "PostgreSQL cannot open a newer cluster with older binaries, and there is no supported downgrade. " +
                "Install the newer package again, or restore the store from a backup taken with a matching runtime.");
        }

        /* The runtime advance reports a previous runtime only on the start that swapped. After an interrupted
           upgrade (the process died between the stamp write and the commit, or the revert was refused), the
           next start's stamp matches the package and nothing is reported, although the store's binaries are
           still in the rescued copy. Ask for them there before declaring them gone; a runtime restored by
           hand at that path is found the same way, which is what the refusal below tells the operator to do. */
        var previousBin = _runtimeAdvance?.PreviousBinDirectory
            ?? await _storeUpgrade.FindRescuedRuntimeBinAsync(_runtimeRoot, _dataDirectory, cancellationToken);
        if (previousBin is null || !File.Exists(Path.Combine(previousBin, "pg_ctl.exe")))
        {
            throw new InvalidOperationException(
                $"The store data directory {_dataDirectory} was created by PostgreSQL {dataMajor} and this package bundles PostgreSQL {bundledMajor}, " +
                $"but the PostgreSQL {dataMajor} binaries are not on this host, so an in-place upgrade is impossible " +
                "(pg_upgrade needs both runtimes). This happens when the pg-runtime directory was deleted before the upgrade ran. " +
                $"Put a PostgreSQL {dataMajor} runtime at {PreviousRuntimeHint()}, so that {Path.Combine(PreviousRuntimeHint(), "bin", "pg_ctl.exe")} runs; " +
                "every start looks there for the store's own binaries when the live runtime is newer than the store, and the next one upgrades from them. " +
                "Or restore the store from backup.");
        }

        var outcome = await _storeUpgrade.UpgradeDataDirectoryAsync(
            new DarlingStoreUpgrade.UpgradeContext(
                previousBin,
                binDirectory,
                _runtimeRoot,
                _runtimeAdvance!.ZipHash ?? string.Empty,
                _dataDirectory,
                _config.Port,
                UserName,
                ReadStoredPassword(),
                dataMajor.Value,
                bundledMajor.Value,
                _bundledTimescaleVersion ?? string.Empty,
                EnsureConfAppended,
                /* Func<string>, never the NetworkPlan/NetworkMode types themselves — both are private to this
                   class, and UpgradeContext is read by DarlingStoreUpgrade (#4280 round-2 part 2, item 2). The
                   auto.conf carry trial appends this to its own start so a carried setting that only fails
                   under SSL (the round-1 review's ssl_ca_file example) is caught before the real start ever
                   sees it, not just before an SSL-less trial would have. */
                () => networkPlan.Value.Mode == NetworkMode.Exposed
                    ? BuildSslServerOptions(networkPlan.Value.CertPath, networkPlan.Value.KeyPath)
                    : string.Empty),
            cancellationToken);

        LastUpgradeOutcome = outcome;

        /* A failure that could not put the data directory back, or could not revert the runtime, leaves no
           store this start can run: going on would reach the first-run initdb with the store sitting beside
           an empty data directory, or start the new binaries on the old cluster. Stop here, and for good: a
           retry in the same process would reach the same two places. The worker does not retry an
           InvalidOperationException, and the message names the hand step. */
        if (DarlingStoreUpgrade.DescribeUnrecoveredUpgrade(outcome, _dataDirectory, _runtimeRoot) is { } unrecovered)
        {
            throw new InvalidOperationException(unrecovered);
        }

        if (outcome.Status == DarlingStoreUpgrade.StoreUpgradeStatus.Failed)
        {
            /* The revert put the PREVIOUS runtime back behind the same bin path, so the identity read
               above now describes binaries that are no longer there. Re-read it, or the post-start
               completion would try to move the extension to a version this runtime does not ship. */
            _bundledMajor = (await ReadRuntimeMajorAsync(binDirectory, cancellationToken)).Major ?? 0;
            _bundledTimescaleVersion = ReadBundledTimescaleVersion(binDirectory);
        }
    }

    /// <summary>
    /// pg_ctl start, windowed (-w): returns only when the server accepts connections. The <c>-o</c> override carries the port, listen_addresses
    /// (always <c>127.0.0.1</c>, plus the network IP when exposed: <c>-c</c> outranks postgresql.auto.conf, so this forces loopback even
    /// against a hand-edited <c>ALTER SYSTEM</c>) and the ssl trio when exposed (darling-network-endpoints). pg_ctl handles a stale
    /// postmaster.pid itself. A failed start surfaces the server log tail.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal async Task StartServerAsync(string binDirectory, NetworkPlan networkPlan, CancellationToken cancellationToken)
    {
        var exposed = networkPlan.Mode == NetworkMode.Exposed;
        var runtimeOptions = BuildServerRuntimeOptions(
            _config.Port,
            exposed ? networkPlan.ListenIp : null,
            exposed ? networkPlan.CertPath : null,
            exposed ? networkPlan.KeyPath : null);

        _logger.LogInformation(
            "Starting managed Postgres (listen_addresses={Listen}, ssl={Ssl}, port {Port}, log: {Log})",
            BuildListenAddresses(exposed ? networkPlan.ListenIp : null),
            exposed ? "on" : "off",
            _config.Port, _serverLogPath);

        /* #1652: on clusters that grew a large pre-rotation pg.log, roll it aside ONCE so the
           legacy file stays bounded too. Going forward the v6 logging collector owns the server
           log and pg.log gains only pg_ctl chatter + pre-collector startup lines. Runs while the
           server is down (this method only runs when nothing is listening), so nothing holds the file. */
        CapLegacyServerLog(_serverLogPath, LegacyServerLogCapBytes, _logger);

        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
        var exitCode = await RunDetachingToolAsync(
            pgCtl,
            $"-D \"{_dataDirectory}\" -o \"{runtimeOptions}\" -l \"{_serverLogPath}\" -w -t {PgCtlWaitSeconds} start",
            s_pgCtlTimeout,
            cancellationToken);

        if (exitCode != 0)
        {
            /* #11691: pg_ctl's -w wait ending is not the postmaster ending. After an unclean shutdown the store's crash
               recovery (a data-directory fsync, then redo) can outlast the 60 s wait by half an hour, and the postmaster
               pg_ctl left behind is still working toward ready. Giving up here stopped collection for good and left that
               postmaster running with nothing to stop it. While the postmaster named by postmaster.pid is alive and
               still starting, this process owns it and waits for it. No live starting postmaster: the failure below, as before. */
            if (await WaitForRecoveringPostmasterAsync(
                    _dataDirectory, _serverLogPath, _logger, PgCtlWaitSeconds, TestOnlyRecoveryPollInterval, TestOnlyRecoveryLogInterval,
                    owned =>
                    {
                        _startedByThisProcess = owned;
                        if (owned)
                        {
                            /* Recorded before the wait, which can run for half an hour: a service that dies in it leaves this postmaster (#12009). */
                            RecordOwnedPostmaster();
                        }
                    },
                    cancellationToken))
            {
                _logger.LogInformation("Managed Postgres started");
                return;
            }

            var message = BuildStartFailureMessage(exitCode, pgCtl, _dataDirectory, ReadServerLogTail());
            var interrupted = InterruptedRuntimeUpdateHint(_runtimeRoot);
            if (interrupted is not null)
            {
                _logger.LogError("pg_ctl start failed while a runtime update is unfinished.{Hint}", interrupted);
                message += interrupted;
            }

            throw new InvalidOperationException(message);
        }

        _logger.LogInformation("Managed Postgres started");
    }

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

    /// <summary>
    /// Idempotent self-signed server cert for store TLS verify-full (D6): reuse the existing PEM pair ONLY if it loads AND its SAN still
    /// covers <paramref name="listenIp"/> (delete both to rotate), else generate a ~10-year cert with an iPAddress SAN (for verify-full by IP)
    /// and a dnsName SAN (the machine hostname, for listen=0.0.0.0 or connecting by name). Regenerating on an UNREADABLE cert avoids failing
    /// an <c>ssl=on</c> start dead. The private key is unencrypted PKCS#8 PEM (what postgres reads), hardened NON-interactive.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal void EnsureServerCertificate(IPAddress listenIp, string certPath, string keyPath)
    {
        var rootPath = RootCertificatePathFor(certPath);

        if (File.Exists(certPath) && File.Exists(keyPath))
        {
            try
            {
                using var existing = X509Certificate2.CreateFromPem(File.ReadAllText(certPath));
                if (CertificateSanCoversIp(existing, listenIp))
                {
                    /* Present + loads + the SAN covers this listen IP -> reuse (delete-to-rotate). Re-harden
                       the key every start (self-healing), same discipline as the credential files. */
                    TryHardenCredentialFile(keyPath, allowInteractiveRead: false);

                    /* #2117: a cert pair WITHOUT root.crt beside it is the legacy single self-signed
                       end-entity shape, whose critical CA=false Basic Constraints Windows' chain engine
                       refuses as its own trust anchor under Npgsql's Root Certificate custom-root trust —
                       verify-full with the printed cert fails on exactly the machines viewers run on.
                       Deliberately NOT auto-rotated: operators who worked around it via the OS trust
                       store have a WORKING setup a silent regeneration would break. Advise instead. */
                    if (!File.Exists(rootPath))
                    {
                        _logger.LogWarning(
                            "The store TLS cert at {Cert} is the legacy single self-signed shape — remote viewers using " +
                            "SSL Mode=VerifyFull with Root Certificate fail certificate-chain validation on Windows " +
                            "(#2117). To rotate to the fixed chain shape: stop the service, delete {Cert} and {Key}, " +
                            "start the service, then re-run --print-viewer-connection and redistribute the new root " +
                            "certificate to viewer machines. Viewers that imported the old cert into the OS trust " +
                            "store keep working until you rotate.",
                            certPath, certPath, keyPath);
                    }

                    return;
                }

                _logger.LogInformation(
                    "Regenerating the store TLS cert: the existing cert's SAN does not cover the current listen IP {Ip} (a listen change needs a fresh cert for verify-full).",
                    listenIp);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    "Regenerating the store TLS cert: the existing {Cert} could not be read ({Message}) — an unreadable cert would fail-dead an ssl=on start.",
                    certPath, ex.Message);
            }

            /* Fall through to regenerate — overwrites the files (the service account owns them). */
        }

        /* #2117: a real two-cert chain — throwaway local CA signs the leaf, the CA key is discarded
           inside Create(), postgres serves leaf+CA, and root.crt is what the operator distributes.
           See StoreTlsCertificates for why the old single self-signed shape failed verify-full. */
        var generated = StoreTlsCertificates.Create(Environment.MachineName, listenIp, ServerCertValidityYears);

        File.WriteAllText(certPath, generated.ServerCertChainPem);
        File.WriteAllText(rootPath, generated.RootCertPem);

        /* The private key is created with the store's own ACL (replacing whatever file sat at the path), so it is
           never readable through the folder's inherited access; the check below confirms the result. */
        WriteHardenedText(keyPath, generated.ServerKeyPem);
        TryHardenCredentialFile(keyPath, allowInteractiveRead: false);

        _logger.LogInformation(
            "Generated the store TLS chain (CN/DNS SAN {Host}, IP SAN {Ip}, ~{Years}yr): leaf+CA at {Cert}, distributable root at {Root}",
            Environment.MachineName, listenIp, ServerCertValidityYears, certPath, rootPath);
    }

    private static readonly HashSet<string> PgHbaKeywords = new(StringComparer.Ordinal) { "all", "sameuser", "samerole", "samegroup", "replication" };

    /// <summary>
    /// #5654: runs the network reconcile again after the role provisioning that follows the bootstrap, when the first pass left the alert
    /// sources pg_hba line out because <c>darling_alert_sources</c> had extra members. Provisioning revokes the extras it can. Never throws.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal async Task ReconcileNetworkAfterRoleProvisioningAsync(CancellationToken cancellationToken)
    {
        if (_alertSourceLineRerun is not { } rerun)
        {
            return;
        }

        _alertSourceLineRerun = null;
        await ReconcileNetworkAsync(rerun.BinDirectory, rerun.Plan, rerun.OwnerConnectionString, cancellationToken);
    }

    /// <summary>
    /// Reconciles the LIVE server's network access to <paramref name="plan"/> (D5), symmetric and fail-closed: rewrites the pg_hba marked block,
    /// reloads (exit-checked), verifies the rule took via <c>pg_hba_file_rules</c> (a reload returns 0 for mere SIGHUP delivery even if a
    /// malformed file is rejected), guards an ADOPTED server whose listen_addresses cannot change without a restart the service will not
    /// perform, and best-effort (dis)installs the firewall rule. NEVER throws, because a throw would abort the bootstrap, whose contract is
    /// throw => service exit.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task ReconcileNetworkAsync(
        string binDirectory, NetworkPlan plan, string ownerConnectionString, CancellationToken cancellationToken)
    {
        try
        {
            var exposed = plan.Mode == NetworkMode.Exposed;

            /* #5654: the +darling_alert_sources line admits every member of the group at any depth, so it is written only
               while those members are exactly the registered, marked source logins. Any other member (one the provisioning
               step could not revoke, or one that could not be read) leaves the line out, and the rest of the block stays. */
            _alertSourceLineRerun = null;
            IReadOnlyList<string> leftOut = Array.Empty<string>();
            if (exposed && plan.Roles!.Contains(AlertSourcesNetworkToken, StringComparer.Ordinal))
            {
                var fullPlan = plan;
                IReadOnlyList<string>? extras;
                try
                {
                    await using var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.WithApplicationName(
                        DarlingStoreConnection.PinSessionTimeZoneUtc(ownerConnectionString), ServiceApplicationName));
                    await connection.OpenAsync(cancellationToken);
                    extras = await DarlingManagedRoles.ReadAlertSourceGroupExtrasAsync(connection, cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogWarning("Could not read the members of {Group} ({Message}), so the pg_hba line for alert sources is left out on this start.",
                        DarlingManagedRoles.AlertSourceGroupRoleName, ex.Message);
                    extras = null;
                }

                if (extras is { Count: > 0 })
                {
                    _logger.LogWarning(
                        "The pg_hba line for alert sources is left out: {Group} also has these members, directly or through a source login, which are not registered alert source logins and could not be revoked: {Roles}. Revoke them as a superuser; the next start checks again.",
                        DarlingManagedRoles.AlertSourceGroupRoleName, string.Join(", ", extras));
                    _alertSourceLineRerun = (binDirectory, fullPlan, ownerConnectionString);
                }

                plan = plan with { Roles = AdmittedNetworkRoles(plan.Roles!, extras) };
                leftOut = fullPlan.Roles!.Where(role => !plan.Roles!.Contains(role, StringComparer.Ordinal)).ToArray();
            }

            var desiredLine = exposed ? BuildNetworkPgHbaLines(plan.Roles!, plan.Cidr!) : null;

            var hbaPath = Path.Combine(_dataDirectory, "pg_hba.conf");
            if (!File.Exists(hbaPath))
            {
                if (exposed)
                {
                    _logger.LogWarning("pg_hba.conf not found at {Path} — cannot apply the network access rule", hbaPath);
                }

                return;
            }

            var current = await File.ReadAllTextAsync(hbaPath, cancellationToken);

            /* Byte-for-byte today's behavior: a never-exposed store (no managed block) that is not being
               exposed needs NO reconcile — do not even normalize/rewrite pg_hba (ReconcilePgHba would trim
               CRLF + trailing blanks and trigger a spurious write + reload + verify + firewall spawn on a
               store the operator never opted into). A disable EDGE (marker still present) or an exposure to
               apply (desiredLine non-null) both return true and run the full reconcile below. */
            if (!NeedsPgHbaReconcile(current, desiredLine))
            {
                return;
            }

            var updated = ReconcilePgHba(current, desiredLine);
            var changed = !string.Equals(current, updated, StringComparison.Ordinal);
            if (changed)
            {
                await File.WriteAllTextAsync(hbaPath, updated, cancellationToken);
                var reloadPgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
                var (reloadCode, reloadOutput) = await RunToolAsync(
                    reloadPgCtl,
                    $"reload -D \"{_dataDirectory}\"",
                    s_statusTimeout,
                    cancellationToken);
                if (reloadCode != 0)
                {
                    _logger.LogCritical(
                        "pg_ctl reload failed (exit {ExitCode}, {ExitCodeMeaning}) after updating pg_hba.conf — the network access change may not be live: {Output}{Diagnosis}",
                        reloadCode,
                        DarlingToolExitCode.Describe(reloadCode),
                        DarlingToolExitCode.FormatOutput(reloadOutput, reloadCode),
                        DarlingToolExitCode.Diagnose(reloadCode, reloadPgCtl));
                }
            }

            /* Verify the live rules match intent (reload can report success on a rejected malformed file). */
            await VerifyPgHbaAsync(ownerConnectionString, plan, leftOut, changed, cancellationToken);

            /* Adopted server: we did not start it, so the -o listen_addresses/ssl override never applied.
               If its live listener cannot satisfy the desired exposure, say so loud and do not claim exposed. */
            if (!_startedByThisProcess)
            {
                await GuardAdoptedListenAsync(ownerConnectionString, plan, cancellationToken);
            }

            /* Defense-in-depth firewall rule (the boundary is pg_hba + TLS). CHECKED, never written (#1771):
               an exposed store reports a missing rule, and a disable EDGE (we just removed the block) reports
               the now-stale rule, each naming the elevated command. A store that was never exposed touches the
               firewall not at all (the early return above). */
            await CheckStoreFirewallAsync(exposed, exposed ? plan.Cidr : null, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            /* Shutdown mid-reconcile — the store still runs loopback-safe; nothing to clean up. */
        }
        catch (Exception ex)
        {
            /* Round 4 #3: never let a network reconcile failure abort the bootstrap. */
            _logger.LogCritical(ex, 
                "Store network reconcile failed ({Message}) — the store keeps running; verify pg_hba.conf / listen_addresses by hand.",
                ex.Message);
        }
    }

    /// <summary>
    /// Runs a PowerShell command with captured, interleaved stdout+stderr and a timeout. <c>internal</c> so the elevated
    /// <c>--configure-firewall</c> verb and the runtime check (<see cref="DarlingFirewallCheck"/>) share it. <paramref name="timeout"/>
    /// defaults to <see cref="s_statusTimeout"/>. A token already cancelled at the call throws before powershell.exe starts (see
    /// <see cref="RunToolAsync"/>).
    /// </summary>
    internal static async Task<(int ExitCode, string Output)> RunPowerShellAsync(
        string command, CancellationToken cancellationToken, TimeSpan? timeout = null)
    {
        /* WaitForExitAsync does not check its token for a child that has already exited, so a cancellation
           that came before this call is checked here, before anything starts. A cancelled caller now fails
           the same way whether its child is instant or slow. */
        cancellationToken.ThrowIfCancellationRequested();

        /* Full path (not the bare name) — avoid a PATH/CWD hijack of "powershell.exe", matching the house
           style of full-pathing every PG tool. */
        var powershellPath = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.System), "WindowsPowerShell", "v1.0", "powershell.exe");

        using var process = new Process();
        process.StartInfo = new ProcessStartInfo
        {
            FileName = powershellPath,
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        process.StartInfo.ArgumentList.Add("-NoProfile");
        process.StartInfo.ArgumentList.Add("-NonInteractive");
        process.StartInfo.ArgumentList.Add("-Command");
        process.StartInfo.ArgumentList.Add(command);

        var output = new StringBuilder();
        var outputLock = new object();
        process.OutputDataReceived += (_, e) => { if (e.Data is not null) { lock (outputLock) { output.AppendLine(e.Data); } } };
        process.ErrorDataReceived += (_, e) => { if (e.Data is not null) { lock (outputLock) { output.AppendLine(e.Data); } } };

        if (!process.Start())
        {
            return (-1, "could not start powershell.exe");
        }

        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutSource.CancelAfter(timeout ?? s_statusTimeout);
        try
        {
            await process.WaitForExitAsync(timeoutSource.Token);
        }
        catch (OperationCanceledException)
        {
            /* The status text keeps its "timed out:" shape, so a tree kill that fell short is not added to it. */
            _ = KillTreeAfterWait(process, killTree: null);

            cancellationToken.ThrowIfCancellationRequested();
            string soFar;
            lock (outputLock) { soFar = output.ToString().Trim(); }
            return (-1, $"timed out: {soFar}");
        }

        lock (outputLock)
        {
            return (process.ExitCode, output.ToString().Trim());
        }
    }

    /// <summary>
    /// Runs one PG tool with captured, interleaved stdout+stderr and a hard timeout. The service's stopping token cancels a bootstrap
    /// mid-flight, and the shutdown stop path passes CancellationToken.None because its token is already cancelled.
    ///
    /// <para><paramref name="environment"/> carries per-invocation variables such as <c>PGPASSFILE</c> for the store-upgrade path (#1706).
    /// <c>internal</c> so <see cref="DarlingStoreUpgrade"/> does not grow a second runner.</para>
    ///
    /// <para>A token already cancelled at the call throws <see cref="OperationCanceledException"/> before anything starts, because the wait on
    /// an already-exited child does not look at its token. Cleanup that runs while a cancellation unwinds therefore passes
    /// <c>CancellationToken.None</c> or a fresh timeout token.</para>
    ///
    /// <para>After a cancelled or timed-out wait the child's tree is killed through <see cref="KillTreeAfterWait"/>, so a failed kill never
    /// replaces the cancellation or timeout (#10880). <paramref name="killTree"/> stands in for it in tests.</para>
    /// </summary>
    internal static async Task<(int ExitCode, string Output)> RunToolAsync(
        string exePath,
        string arguments,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        IReadOnlyDictionary<string, string>? environment = null,
        string? workingDirectory = null,
        Action<Process>? killTree = null)
    {
        /* WaitForExitAsync does not check its token for a child that has already exited, so a cancellation
           that came before this call is checked here, before anything starts. A cancelled caller now fails
           the same way whether its child is instant or slow. */
        cancellationToken.ThrowIfCancellationRequested();

        if (!File.Exists(exePath))
        {
            throw new InvalidOperationException(
                $"{exePath} is missing — the pg-runtime directory is incomplete. Rebuild pg-runtime.zip with " +
                "Darling\\tools\\fetch-pg-runtime.ps1 and redeploy (deleting the pg-runtime directory makes the " +
                "service re-extract the zip on its next start).");
        }

        using var process = new Process();
        process.StartInfo = new ProcessStartInfo
        {
            FileName = exePath,
            Arguments = arguments,
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };

        ApplyProcessEnvironment(process.StartInfo, environment, workingDirectory);

        var output = new StringBuilder();
        var outputLock = new object();
        process.OutputDataReceived += (_, e) =>
        {
            if (e.Data is not null)
            {
                lock (outputLock) { output.AppendLine(e.Data); }
            }
        };
        process.ErrorDataReceived += (_, e) =>
        {
            if (e.Data is not null)
            {
                lock (outputLock) { output.AppendLine(e.Data); }
            }
        };

        if (!process.Start())
        {
            throw new InvalidOperationException($"Could not start {exePath}.");
        }

        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutSource.CancelAfter(timeout);
        try
        {
            await process.WaitForExitAsync(timeoutSource.Token);
        }
        catch (OperationCanceledException)
        {
            var killFellShort = KillTreeAfterWait(process, killTree);

            cancellationToken.ThrowIfCancellationRequested();

            string capturedSoFar;
            lock (outputLock) { capturedSoFar = output.ToString().Trim(); }
            throw new TimeoutException(
                $"{Path.GetFileName(exePath)} {arguments} did not finish within {timeout.TotalSeconds:0}s.{KillFellShortNote(killFellShort)} Output so far:\n{capturedSoFar}");
        }

        lock (outputLock)
        {
            return (process.ExitCode, output.ToString().Trim());
        }
    }

    /// <summary>
    /// Runs the ONE tool whose spawned server outlives it, pg_ctl start, with NO output redirection, waiting on process exit alone.
    /// Redirecting hangs on SUCCESS: the postmaster inherits the pipe write-ends for its lifetime, and
    /// <see cref="Process.WaitForExitAsync(CancellationToken)"/> waits for redirected output to drain (dotnet/runtime#42556). The caller
    /// surfaces the -l server log through <see cref="ReadServerLogTail"/>. initdb and pg_ctl stop/status stay on <see cref="RunToolAsync"/>.
    ///
    /// <para>pg_upgrade rides this runner too (#1706), because it starts each cluster's postmaster through pg_ctl. Its diagnostics come from
    /// the log files it writes under the new data directory. The early cancelled-token check, tree kill and <paramref name="killTree"/>
    /// stand-in match <see cref="RunToolAsync"/>.</para>
    /// </summary>
    internal static async Task<int> RunDetachingToolAsync(
        string exePath,
        string arguments,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        IReadOnlyDictionary<string, string>? environment = null,
        string? workingDirectory = null,
        Action<Process>? killTree = null)
    {
        /* WaitForExitAsync does not check its token for a child that has already exited, so a cancellation
           that came before this call is checked here, before anything starts. A cancelled caller now fails
           the same way whether its child is instant or slow. */
        cancellationToken.ThrowIfCancellationRequested();

        if (!File.Exists(exePath))
        {
            throw new InvalidOperationException(
                $"{exePath} is missing — the pg-runtime directory is incomplete. Rebuild pg-runtime.zip with " +
                "Darling\\tools\\fetch-pg-runtime.ps1 and redeploy (deleting the pg-runtime directory makes the " +
                "service re-extract the zip on its next start).");
        }

        using var process = new Process();
        process.StartInfo = new ProcessStartInfo
        {
            FileName = exePath,
            Arguments = arguments,
            UseShellExecute = false,
            CreateNoWindow = true,
        };

        ApplyProcessEnvironment(process.StartInfo, environment, workingDirectory);

        if (!process.Start())
        {
            throw new InvalidOperationException($"Could not start {exePath}.");
        }

        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutSource.CancelAfter(timeout);
        try
        {
            await process.WaitForExitAsync(timeoutSource.Token);
        }
        catch (OperationCanceledException)
        {
            /* A start stuck past pg_ctl's own -w -t budget is a real failure; the tree kill
               reaps the half-started postmaster while it is still pg_ctl's child. */
            var killFellShort = KillTreeAfterWait(process, killTree);

            cancellationToken.ThrowIfCancellationRequested();
            throw new TimeoutException(
                $"{Path.GetFileName(exePath)} {arguments} did not finish within {timeout.TotalSeconds:0}s.{KillFellShortNote(killFellShort)}");
        }

        return process.ExitCode;
    }
}
