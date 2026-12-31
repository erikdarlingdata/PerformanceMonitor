/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One row of the servers table. A class, not a record: the favorite star and freshness dot update in place on the refresh
/// timers without resetting the list's selection. Equality is by reference, which every consumer relies on.
/// </summary>
public sealed class DarlingServer : INotifyPropertyChanged
{
    /// <param name="engineKind"><c>servers.engine_kind</c> (#2530), or null for a row no connect has stamped. Defaulted so test fakes keep compiling.</param>
    /// <param name="engineEdition"><c>servers.sql_engine_edition</c>. A PostgreSQL target's edition is 0, which the edition axis reads as "no claim".</param>
    /// <param name="postgresMajorVersion"><c>servers.postgres_major_version</c> (V100), defaulted like <paramref name="engineKind"/>.</param>
    /// <param name="registeredAt"><c>servers.created_date</c> (#3967), defaulted like <paramref name="engineKind"/>. Null before the first connect.</param>
    public DarlingServer(
        int serverId,
        string serverName,
        string displayName,
        bool isEnabled,
        int? sqlMajorVersion,
        decimal monthlyCostUsd = 0,
        string? engineKind = null,
        int engineEdition = CollectorEngineCapability.UnknownEngineEdition,
        int? postgresMajorVersion = null,
        DateTime? registeredAt = null)
    {
        ServerId = serverId;
        ServerName = serverName;
        DisplayName = displayName;
        IsEnabled = isEnabled;
        SqlMajorVersion = sqlMajorVersion;
        MonthlyCostUsd = monthlyCostUsd;
        EngineKind = engineKind;
        EngineEdition = engineEdition;
        PostgresMajorVersion = postgresMajorVersion;
        RegisteredAt = registeredAt;
    }

    public int ServerId { get; }
    public string ServerName { get; }
    public string DisplayName { get; }

    /// <summary>What a screen reader announces for a server in a list or drop-down box (the item's text is the item's name in UI
    /// Automation): its name there, not the type name ("PerformanceMonitor.Darling.Viewer.DarlingServer").</summary>
    public override string ToString() => PickerName;

    /// <summary>The server's name in a server picker (#14110): its display name, with its address when another server in the list it was
    /// read with has that name too (<see cref="NameApart"/>).</summary>
    public string PickerName { get => field ?? DisplayName; private set; }

    /// <summary>Sets every <see cref="PickerName"/> of one list.</summary>
    internal static void NameApart(IReadOnlyList<DarlingServer> servers)
    {
        var labels = ServerPickerLabels.Of(servers.Select(s => (s.DisplayName, s.ServerName)).ToList());
        for (var i = 0; i < servers.Count; i++)
        {
            servers[i].PickerName = labels[i];
        }
    }

    public bool IsEnabled { get; }

    /// <summary>The names of the OTHER enabled registrations that last reported the same machine identity as this one (#6351), empty
    /// when none or when the store predates the identity column. Worked out when the list is read, never stored. Settable like the
    /// sidebar overlay state: it is filled by a second read after the registry rows are built.</summary>
    public IReadOnlyList<string> SameMachineAs { get; set; } = Array.Empty<string>();

    /// <summary>True when an Azure resource id is stored for this server (#12299). Read in a second query by
    /// <c>AttachAzureResourceIdAsync</c>, because a store older than V390 has no column. The Overview card's CPU source needs it to tell a server
    /// whose Azure Monitor read has not landed from one with no resource id set.</summary>
    public bool HasAzureResourceId { get; set; }

    /// <summary>True for an Azure SQL Database server registered without a database name, whose CPU, waits and memory are those of its
    /// <c>master</c> database (#13667). Filled by <c>AttachMasterFiguresAsync</c>. A failed read leaves it false.</summary>
    public bool ShowsMasterFigures { get; set; }

    /// <summary>True when a Google resource name is stored for this server (#13213). Filled by <c>AttachGoogleResourceNameAsync</c>.</summary>
    public bool HasGoogleResourceName { get; set; }

    /// <summary>True for a Cloud SQL or AlloyDB PostgreSQL server.</summary>
    public bool IsGooglePostgres => MonitoredEngineKind.IsGooglePostgres(EngineKind);

    /// <summary>True for an Azure Database for PostgreSQL flexible server (#12299) or an Azure HorizonDB cluster.</summary>
    public bool IsAzurePostgres => MonitoredEngineKind.IsAzurePostgres(EngineKind);

    /// <summary>True for an Azure HorizonDB cluster, which only the host tells from a flexible server.</summary>
    public bool IsHorizonDb => IsAzurePostgres && AzureResourceSettings.IsHorizonDbServerName(ServerName);

    /// <summary>Amazon RDS and Web or Express edition, from <c>servers.is_aws_rds</c> (V225, #6894) and
    /// <c>servers.is_aws_rds_web_or_express</c> (V226, #6893). NULL, a store older than V225 and a failed read are all
    /// <see cref="AwsRdsKind.None"/>. Filled by a second read after the registry rows are built, like <see cref="SameMachineAs"/>.</summary>
    public AwsRdsKind AwsRdsKind { get; set; } = AwsRdsKind.None;

    /// <summary>Google Cloud SQL for SQL Server, from <c>servers.is_cloud_sql</c> (V411, #13192). NULL, an older store and a failed read are false.</summary>
    public bool IsCloudSql { get; set; }

    /// <summary>An Azure SQL logical server or managed instance (#13243), known by its host. Its cloud data needs <see cref="HasAzureResourceId"/>.</summary>
    public bool IsAzureSql => !IsPostgres && AzureResourceSettings.IsAzureSqlServerName(ServerName);

    /// <summary>The sidebar's details line (#6351): the address when another server has this display name (#14148), the version label, then
    /// the same-machine flag. Each is part of the row's text rather than a tooltip alone, so it is on the screen without hovering.</summary>
    public string SidebarDetail => string.Join(" | ", new[]
    {
        PickerName == DisplayName ? "" : ServerName,
        VersionLabel,
        SameMachineAs.Count == 0 ? "" : "same machine as " + string.Join(", ", SameMachineAs),
    }.Where(part => !string.IsNullOrEmpty(part)));

    /// <summary>The sidebar row's tooltip: the address, then what the same-machine flag means on a second line when there is one.</summary>
    public string SidebarTooltip => SameMachineAs.Count == 0
        ? ServerName
        : ServerName + "\nThis registration last reported the same machine as " + string.Join(", ", SameMachineAs)
          + ". An address can start reaching another machine (an availability group listener failing over, a DNS change). "
          + "An agent-scoped notification route on one registration does not cover the other.";

    public int? SqlMajorVersion { get; }
    public decimal MonthlyCostUsd { get; }

    /// <summary>The raw <c>servers.engine_kind</c> token, or null when the store makes no claim. Kept raw
    /// rather than decoded to an enum so an unrecognised token written by a NEWER service survives the trip
    /// to <see cref="EngineDescription"/>, which shows the operator the literal string to search for.</summary>
    public string? EngineKind { get; }

    /// <summary><c>servers.sql_engine_edition</c>; <see cref="CollectorEngineCapability.UnknownEngineEdition"/>
    /// when the probe has not run or the target has no such property (every PostgreSQL target).</summary>
    public int EngineEdition { get; }

    /// <summary>
    /// True only when the store says this target is PostgreSQL. Absence is not evidence, so a null or unrecognised token is
    /// false and the server keeps the SQL Server surface (#2530).
    /// </summary>
    public bool IsPostgres => MonitoredEngineKind.IsPostgres(EngineKind);

    /// <summary>The FinOps picker's text: <see cref="DisplayName"/>, with " (PostgreSQL)" after a PostgreSQL target's, as the web page's server list does.</summary>
    public string PickerLabel => FinOpsServerChoice.Label(this);

    /// <summary>
    /// True only when the store says this target is Amazon Aurora PostgreSQL. The Overview card's CPU row (#3267) reads it:
    /// instance CPU comes from Performance Insights, which <c>PgCpuUtilizationCollector.AppliesTo</c> gates to Aurora.
    /// </summary>
    public bool IsAurora => MonitoredEngineKind.IsAurora(EngineKind);

    /// <summary>
    /// The engine label for the per-server header, or null when the store makes no claim. An unrecognised token renders raw,
    /// the string an operator would grep their store for.
    /// </summary>
    public string? EngineDescription =>
        !MonitoredEngineKind.IsKnown(EngineKind)
            ? (string.IsNullOrWhiteSpace(EngineKind) ? null : EngineKind.Trim())
            : MonitoredEngineKind.DescribeEngineKind(EngineKind, IsHorizonDb);

    /// <summary><c>servers.postgres_major_version</c> (V100, #2653) — the probed PostgreSQL major, or null
    /// on a SQL Server target (where it is not a fact about the server) and on a PostgreSQL target that has
    /// not reconnected since that rung. Read here so <see cref="VersionLabel"/> has the PostgreSQL
    /// vocabulary's own number to render instead of the SQL Server one.</summary>
    public int? PostgresMajorVersion { get; }

    /// <summary>
    /// "SQL Server 2022" / "PostgreSQL 18"-style label, empty when no version is known (#3145). Azure SQL Database reports
    /// major <c>12</c>, which the year table would call "SQL Server 2014", so editions 5 and 8 read by name.
    /// </summary>
    public string VersionLabel =>
        MonitoredEngineVersion.DescribeEngineVersion(EngineKind, SqlMajorVersion, PostgresMajorVersion, EngineEdition, IsHorizonDb);

    /// <summary>
    /// <c>servers.created_date</c>: the first successful connect, or null (#3967). Tells a server whose history retention
    /// has dropped (Offline) from one that has never collected, see <see cref="ServerSummaryItem.ClassifyFreshness(DateTime?, DateTime?, DateTime)"/>.
    /// </summary>
    public DateTime? RegisteredAt { get; }

    /// <summary>#8464: whether any collector has run against this server, a failed attempt included, from the registry read and refreshed
    /// by the status poll before <see cref="ApplyFreshness"/>. With no successful collection it tells a server the collectors reach and are
    /// refused by (Offline) from one no collector has reached yet (awaiting its first collection).</summary>
    public bool Attempted { get; set; }

    /// <summary>When the service's connect to this server first failed in the current outage (UTC), from <c>servers.connect_down_since</c>
    /// (#7590), or null while the last connect succeeded. Set by the status poll before <see cref="ApplyFreshness"/>; set, the server reads
    /// Offline at once with the reason "Server unreachable since ...".</summary>
    public DateTime? ConnectDownSince { get; set; }

    /// <summary>The last connect error the service logged for this server while <see cref="ConnectDownSince"/> is set (#7590).</summary>
    public string? LastConnectError { get; set; }

    /// <summary>When the service will try the connect again while <see cref="ConnectDownSince"/> is set (UTC), from <c>servers.next_connect_attempt</c> (#7590); Collection Health names it.</summary>
    public DateTime? NextConnectAttemptUtc { get; set; }

    // ── Runtime-only sidebar state (not from Postgres; drives the ported Lite server-row chrome) ──

    private bool _isFavorite;

    /// <summary>Whether the user pinned this server (from the viewer's registry, matched by server id). Drives the star.</summary>
    public bool IsFavorite
    {
        get => _isFavorite;
        set
        {
            if (_isFavorite != value)
            {
                _isFavorite = value;
                OnPropertyChanged(nameof(IsFavorite));
            }
        }
    }

    private bool? _isOnline;

    /// <summary>Freshness "reachability": true = fresh/stale (dot green/amber), false = offline (red), null = unknown.</summary>
    public bool? IsOnline
    {
        get => _isOnline;
        set
        {
            if (_isOnline != value)
            {
                _isOnline = value;
                OnPropertyChanged(nameof(IsOnline));
                RaiseDotChanged();
            }
        }
    }

    private bool _collectionStale;

    /// <summary>Warning (amber) state: the newest collection has lagged past
    /// <see cref="ServerHealthThresholds.StaleThreshold"/>. Freshness only, and named for it — a collector that
    /// is failing is a different axis, reported by the Collection Health tab (#3098).</summary>
    public bool CollectionStale
    {
        get => _collectionStale;
        set
        {
            if (_collectionStale != value)
            {
                _collectionStale = value;
                OnPropertyChanged(nameof(CollectionStale));
                RaiseDotChanged();
            }
        }
    }

    private bool _awaitingFirstCollection;

    /// <summary>
    /// True when no collection has ever landed for this server: the service has not reached it yet, not a dead one (#2473).
    /// Keeps the dot and the Overview card agreeing on "Awaiting first collection".
    /// </summary>
    public bool AwaitingFirstCollection
    {
        get => _awaitingFirstCollection;
        set
        {
            if (_awaitingFirstCollection != value)
            {
                _awaitingFirstCollection = value;
                OnPropertyChanged(nameof(AwaitingFirstCollection));
                RaiseDotChanged();
            }
        }
    }

    /// <summary>Takes the dot back to the unclassified grey. The status pass calls this when its freshness read fails:
    /// nothing was learned about this server this tick, so the last tick's answer must not keep standing as if it were
    /// current.</summary>
    public void ClearFreshness()
    {
        IsOnline = null;
        CollectionStale = false;
        AwaitingFirstCollection = false;
    }

    /// <summary>
    /// The sidebar row's status as a value, the same <see cref="ServerCollectionStatus"/> the Overview card renders (#2473).
    /// Both read <see cref="ServerCollectionStatusRules.Classify"/>, so the two cannot disagree about one server (#2429).
    /// </summary>
    public ServerCollectionStatus CardStatus =>
        ServerCollectionStatusRules.Classify(IsOnline, CollectionStale, AwaitingFirstCollection);

    /// <summary>
    /// Sidebar status-dot vocabulary, the same words as the Overview card's <c>StatusDisplay</c>. They are the <c>DataTrigger</c> values
    /// MainWindow.xaml keys the Ellipse fill off (a state with no trigger falls to muted grey), pinned by <c>ViewerSidebarDotRendersTheCardStatusTests</c>.
    /// </summary>
    public string DotStatus => CardStatus.Word();

    /// <summary>
    /// The sidebar dot's ToolTip (#2422): the first line is <see cref="ServerCollectionStatusRules.Headline"/>, the second names
    /// the axis (a collection answer, not a live ping as in Lite), the third the gesture (<c>ServerList_MouseDoubleClick</c> opens the tab).
    /// </summary>
    public string DotTooltip => !IsEnabled
        ? string.Join(
            "\n",
            DisplayName,
            "Collection is disabled for this server",
            "The service does not collect from a disabled server, so its silence is not an outage.",
            DotTooltipAction)
        : ConnectDownSince.HasValue
        ? string.Join(
            "\n",
            DisplayName,
            ServerCollectionStatus.Offline.Headline(),
            ServerHealthClassifier.UnreachableReason(ConnectDownSince.Value, LastConnectError),
            DotTooltipAction)
        : string.Join(
            "\n",
            DisplayName,
            CardStatus.Headline(),
            "Darling has no live ping: this is how old the newest collection is, not a connection check.",
            DotTooltipAction);

    /// <summary>The tooltip's last line: the gesture the sidebar supports whether it shows rows or only dots, so it names no row.</summary>
    private const string DotTooltipAction = "Double-click to open this server's tab";

    /// <summary>Raises the change notifications for everything derived from the three status flags. One
    /// helper rather than three call sites per setter: <see cref="DotTooltip"/> was added after
    /// <see cref="DotStatus"/>, and a derived member that a setter forgets to announce is a dot that stops
    /// updating in place — silent, and only visible on a list refresh.</summary>
    private void RaiseDotChanged()
    {
        OnPropertyChanged(nameof(CardStatus));
        OnPropertyChanged(nameof(DotStatus));
        OnPropertyChanged(nameof(DotTooltip));
    }

    /// <summary>
    /// Sets the dot from the freshness classification the Overview cards use (<see cref="ServerSummaryItem.ClassifyFreshness"/>)
    /// through <see cref="ServerCollectionStatusRules.FlagsFor"/>. Both instants are UTC (#2473).
    /// </summary>
    public void ApplyFreshness(DateTime? lastCollectionUtc, DateTime nowUtc)
    {
        /* A disabled server collects nothing by the operator's choice, so the age of its newest collection says nothing about its
           health: the freshness ladder would call it Offline for as long as it stays disabled. Its dot is the unclassified grey, and
           DotTooltip says why. */
        if (!IsEnabled)
        {
            IsOnline = null;
            RaiseDotChanged();
            CollectionStale = false;
            AwaitingFirstCollection = false;
            return;
        }

        /* #7590: a collection newer than the first failed connect proves a later connect worked, so the flag (whose clearing write the service may
           have lost) stops counting here, before the dot, the tooltip, the tab header and Run all collectors now read it. */
        ConnectDownSince = ServerHealthClassifier.EffectiveConnectDownSince(lastCollectionUtc, ConnectDownSince);
        var flags = ServerCollectionStatusRules.FlagsFor(
            ServerSummaryItem.ClassifyFreshness(lastCollectionUtc, RegisteredAt, nowUtc, ConnectDownSince, Attempted));
        IsOnline = flags.IsOnline;
        RaiseDotChanged();
        CollectionStale = flags.CollectionStale;
        AwaitingFirstCollection = flags.AwaitingFirstCollection;
    }

    // ── Per-server alert "needs attention" badge state (from the polled alert history, ack-aware) ──
    // Set by MainWindow.UpdateServerAttention from the ServerAttentionDeriver output, gated through the
    // viewer-local ViewerAlertStateService (ack-until-worse). Drives the sidebar row badge, mirroring
    // Lite's per-tab alert badge.

    private int _attentionCount;
    private bool _attentionIsCritical;
    private string? _attentionTooltip;

    /// <summary>Active (unacknowledged, un-muted) alert count for this server; 0 hides the badge.</summary>
    public int AttentionCount => _attentionCount;

    /// <summary>True when the badge should show (there is at least one active alert to surface).</summary>
    public bool HasAttention => _attentionCount > 0;

    /// <summary>The badge count text, capped like Lite's tab badge ("99+" past 99).</summary>
    public string AttentionText => _attentionCount > 99
        ? "99+"
        : _attentionCount.ToString(CultureInfo.InvariantCulture);

    /// <summary>The badge's screen-reader name ("1 unread alert", "3 unread alerts"); the painted count alone is a bare number.</summary>
    public string AttentionAutomationName => PerformanceMonitor.Ui.UnreadAlertsName.For(_attentionCount);

    /// <summary>
    /// Badge severity vocabulary — "Critical" / "Warning" / "None" — so the sidebar row's DataTriggers colour
    /// the badge (ErrorBrush / WarningBrush) the same way Lite maps deadlock→red, else→orange-red.
    /// </summary>
    public string AttentionSeverity => _attentionCount <= 0
        ? "None"
        : (_attentionIsCritical ? "Critical" : "Warning");

    /// <summary>The badge tooltip: the metric breakdown for this server (empty when no attention).</summary>
    public string? AttentionTooltip => _attentionTooltip;

    /// <summary>
    /// Updates the sidebar alert badge in place (no list reset). Pass <paramref name="count"/> 0 to clear it
    /// (acknowledged / no alerts). Raises change notifications only when something actually changed.
    /// </summary>
    public void SetAttention(int count, bool isCritical, string? tooltip)
    {
        if (_attentionCount == count
            && _attentionIsCritical == isCritical
            && string.Equals(_attentionTooltip, tooltip, StringComparison.Ordinal))
        {
            return;
        }

        _attentionCount = count;
        _attentionIsCritical = isCritical;
        _attentionTooltip = tooltip;

        OnPropertyChanged(nameof(AttentionCount));
        OnPropertyChanged(nameof(HasAttention));
        OnPropertyChanged(nameof(AttentionText));
        OnPropertyChanged(nameof(AttentionAutomationName));
        OnPropertyChanged(nameof(AttentionSeverity));
        OnPropertyChanged(nameof(AttentionTooltip));
    }

    // ── Whole-server alert silence indicator (#2031) ──
    // Set by MainWindow's silenced-state refresh (riding the same alert poll that drives the badge) and
    // immediately by the Silence/Unsilence handlers. Drives the sidebar row's muted-bell glyph and the
    // context menu's Silence/Unsilence exclusivity.

    private bool _isSilenced;

    /// <summary>True when a whole-server alert silence (store-side mute rule) is active for this server.</summary>
    public bool IsSilenced => _isSilenced;

    /// <summary>Updates the silenced indicator in place; raises change notification only on a real flip.</summary>
    public void SetSilenced(bool silenced)
    {
        if (_isSilenced == silenced)
        {
            return;
        }

        _isSilenced = silenced;
        OnPropertyChanged(nameof(IsSilenced));
    }

    public event PropertyChangedEventHandler? PropertyChanged;

    private void OnPropertyChanged(string name) => PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(name));
}

/// <summary>
/// The viewer's reads of the Darling Postgres store: the server list here, the per-tab reads in the <c>ViewerDataService.*.cs</c>
/// partials. The SQL lives in public constants so tests can pin load-bearing clauses without a live Postgres.
/// Store timestamps are naive UTC, so DateTime parameters are sent as Kind.Unspecified: Npgsql 6+ maps Kind=Utc to timestamptz and throws against naive columns.
/// </summary>
public sealed partial class ViewerDataService : IAsyncDisposable
{
    /// <summary>
    /// The observed server registry. Its engine and version columns (#2530, #3145, #3967) drive the tab set (<see cref="ViewerPostgresTabs"/>).
    /// They are also read in <c>ManagedServersSql</c> (<c>ViewerDataService.MonitoredServers.cs</c>), which the sidebar uses on a
    /// seeded store, so a column added to only one query leaves real deployments on the SQL Server tab set.
    /// </summary>
    public const string ServersSql =
        "SELECT server_id, server_name, display_name, is_enabled, sql_major_version, COALESCE(monthly_cost_usd, 0), engine_kind, COALESCE(sql_engine_edition, 0), postgres_major_version, created_date FROM servers ORDER BY display_name";

    /// <summary>
    /// Does the connected role hold UPDATE on <c>config_alert_log</c>? True is the admin role, false the read-only viewer role.
    /// It outranks <c>connectAs</c>, which only picks a credential and does not apply in BYO mode.
    /// <para>The probe targets <c>config_alert_log</c> because #3450 grants the viewer INSERT on <c>config_mute_rules</c>, which would read
    /// "writable" while alert-dismiss still fails 42501. The viewer's column-level <c>UPDATE (dismissed)</c> is invisible to <c>has_table_privilege</c>.</para>
    /// </summary>
    public const string ReadOnlyProbeSql = "SELECT has_table_privilege('config_alert_log', 'UPDATE')";

    private readonly NpgsqlDataSource _dataSource;

    /// <summary>The store connection a saved password key belongs to (host, port and database), see
    /// <see cref="ViewerPasswordKey.StoreIdentityOf"/>.</summary>
    public string StoreConnectionIdentity { get; }

    /// <summary><see cref="GetStoreSchemaVersionAsync"/>'s result, cached per instance (one store connection) once the Queries
    /// grid's table-read gate (#3953) has probed it. A store upgraded mid-session keeps reading raw until the viewer
    /// reconnects, which errs toward raw, never toward a stale "table" claim.</summary>
    private int? _cachedStoreSchemaVersion;

    /// <summary>The fleet's server clocks for the alert-history reads (#4766), held between polls: see
    /// <see cref="ServerClockCache"/>. Per instance, like the store connection it reads.</summary>
    private readonly ServerClockCache _alertClocks;

    /// <param name="connectionString">The Postgres connection string (managed-derived or BYO from darling.json).</param>
    /// <param name="connectionTimeoutSeconds">
    /// The viewer's "Connection timeout" preference, applied as Npgsql's connect <c>Timeout</c> unless a BYO string already sets one.
    /// Null leaves the string untouched (Npgsql's 15s default).
    /// </param>
    public ViewerDataService(string connectionString, int? connectionTimeoutSeconds = null)
    {
        /* #6630: the store's search path comes from the ONE helper the service uses (set-if-absent, appended). */
        var effectiveConnectionString = DarlingStoreConnection.EnsureStoreSearchPath(connectionTimeoutSeconds is int seconds
            ? ApplyConnectionTimeout(connectionString, seconds)
            : connectionString);

        /* #3016: the read-deadline family and the fan-out bound both need the pool size this seat really
           gets, and the managed constant is only one of the two strings the viewer can be handed. Published
           from the EFFECTIVE string, here, because this is the line that decides how many permits exist —
           a call site could be added later that forgets, and there is nowhere else the two can be kept
           from disagreeing. */
        ViewerStorePool.Publish(effectiveConnectionString);

        /* #4479: the managed derivation already carries ApplicationName (ViewerSettings.BuiltApplicationName,
           set on the builder there, #9436); this is the BYO connection string's turn — set-if-absent, so an
           operator's own ApplicationName on a bring-your-own store wins. */
        _dataSource = PostgresTlsChainPolicy.CreateDataSource(
            DarlingStoreConnection.PinSessionTimeZoneUtc(NameStoreConnection(effectiveConnectionString)));
        StoreIsOnThisMachine = StoreHostIsLoopback(connectionString);
        StoreConnectionIdentity = ViewerPasswordKey.StoreIdentityOf(connectionString);
        _alertClocks = new ServerClockCache(ct => GetServerClocksAsync(serverId: null, ct), AlertClockLifetime);
    }

    /// <summary>
    /// The viewer's name with its build (#4479, #9436), set on the string only when it has no <c>ApplicationName</c> of its own.
    /// </summary>
    internal static string NameStoreConnection(string effectiveConnectionString) =>
        DarlingStoreConnection.WithApplicationName(effectiveConnectionString, ViewerSettings.BuiltApplicationName);

    /// <summary>
    /// Builds the data service, or says why the connection string is unusable. Npgsql's parse error can quote part of the string
    /// (a password with an unquoted semicolon) and the unhandled-exception log would write it, so the string is proved first with
    /// Npgsql's own construction step (opens nothing) and <paramref name="unusable"/> is <see cref="DarlingStoreConnection.DescribeParseFailure"/>'s text.
    /// A rejected string never reaches the constructor, so <see cref="ViewerStorePool.Publish"/> does not run.
    /// </summary>
    internal static bool TryCreate(
        string connectionString,
        int? connectionTimeoutSeconds,
        [NotNullWhen(true)] out ViewerDataService? dataService,
        out string unusable)
    {
        dataService = null;
        if (DarlingStoreConnection.TryDescribeParseFailure(connectionString) is { } parseFailure)
        {
            unusable = "postgres.connectionString could not be used: " + parseFailure;
            return false;
        }

        dataService = new ViewerDataService(connectionString, connectionTimeoutSeconds);
        unusable = string.Empty;
        return true;
    }

    /// <summary>
    /// Whether the store is reached over loopback, the best proxy for "the Darling service runs on this machine" (#2279): a DPAPI blob is
    /// <c>LocalMachine</c>-scoped, so a credential this viewer encrypts only decrypts here. A non-loopback store does not prove the
    /// viewer is remote (a BYO store on another host with a local service is real), so #2279 warns rather than refuses.
    /// </summary>
    public bool StoreIsOnThisMachine { get; }

    /// <summary>
    /// True when a store connection string names a loopback host, or none (#2279). Uses the base <see cref="DbConnectionStringBuilder"/>
    /// for the reason on <see cref="ApplyConnectionTimeout"/>. An omitted host counts as loopback because Npgsql defaults to localhost.
    /// </summary>
    internal static bool StoreHostIsLoopback(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return true;
        }

        string? host = null;
        try
        {
            var builder = new DbConnectionStringBuilder { ConnectionString = connectionString };
            if (builder.ContainsKey("Host"))
            {
                host = builder["Host"]?.ToString();
            }
            else if (builder.ContainsKey("Server"))
            {
                host = builder["Server"]?.ToString();
            }
        }
        catch (ArgumentException)
        {
            /* An unparseable string is not evidence the store is remote, and this decides only whether to show
               a hint — so fail toward silence rather than toward a warning nobody can act on. */
            return true;
        }

        if (string.IsNullOrWhiteSpace(host))
        {
            return true;
        }

        var trimmed = host.Trim();
        return trimmed.Equals("127.0.0.1", StringComparison.Ordinal)
            || trimmed.Equals("::1", StringComparison.Ordinal)
            || trimmed.Equals("localhost", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Applies the connect-timeout preference only when the string has no <c>Timeout</c>, so a BYO string's explicit value wins.
    /// <paramref name="timeoutSeconds"/> is Npgsql's connect timeout (the caller clamps it to 5-60). Detection uses the base
    /// <see cref="DbConnectionStringBuilder"/>, whose <c>ContainsKey</c> reflects only present keys (Npgsql's answers for every known keyword).
    /// The value is appended, not round-tripped, because the base builder's writer erases an explicitly empty keyword (#4285, see <see cref="DarlingStoreConnection"/>).
    /// </summary>
    internal static string ApplyConnectionTimeout(string connectionString, int timeoutSeconds)
    {
        var builder = new DbConnectionStringBuilder { ConnectionString = connectionString };
        if (!builder.ContainsKey("Timeout"))
        {
            return connectionString + ";Timeout=" + timeoutSeconds.ToString(CultureInfo.InvariantCulture);
        }

        return connectionString;
    }

    /// <summary>
    /// True when the connected role cannot write the operator-config tables. Set by <see cref="DetectReadOnlyAsync"/>.
    /// False (writable) until probed, then true if the probe cannot run.
    /// </summary>
    public bool IsReadOnly { get; private set; }

    /// <summary>
    /// Runs <see cref="ReadOnlyProbeSql"/> once after connect and records <see cref="IsReadOnly"/>. A probe that throws fails safe to
    /// read-only so the UI hides writes. The reactive 42501 catch in the write paths is the backstop.
    /// </summary>
    public async Task<bool> DetectReadOnlyAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = _dataSource.CreateCommand(ReadOnlyProbeSql);
            command.CommandTimeout = ViewerCommandDeadlines.ConnectGateSeconds;
            var canInsert = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
            IsReadOnly = canInsert is not true;
        }
        catch (Exception ex) when (IsConnectionFailure(ex))
        {
            /* Finding B3: a failure to REACH the store is not a read-only seat — surface it as unreachable so
               the shell shows the "is the service running?" message instead of hiding every write affordance
               behind a false read-only verdict. */
            throw new ViewerStoreUnreachableException(ex);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A server RESPONSE we couldn't interpret (a permission quirk, a missing table on a
               mis-provisioned store, a transient error) fails safe to read-only, so the UI hides writes
               rather than dead-clicking into a permission error. */
            IsReadOnly = true;
        }

        return IsReadOnly;
    }

    /// <summary>
    /// Opens one real connection to prove the store is reachable, so the shell can tell an unreachable store from a read-only seat
    /// (finding B3). A connection-level failure becomes <see cref="ViewerStoreUnreachableException"/>. A server that responds, even
    /// to refuse authentication, is reachable and the error propagates. The <see cref="NpgsqlDataSource"/> is lazy, so this is the first connect.
    /// </summary>
    public async Task EnsureStoreReachableAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
        }
        catch (Exception ex) when (IsConnectionFailure(ex))
        {
            throw new ViewerStoreUnreachableException(ex);
        }
    }

    /// <summary>
    /// True when <paramref name="ex"/> is a failure to reach Postgres rather than a server response. A response is a
    /// <see cref="PostgresException"/> (it carries a SQLSTATE) (finding B3). 57P03 counts as unreachable: PostgreSQL sends it
    /// while it starts up, shuts down or recovers, and takes no connections until that ends.
    /// </summary>
    internal static bool IsConnectionFailure(Exception ex) =>
        (ex is NpgsqlException and not PostgresException)
        || ex is PostgresException { SqlState: PostgresErrorCodes.CannotConnectNow }
        || ex is System.Net.Sockets.SocketException
        || ex is TimeoutException;

    public ValueTask DisposeAsync() => _dataSource.DisposeAsync();
}

/// <summary>
/// A write was attempted on a read-only Darling connection. Thrown by the write paths on Postgres 42501 when
/// <see cref="ViewerDataService.IsReadOnly"/> gating did not hide the affordance first (the probe and the live grants disagree).
/// </summary>
public sealed class ViewerReadOnlyException : Exception
{
    /// <summary>
    /// How to get a write-capable login, per way a Viewer reaches its store (#7077). Shared by every write that throws the
    /// exception, so it names no single operation. <c>postgres.connectAs</c> is ignored on a BYO store.
    /// </summary>
    internal const string HowToConnectAsAdmin =
        "On the bundled store, set postgres.connectAs to \"admin\" in darling.json and restart the viewer. " +
        "On a viewer that reaches the service over the network, set postgres.network.role to \"admin\" on the " +
        "service host. Then restart the service and export the viewer config again. " +
        "On your own PostgreSQL, put an admin login in postgres.connectionString and restart the viewer.";

    public ViewerReadOnlyException(Exception innerException)
        : base(
            "This viewer is connected with a read-only store login, so it cannot save this change. " +
            HowToConnectAsAdmin,
            innerException)
    {
    }
}

/// <summary>
/// The store could not be reached at connect (a connection-level failure, not a server error response). Thrown by
/// <see cref="ViewerDataService.EnsureStoreReachableAsync"/> and as a backstop by <see cref="ViewerDataService.DetectReadOnlyAsync"/>,
/// so the shell says "is the service running?" and not "read-only seat" (finding B3).
/// </summary>
public sealed class ViewerStoreUnreachableException : Exception
{
    public ViewerStoreUnreachableException(Exception innerException)
        : base(
            "Can't reach the Darling store. Is the Darling service running? Check the postgres section of " +
            "darling.json (the host, port, and database must point at the running service's store). " +
            /* #2117: the swallowed detail cost a field operator hours — a TLS chain rejection, a wrong
               password, a pg_hba refusal, and a dead host all read identically without it. */
            $"Underlying error: {innerException?.Message?.Split('\n')[0].TrimEnd('\r') ?? "(none)"}",
            innerException)
    {
    }
}

/// <summary>
/// A control-plane write referenced a column or table the store has not migrated in yet (Postgres 42703 or 42P01). Thrown by the
/// write executors so the UI says "update the service" (finding B2). The connect gate (finding B1) normally blocks a skewed store first.
/// </summary>
public sealed class ViewerSchemaSkewException : Exception
{
    public ViewerSchemaSkewException(Exception innerException)
        : base(
            $"This viewer needs Darling store schema v{ViewerDataService.RequiredStoreSchemaVersion}, but the " +
            "store is missing an expected column or table. Update or restart the Darling service so it " +
            "migrates the store, then reopen the viewer.",
            innerException)
    {
    }
}
