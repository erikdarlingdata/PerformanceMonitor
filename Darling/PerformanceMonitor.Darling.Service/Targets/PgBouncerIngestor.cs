using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>Every PgBouncer address refused or failed, and at least one refused the login (#12844): PERMISSIONS.</summary>
internal sealed class PgBouncerLoginException(string message) : Exception(message);

/// <summary>What one PgBouncer run wrote, and the note its run log carries.</summary>
internal readonly record struct PgBouncerIngestOutcome(int Rows, string? Note, long StoreMs = 0);

/// <summary>
/// Stores what <see cref="PgBouncerConsole"/> reads into the three PgBouncer tables (#12844). The addresses are read at the
/// same time and stored in one COPY per table. Stored text and log text name "address N", never the host.
/// </summary>
internal sealed class PgBouncerIngestor
{
    private const string ConsoleDatabase = "pgbouncer";

    /// <summary>The cleaned length of a client's database, user, application and address.</summary>
    private const int MaxNameLength = 128;

    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    public PgBouncerIngestor(NpgsqlDataSource postgres, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
    }

    /// <summary>One address's answer. <see cref="Failure"/> is null when every command it was asked was answered.</summary>
    private sealed record Answer(string Address, int Place, PgBouncerReading Reading, PgBouncerStatus Status, string? Failure);

    public async Task<PgBouncerIngestOutcome> IngestPoolsAsync(
        int serverId, string storageName, IReadOnlyList<PgBouncerConsoleOptions> options, CancellationToken cancellationToken)
    {
        var answers = await ReadAllAsync(
            options, [PgBouncerCommand.Config, PgBouncerCommand.Databases, PgBouncerCommand.Pools], cancellationToken);

        var rows = new List<PgBouncerPoolsCollector.Row>();
        foreach (var answer in answers)
        {
            var config = answer.Failure is null ? answer.Reading.Results[PgBouncerCommand.Config].Rows : [];
            string? Setting(string key) => config.FirstOrDefault(r => r.GetText("key") == key)?.GetText("value");

            rows.Add(new PgBouncerPoolsCollector.Row(
                answer.Address,
                IsTotal: true,
                ConsoleStatus: StatusWord(answer.Status),
                ConsoleMessage: answer.Failure,
                Version: answer.Reading.Version,
                DefaultPoolSize: Number(Setting("default_pool_size")),
                MaxClientConn: Number(Setting("max_client_conn")),
                QueryWaitTimeoutSeconds: double.TryParse(
                    Setting("query_wait_timeout"), NumberStyles.Float, CultureInfo.InvariantCulture, out var timeout) ? timeout : null,
                SoReuseport: Number(Setting("so_reuseport")) is { } shared ? shared != 0 : null));

            if (answer.Failure is not null)
            {
                continue;
            }

            var databases = answer.Reading.Results[PgBouncerCommand.Databases].Rows
                .Where(r => r.GetText("name") is not null)
                .DistinctBy(r => r.GetText("name"))
                .ToDictionary(r => r.GetText("name")!, StringComparer.Ordinal);

            foreach (var pool in answer.Reading.Results[PgBouncerCommand.Pools].Rows)
            {
                var name = pool.GetText("database");
                if (name == ConsoleDatabase)
                {
                    continue;
                }

                var database = name is not null && databases.TryGetValue(name, out var found) ? found : null;
                rows.Add(new PgBouncerPoolsCollector.Row(
                    answer.Address,
                    IsTotal: false,
                    DatabaseName: Clean(name),
                    Username: Clean(pool.GetText("user")),
                    PoolMode: Clean(pool.GetText("pool_mode")),
                    ClientsActive: pool.GetLong("cl_active"),
                    ClientsWaiting: pool.GetLong("cl_waiting"),
                    MaxWaitUs: WaitUs(pool, "maxwait", "maxwait_us"),
                    ServersActive: pool.GetLong("sv_active"),
                    ServersIdle: pool.GetLong("sv_idle"),
                    ServersUsed: pool.GetLong("sv_used"),
                    ServersTested: pool.GetLong("sv_tested"),
                    ServersLogin: pool.GetLong("sv_login"),
                    BackendHost: Clean(database?.GetText("host")),
                    BackendPort: (int?)database?.GetLong("port"),
                    PoolSize: database?.GetLong("pool_size"),
                    Paused: database?.GetLong("paused") is { } paused ? paused != 0 : null));
            }
        }

        var store = new RdsStorePhase();
        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgBouncerPoolsCollector.Instance, _postgres, _logger, serverId, storageName, rows, "PgBouncer pool row(s)", "PgBouncer",
            cancellationToken));

        /* The total rows are stored first, so a run where nothing answered still shows why. */
        ThrowIfAllFailed(answers);
        return new PgBouncerIngestOutcome(written, Note(answers), store.ElapsedMs);
    }

    public async Task<PgBouncerIngestOutcome> IngestStatsAsync(
        int serverId, string storageName, IReadOnlyList<PgBouncerConsoleOptions> options, CancellationToken cancellationToken)
    {
        var answers = await ReadAllAsync(options, [PgBouncerCommand.Stats], cancellationToken);
        ThrowIfAllFailed(answers);

        var rows = answers
            .Where(a => a.Failure is null)
            .SelectMany(a => a.Reading.Results[PgBouncerCommand.Stats].Rows
                .Where(r => r.GetText("database") != ConsoleDatabase)
                .Select(r => new PgBouncerStatsCollector.Row(
                    a.Address,
                    Clean(r.GetText("database")),
                    r.GetLong("total_xact_count"),
                    r.GetLong("total_query_count"),
                    r.GetLong("total_server_assignment_count"),
                    r.GetLong("total_received"),
                    r.GetLong("total_sent"),
                    r.GetLong("total_xact_time"),
                    r.GetLong("total_query_time"),
                    r.GetLong("total_wait_time"),
                    r.GetLong("total_client_login_count"))))
            .ToList();

        var store = new RdsStorePhase();
        var written = rows.Count == 0 ? 0 : await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgBouncerStatsCollector.Instance, _postgres, _logger, serverId, storageName, rows, "PgBouncer stats row(s)", "PgBouncer",
            cancellationToken));

        return new PgBouncerIngestOutcome(written, Note(answers), store.ElapsedMs);
    }

    public async Task<PgBouncerIngestOutcome> IngestClientsAsync(
        int serverId, string storageName, IReadOnlyList<PgBouncerConsoleOptions> options, CancellationToken cancellationToken)
    {
        var answers = await ReadAllAsync(options, [PgBouncerCommand.Clients], cancellationToken);
        ThrowIfAllFailed(answers);

        var rows = new List<PgBouncerClientsCollector.Row>();
        foreach (var answer in answers.Where(a => a.Failure is null))
        {
            var result = answer.Reading.Results[PgBouncerCommand.Clients];
            var groups = result.Rows
                .Where(r => r.GetText("database") != ConsoleDatabase)
                .GroupBy(r => (
                    State: Clean(r.GetText("state")),
                    Database: Clean(r.GetText("database")),
                    User: Clean(r.GetText("user")),
                    Application: Clean(r.GetText("application_name")),
                    Address: Clean(r.GetText("addr"))))
                .Select(g => (g.Key, Clients: (long)g.Count(), MaxWaitUs: WaitsForServer(g.Key.State) ? g.Max(r => WaitUs(r, "wait", "wait_us")) : null))
                .OrderByDescending(g => g.Clients)
                .ThenBy(g => g.Key.State, StringComparer.Ordinal)
                .ThenBy(g => g.Key.Database, StringComparer.Ordinal)
                .ThenBy(g => g.Key.User, StringComparer.Ordinal)
                .ThenBy(g => g.Key.Application, StringComparer.Ordinal)
                .ThenBy(g => g.Key.Address, StringComparer.Ordinal)
                .ToList();

            if (groups.Count == 0)
            {
                /* Without this row a reader could not tell "no clients" from "not read". */
                rows.Add(new PgBouncerClientsCollector.Row(answer.Address, false, null, null, null, null, null, 0, null, 0, result.Truncated));
                continue;
            }

            rows.AddRange(groups.Take(PgConnectionStatsCollector.MaxGroups).Select(g => new PgBouncerClientsCollector.Row(
                answer.Address, false, g.Key.State, g.Key.Database, g.Key.User, g.Key.Application, g.Key.Address,
                g.Clients, g.MaxWaitUs, groups.Count, result.Truncated)));

            var rest = groups.Skip(PgConnectionStatsCollector.MaxGroups).ToList();
            if (rest.Count > 0)
            {
                rows.Add(new PgBouncerClientsCollector.Row(
                    answer.Address, true, null, null, null, null, null,
                    rest.Sum(g => g.Clients), rest.Max(g => g.MaxWaitUs), groups.Count, result.Truncated));
            }
        }

        var store = new RdsStorePhase();
        var written = rows.Count == 0 ? 0 : await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgBouncerClientsCollector.Instance, _postgres, _logger, serverId, storageName, rows, "PgBouncer client group(s)", "PgBouncer",
            cancellationToken));

        return new PgBouncerIngestOutcome(written, Note(answers), store.ElapsedMs);
    }

    /// <summary>In every other state SHOW CLIENTS counts <c>wait</c> from the start of the query, so it is the run time (admin.c, #13398).</summary>
    private static bool WaitsForServer(string? state) => state is "waiting" or "waiting_cancel_req";

    private static async Task<IReadOnlyList<Answer>> ReadAllAsync(
        IReadOnlyList<PgBouncerConsoleOptions> options, PgBouncerCommand[] commands, CancellationToken cancellationToken) =>
        await Task.WhenAll(options.Select(async (option, i) =>
        {
            var reading = await PgBouncerConsole.ReadAsync(option, commands, cancellationToken);
            var status = reading.Status;
            string? failure = null;

            if (status == PgBouncerStatus.Ok)
            {
                /* A SHOW the console refused, or never answered, fails the address. */
                var unanswered = commands.FirstOrDefault(
                    c => !reading.Results.TryGetValue(c, out var result) || result.Error is not null, PgBouncerCommand.Version);
                if (unanswered != PgBouncerCommand.Version)
                {
                    status = PgBouncerStatus.NoConsole;
                    failure = reading.Results.GetValueOrDefault(unanswered)?.Error ?? reading.Message;
                }
            }
            else
            {
                failure = reading.Message;
            }

            var listed = option.Host.Contains(':', StringComparison.Ordinal) ? "[" + option.Host + "]" : option.Host;
            var address = listed + ":" + option.Port.ToString(CultureInfo.InvariantCulture);
            return new Answer(address, i + 1, reading, status, failure is null ? null : Unnamed(failure, option, i + 1));
        }));

    /// <summary>The message with the address's host, and any IP address at its port, replaced by its place in the list.</summary>
    private static string Unnamed(string message, PgBouncerConsoleOptions option, int place)
    {
        var name = "address " + place.ToString(CultureInfo.InvariantCulture);
        var port = option.Port.ToString(CultureInfo.InvariantCulture);
        var cleaned = DarlingServerConnector.CleanServerText(message, 300) ?? "";
        cleaned = Regex.Replace(
            cleaned, @"(?<![\w.-])\[?" + Regex.Escape(option.Host) + @"\]?(?::" + port + @")?(?![\w-]|\.\w)", name, RegexOptions.IgnoreCase);
        return Regex.Replace(cleaned, @"\[?[0-9A-Fa-f]*[.:][0-9A-Fa-f.:]*\]?:" + port + @"(?!\d)", name);
    }

    private static void ThrowIfAllFailed(IReadOnlyList<Answer> answers)
    {
        if (answers.Any(a => a.Failure is null))
        {
            return;
        }

        var message = string.Join(" ", answers.Select(a => "address " + a.Place.ToString(CultureInfo.InvariantCulture) + ": " + a.Failure));
        if (answers.Any(a => a.Status == PgBouncerStatus.RefusedLogin))
        {
            throw new PgBouncerLoginException(message);
        }

        throw new InvalidOperationException(message);
    }

    private static string? Note(IReadOnlyList<Answer> answers)
    {
        var failed = answers.Where(a => a.Failure is not null).ToList();
        if (failed.Count == 0)
        {
            return null;
        }

        return string.Create(
            CultureInfo.InvariantCulture,
            $"{failed.Count} of {answers.Count} PgBouncer addresses failed. address {failed[0].Place}: {failed[0].Failure}");
    }

    private static string StatusWord(PgBouncerStatus status) => status switch
    {
        PgBouncerStatus.Ok => "ok",
        PgBouncerStatus.RefusedLogin => "refused_login",
        PgBouncerStatus.NoConsole => "no_console",
        _ => "unreachable",
    };

    private static string? Clean(string? text) =>
        DarlingServerConnector.CleanServerText(text, MaxNameLength) is { Length: > 0 } cleaned ? cleaned : null;

    private static long? Number(string? text) =>
        long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) ? value : null;

    /// <summary>PgBouncer gives a wait as whole seconds and the microseconds left over.</summary>
    private static long? WaitUs(PgBouncerRow row, string seconds, string microseconds) =>
        row.GetLong(seconds) is { } whole ? (whole * 1_000_000) + (row.GetLong(microseconds) ?? 0) : null;
}
