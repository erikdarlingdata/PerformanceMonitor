/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>What one applied-change pass did (#10536).</summary>
/// <param name="Started">Recorded rows whose control set was chosen this pass and that went on to measuring.</param>
/// <param name="Measured">Rows that reached measured this pass.</param>
/// <param name="Unmeasured">Rows that reached unmeasured this pass, at start or at measurement.</param>
/// <param name="StillMeasuring">Measuring rows whose after window is not settled yet: their counted hours were written.</param>
/// <param name="Waiting">Recorded rows whose before window has not settled yet, so no set was chosen.</param>
/// <param name="Deferred">Rows the pass did not reach before its deadline.</param>
/// <param name="Failed">Rows whose read or write threw.</param>
/// <param name="DeadlineReached">True when the deadline stopped the pass with rows left.</param>
/// <param name="StartedElsewhere">Recorded rows another service started first: this pass's start wrote nothing and it measured nothing, so
/// the next pass measures each from the stored set.</param>
/// <param name="ResumeAfterId">The row the deadline stopped the pass on, or 0 when none was. The next pass reads the open rows after it
/// first and this one last, so one slow row never holds back the rows behind it.</param>
/// <param name="Reopened">Measured rows sent back to measuring at the pass's start, because a record made after their measurement falls
/// inside their windows on their server or on one of their controls.</param>
internal sealed record PerfCastAppliedChangePassResult(
    int Started, int Measured, int Unmeasured, int StillMeasuring, int Waiting, int Deferred, int Failed, bool DeadlineReached,
    int StartedElsewhere = 0, long ResumeAfterId = 0, int Reopened = 0);

/// <summary>A server as the applied-change pass reads the registry: its engine word and whether it is enabled.</summary>
internal sealed record PerfCastAppliedServer(int ServerId, string EngineKind, bool Enabled);

/// <summary>
/// The reads the applied-change pass fills the engine's plain inputs from (#10536). <see cref="Store"/> reads the store: the hourly CPU rollup
/// (<see cref="CpuHourlyRollupReader.ReadSqlServerAsync"/>), the CPU count samples and engine edition the resize and the projection read
/// (<see cref="DarlingHeadroomReader.ReadCpuCountsAsync"/>), and the ceilings read for the ceiling at start. A test passes its own.
/// </summary>
internal sealed class PerfCastAppliedChangeReads
{
    /// <summary>One SQL Server's hours in <c>[from, to)</c>.</summary>
    public required Func<int, DateTime, DateTime, CancellationToken, Task<IReadOnlyList<AppliedChangeHour>>> Hours { get; init; }

    /// <summary>One server's CPU count samples in <c>[from, to)</c> and its engine edition (5 is Azure SQL Database), null when unknown.</summary>
    public required Func<int, DateTime, DateTime, CancellationToken, Task<(IReadOnlyList<CpuCountSample> Counts, int? EngineEdition)>> Counts { get; init; }

    /// <summary>The consumer's mean cores over the before window <c>[from, to)</c>: its CPU ms over the window's covered ms. Null when the
    /// consumer is not among the window's listed consumers of its kind, or the window has no covered hour.</summary>
    public required Func<int, string, string, DateTime, DateTime, CancellationToken, Task<double?>> CeilingCores { get; init; }

    /// <summary>The store's reads, each statement held to <paramref name="statementSeconds"/>.</summary>
    public static PerfCastAppliedChangeReads Store(NpgsqlDataSource postgres, int statementSeconds) => new()
    {
        Hours = async (serverId, from, to, ct) =>
        {
            await using var connection = await postgres.OpenConnectionAsync(ct);
            var rows = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, serverId, from, to, ct);
            return rows.Select(static r => new AppliedChangeHour(r.SampleHourUtc, r.MeanCoresUsed, r.CpuCount)).ToList();
        },
        Counts = async (serverId, from, to, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadCpuCountsAsync(postgres, serverId, from, to, statementSeconds, ct);
            return (read.Counts, read.EngineEdition);
        },
        CeilingCores = async (serverId, kind, key, from, to, ct) =>
        {
            var hours = new List<DateTime>();
            for (var h = from; h < to; h = h.AddHours(1))
            {
                hours.Add(h);
            }

            var read = await DarlingHeadroomReader.ReadCeilingsAsync(
                postgres, serverId, from, to, hours, DarlingHeadroomReader.CeilingsConsumersPerKind, statementSeconds, ct);
            return PerfCastAppliedChangePass.CeilingCores(read, kind, key);
        },
    };
}

/// <summary>
/// #10536: the hourly applied-change pass, on the store-maintenance tick after the PerfCast mark rules. For each recorded change whose before
/// window has settled (<see cref="AppliedChangeRules.SettleHours"/> after it ends, so its last hours have reached the rollup) it chooses the
/// control set once, from data before the applied time (<see cref="AppliedChangeEffectEngine.SelectControls"/>), and writes the set, when
/// it was chosen and the ceiling at start. The set is never chosen again: the start's write applies only to a row still recorded with no
/// set. For each measuring change it measures the effect (<see cref="AppliedChangeEffectEngine.Measure"/>) against that set, reading the
/// members' hours only once the after window has settled, and writes the state and the answer. A run out of budget leaves the rest as they
/// are for the next run. The MCP read never computes: it shows what this pass wrote.
/// </summary>
internal static class PerfCastAppliedChangePass
{
    /// <summary>The pass's deadline. It stops there and the next hourly pass resumes with the rows it did not reach.</summary>
    public static readonly TimeSpan Budget = TimeSpan.FromSeconds(60);

    /// <summary>The most open rows one pass reads. Changes are recorded by hand, so one pass reads every open row of a store.</summary>
    internal const int MaxRowsRead = 5000;

    /// <summary>The engine edition of an Azure SQL Database.</summary>
    internal const int AzureSqlDatabaseEdition = 5;

    /// <summary>The statement timeout of the pass's own reads and writes, the MCP read deadline's 30 s. The deadline token bounds them too.</summary>
    private const int StatementSeconds = 30;

    private const string ServersSql =
        "SELECT s.server_id, coalesce(nullif(btrim(s.engine_kind), ''), 'sqlserver'), s.is_enabled FROM servers AS s ORDER BY s.server_id";

    /// <summary>Runs one pass as of <paramref name="nowUtc"/>, bounded by <paramref name="budget"/> on <paramref name="clock"/>.</summary>
    /// <param name="reads">The pass's reads. Null in the service, which reads the store (<see cref="PerfCastAppliedChangeReads.Store"/>).</param>
    /// <param name="resumeAfterId">The last pass's <see cref="PerfCastAppliedChangePassResult.ResumeAfterId"/>: the open rows after it are
    /// read first and it and the rows before it last. 0 reads every open row in id order.</param>
    [SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "A failure on one row is logged and counted, never thrown.")]
    public static async Task<PerfCastAppliedChangePassResult> RunPassAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, TimeSpan budget, TimeProvider clock, ILogger logger, CancellationToken cancellationToken,
        PerfCastAppliedChangeReads? reads = null, long resumeAfterId = 0)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(logger);
        var started = clock.GetTimestamp();
        using var deadline = new CancellationTokenSource(budget, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        var token = linked.Token;
        var now = PerfCastAppliedChangeStore.Utc(nowUtc);
        reads ??= PerfCastAppliedChangeReads.Store(postgres, StatementSeconds);
        int begun = 0, measured = 0, unmeasured = 0, stillMeasuring = 0, waiting = 0, failed = 0, done = 0, elsewhere = 0, reopened = 0;
        long stoppedOn = 0;
        IReadOnlyList<PerfCastAppliedChange> open = [];
        bool PastDeadline() => clock.GetElapsedTime(started) >= budget || deadline.IsCancellationRequested;

        try
        {
            // A record made after a measurement inside its windows sends that change back to measuring, so this pass measures it again.
            reopened = await PerfCastAppliedChangeStore.ReopenAsync(postgres, StatementSeconds, token);
            open = await PerfCastAppliedChangeStore.ReadOpenAsync(postgres, MaxRowsRead, resumeAfterId, StatementSeconds, token);
            var servers = open.Count == 0 ? new Dictionary<int, PerfCastAppliedServer>() : await ReadServersAsync(postgres, token);
            foreach (var row in open)
            {
                if (PastDeadline())
                {
                    break;
                }

                // The last row this pass reached, done or cut by the deadline: the next pass starts after it.
                stoppedOn = row.AppliedChangeId;
                try
                {
                    var window = AppliedChangeEffectEngine.Window(row.AppliedAt);
                    if (!servers.TryGetValue(row.ServerId, out var server))
                    {
                        // The server left the registry after this read began; its row goes with it.
                        done++;
                        continue;
                    }

                    string state;
                    if (row.State == AppliedChangeRules.StateRecorded)
                    {
                        if (now < window.BeforeEndUtc.AddHours(AppliedChangeRules.SettleHours))
                        {
                            waiting++;
                            done++;
                            continue;
                        }

                        var start = await StartAsync(postgres, row, server, servers, window, now, reads, token);
                        if (!start.Written)
                        {
                            // Another service started the row first. Its stored set stands, and the next pass measures from it.
                            elsewhere++;
                            done++;
                            continue;
                        }

                        if (start.State != AppliedChangeRules.StateMeasuring)
                        {
                            state = start.State;
                        }
                        else
                        {
                            begun++;
                            state = await MeasureAsync(postgres, row with { State = start.State, ControlServerIds = start.Controls, ResultJson = start.ResultJson }, server, servers, window, now, reads, token);
                        }
                    }
                    else
                    {
                        state = await MeasureAsync(postgres, row, server, servers, window, now, reads, token);
                    }

                    if (state == AppliedChangeRules.StateMeasured)
                    {
                        measured++;
                    }
                    else if (state == AppliedChangeRules.StateUnmeasured)
                    {
                        unmeasured++;
                    }
                    else if (state == AppliedChangeRules.StateMeasuring)
                    {
                        stillMeasuring++;
                    }

                    done++;
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    failed++;
                    done++;
                    logger.LogWarning("PerfCast applied changes: change {AppliedChangeId} could not be measured; the next pass retries: {Message}", row.AppliedChangeId, ex.Message);
                }
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // The deadline stopped the open-row read or the registry read: every row waits for the next pass.
        }

        int deferred = Math.Max(0, open.Count - done);
        bool deadlineReached = deferred > 0;
        if (deadlineReached)
        {
            logger.LogInformation("PerfCast applied changes: the {Budget} s deadline left {Deferred} changes for the next pass.", budget.TotalSeconds, deferred);
        }

        return new PerfCastAppliedChangePassResult(
            begun, measured, unmeasured, stillMeasuring, waiting, deferred, failed, deadlineReached, elsewhere, deadlineReached ? stoppedOn : 0, reopened);
    }

    /// <summary>What a start chose and wrote. <paramref name="Written"/> is false when the row was no longer recorded with no set, so nothing was written.</summary>
    private sealed record StartOutcome(string State, IReadOnlyList<int>? Controls, string ResultJson, bool Written);

    /// <summary>Chooses the control set of one recorded row from data before its applied time and writes the start.</summary>
    private static async Task<StartOutcome> StartAsync(
        NpgsqlDataSource postgres, PerfCastAppliedChange row, PerfCastAppliedServer server, Dictionary<int, PerfCastAppliedServer> servers,
        AppliedChangeWindow window, DateTime now, PerfCastAppliedChangeReads reads, CancellationToken token)
    {
        var appliedTimes = await PerfCastAppliedChangeStore.ReadAppliedTimesAsync(postgres, row.AppliedChangeId, window.BeforeStartUtc, window.AfterEndUtc, StatementSeconds, token);
        var windows = await PerfCastAppliedChangeStore.ReadNamedChangeWindowsAsync(postgres, window.BeforeStartUtc, window.AfterEndUtc, StatementSeconds, token);

        // Only data from before the applied time: the before window's hours and the count samples up to the applied time.
        var changed = await BuildAsync(server, server, window.BeforeStartUtc, window.BeforeEndUtc, window.AppliedAtUtc, appliedTimes, windows, reads, atStart: true, token);
        var candidates = new List<AppliedChangeServer>();
        foreach (var candidate in servers.Values.OrderBy(static s => s.ServerId))
        {
            if (candidate.ServerId == server.ServerId)
            {
                continue;
            }

            candidates.Add(await BuildAsync(candidate, server, window.BeforeStartUtc, window.BeforeEndUtc, window.AppliedAtUtc, appliedTimes, windows, reads, atStart: true, token));
        }

        var set = AppliedChangeEffectEngine.SelectControls(changed, candidates, row.AppliedAt);
        double? ceiling = row.ConsumerKind == Mcp.DarlingMcpPerfCastAppliedTools.KindNone || row.ConsumerKey is null || set.NotMeasuredReason is not null
            ? null
            : Finite(await reads.CeilingCores(server.ServerId, row.ConsumerKind, row.ConsumerKey, window.BeforeStartUtc, window.BeforeEndUtc, token));

        string state;
        string? reason;
        IReadOnlyList<int>? controls;
        if (set.NotMeasuredReason is not null)
        {
            (state, reason, controls) = (AppliedChangeRules.StateUnmeasured, set.NotMeasuredReason, null);
        }
        else if (set.Members!.Count < AppliedChangeRules.MinimumControls)
        {
            (state, reason, controls) = (AppliedChangeRules.StateUnmeasured, AppliedChangeRules.ReasonTooFewControls, set.Members);
        }
        else
        {
            (state, reason, controls) = (AppliedChangeRules.StateMeasuring, null, set.Members);
        }

        var result = new Dictionary<string, object?>
        {
            ["state"] = state,
            ["not_measured_reason"] = reason,
            ["metric"] = AppliedChangeRules.Metric,
            ["control_count"] = controls?.Count ?? 0,
            ["controls_chosen"] = controls?.Count ?? 0,
            ["controls_needed"] = AppliedChangeRules.MinimumControls,
            ["controls_dropped"] = 0,
            ["same_engine_servers"] = set.SameEngineCandidates + 1,
            ["servers_needed"] = AppliedChangeRules.ServersNeeded,
            ["excluded_at_start"] = ByReason(set.Excluded),
            ["counted_after_hours"] = 0,
        };
        var json = Json(result);
        bool written = await PerfCastAppliedChangeStore.WriteStartAsync(
            postgres, row.AppliedChangeId, state, controls, now, ceiling, state == AppliedChangeRules.StateUnmeasured ? now : null, json, StatementSeconds, token);
        return new StartOutcome(state, controls, json, written);
    }

    /// <summary>Measures one measuring row against the set it chose at start and writes the answer. Returns the state written.</summary>
    private static async Task<string> MeasureAsync(
        NpgsqlDataSource postgres, PerfCastAppliedChange row, PerfCastAppliedServer server, Dictionary<int, PerfCastAppliedServer> servers,
        AppliedChangeWindow window, DateTime now, PerfCastAppliedChangeReads reads, CancellationToken token)
    {
        var appliedTimes = await PerfCastAppliedChangeStore.ReadAppliedTimesAsync(postgres, row.AppliedChangeId, window.BeforeStartUtc, window.AfterEndUtc, StatementSeconds, token);
        var windows = await PerfCastAppliedChangeStore.ReadNamedChangeWindowsAsync(postgres, window.BeforeStartUtc, window.AfterEndUtc, StatementSeconds, token);
        var changed = await BuildAsync(server, server, window.BeforeStartUtc, window.AfterEndUtc, window.AfterEndUtc, appliedTimes, windows, reads, atStart: false, token);
        var chosen = row.ControlServerIds ?? [];
        var controls = new List<AppliedChangeServer>();
        if (now >= window.SettledAtUtc)
        {
            // A member no longer in the registry is not read, and the engine drops it as removed.
            foreach (int id in chosen.Distinct().OrderBy(static id => id))
            {
                if (servers.TryGetValue(id, out var member))
                {
                    controls.Add(await BuildAsync(member, server, window.BeforeStartUtc, window.AfterEndUtc, window.AfterEndUtc, appliedTimes, windows, reads, atStart: false, token));
                }
            }
        }

        var (sameEngineServers, excludedAtStart) = StartFacts(row.ResultJson);
        var effect = AppliedChangeEffectEngine.Measure(changed, chosen, controls, row.AppliedAt, now, Math.Max(0, sameEngineServers - 1));
        var result = ResultOf(effect, excludedAtStart);
        var state = effect.State;
        // The write applies only while the window's other records are the ones read above: a remove or a record in between leaves the
        // row measuring, and it counts as still measuring.
        bool written = await PerfCastAppliedChangeStore.WriteMeasureAsync(
            postgres, row.AppliedChangeId, state, state == AppliedChangeRules.StateMeasuring ? null : now, Json(result),
            window.BeforeStartUtc, window.AfterEndUtc, appliedTimes.Select(static a => a.Id).ToList(), StatementSeconds, token);
        return written ? state : AppliedChangeRules.StateMeasuring;
    }

    /// <summary>The stored answer of a measurement. Every double that is NaN or infinite is written as null.</summary>
    internal static Dictionary<string, object?> ResultOf(AppliedChangeEffect effect, object? excludedAtStart)
    {
        bool isMeasured = effect.State == AppliedChangeRules.StateMeasured;
        return new Dictionary<string, object?>
        {
            ["state"] = effect.State,
            ["not_measured_reason"] = effect.NotMeasuredReason,
            ["metric"] = AppliedChangeRules.Metric,
            ["control_count"] = effect.ControlCount,
            ["controls_chosen"] = effect.ControlsChosen,
            ["controls_needed"] = AppliedChangeRules.MinimumControls,
            ["controls_dropped"] = effect.Dropped.Count,
            ["dropped_by_reason"] = ByReason(effect.Dropped),
            ["same_engine_servers"] = effect.SameEngineCandidates + 1,
            ["servers_needed"] = effect.ServersNeeded,
            ["excluded_at_start"] = excludedAtStart,
            ["paired_hours"] = effect.PairedHours,
            ["counted_after_hours"] = effect.CountedAfterHours,
            ["before_mean_cores"] = isMeasured ? Finite(effect.BeforeMeanCores) : null,
            ["after_mean_cores"] = isMeasured ? Finite(effect.AfterMeanCores) : null,
            ["median_ratio"] = isMeasured ? Finite(effect.MedianRatio) : null,
            ["effect_cores"] = isMeasured ? Finite(effect.EffectCores) : null,
            ["effect_percent"] = isMeasured ? Finite(effect.EffectPercent) : null,
            ["effect_percent_of_box"] = isMeasured ? Finite(effect.EffectPercentOfBox) : null,
            ["band_low_cores"] = isMeasured ? Finite(effect.BandLowCores) : null,
            ["band_high_cores"] = isMeasured ? Finite(effect.BandHighCores) : null,
            ["within_noise"] = isMeasured ? effect.WithinNoise : null,
        };
    }

    /// <summary>A finite value, or null for null, NaN and either infinity.</summary>
    internal static double? Finite(double? value) => value is double v && double.IsFinite(v) ? v : null;

    /// <summary>The ceiling in mean cores: the consumer's CPU ms over the read's matched hours, over those hours' ms. Null when the consumer
    /// is not listed or no hour is covered.</summary>
    internal static double? CeilingCores(HeadroomCeilingsRead read, string kind, string key)
    {
        ArgumentNullException.ThrowIfNull(read);
        int covered = read.Split.Select(static s => s.HourUtc).Distinct().Count();
        var mine = read.Consumers.Where(c => !c.Rest && string.Equals(c.Kind, kind, StringComparison.Ordinal) && string.Equals(c.Key, key, StringComparison.Ordinal)).ToList();
        if (covered == 0 || mine.Count == 0)
        {
            return null;
        }

        return Finite(mine.Sum(static c => c.CpuMs) / (covered * 3_600_000d));
    }

    private static string Json(Dictionary<string, object?> result) => JsonSerializer.Serialize(result);

    private static Dictionary<string, int> ByReason(IReadOnlyList<AppliedChangeExclusion> excluded) =>
        excluded.GroupBy(static e => e.Reason, StringComparer.Ordinal).OrderBy(static g => g.Key, StringComparer.Ordinal).ToDictionary(static g => g.Key, static g => g.Count(), StringComparer.Ordinal);

    /// <summary>The start's count of servers with the changed server's engine and Azure SQL Database flag, and its exclusions by reason, as the start wrote them.</summary>
    private static (int SameEngineServers, object? ExcludedAtStart) StartFacts(string? resultJson)
    {
        if (string.IsNullOrWhiteSpace(resultJson))
        {
            return (0, null);
        }

        using var doc = JsonDocument.Parse(resultJson);
        int same = doc.RootElement.TryGetProperty("same_engine_servers", out var s) && s.ValueKind == JsonValueKind.Number ? s.GetInt32() : 0;
        object? excluded = doc.RootElement.TryGetProperty("excluded_at_start", out var e) && e.ValueKind == JsonValueKind.Object
            ? e.EnumerateObject().ToDictionary(static p => p.Name, static p => p.Value.GetInt32(), StringComparer.Ordinal)
            : null;
        return (same, excluded);
    }

    /// <summary>
    /// One server's engine inputs. Hours are read in <c>[hoursFrom, hoursTo)</c> and count samples in <c>[hoursFrom, countsTo)</c>, only for a
    /// server of the changed server's engine word: any other is left out by the engine rule, so nothing of it is read. At start a disabled
    /// server's hours are not read, because the engine leaves a disabled candidate out. At measurement a member's stored hours are read
    /// whatever its enabled flag now: a member disabled after its windows closed keeps its hours, and one disabled inside them is dropped
    /// by the coverage rule.
    /// </summary>
    private static async Task<AppliedChangeServer> BuildAsync(
        PerfCastAppliedServer server, PerfCastAppliedServer changed, DateTime hoursFrom, DateTime hoursTo, DateTime countsTo,
        IReadOnlyList<(long Id, int ServerId, DateTime AppliedAt)> appliedTimes, IReadOnlyList<PerfCastNamedChangeWindow> windows,
        PerfCastAppliedChangeReads reads, bool atStart, CancellationToken token)
    {
        IReadOnlyList<AppliedChangeHour> hours = [];
        IReadOnlyList<CpuCountSample> counts = [];
        int? edition = null;
        bool sqlServer = string.Equals(server.EngineKind, AppliedChangeRules.EngineSqlServer, StringComparison.OrdinalIgnoreCase);
        if (sqlServer && string.Equals(server.EngineKind, changed.EngineKind, StringComparison.OrdinalIgnoreCase))
        {
            (counts, edition) = await reads.Counts(server.ServerId, hoursFrom, countsTo, token);
            if (server.Enabled || !atStart)
            {
                hours = await reads.Hours(server.ServerId, hoursFrom, hoursTo, token);
            }
        }

        return new AppliedChangeServer(
            server.ServerId,
            server.EngineKind,
            edition == AzureSqlDatabaseEdition,
            server.Enabled,
            hours,
            counts,
            appliedTimes.Where(a => a.ServerId == server.ServerId).Select(static a => a.AppliedAt).ToList(),
            windows.Where(w => w.ServerIds.Contains(server.ServerId)).Select(static w => new AppliedChangeSpan(w.StartsAt, w.EndsAt)).ToList());
    }

    private static async Task<Dictionary<int, PerfCastAppliedServer>> ReadServersAsync(NpgsqlDataSource postgres, CancellationToken token)
    {
        await using var command = postgres.CreateCommand(ServersSql);
        command.CommandTimeout = StatementSeconds;
        var servers = new Dictionary<int, PerfCastAppliedServer>();
        await using var reader = await command.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
        {
            servers[reader.GetInt32(0)] = new PerfCastAppliedServer(reader.GetInt32(0), reader.GetString(1), reader.GetBoolean(2));
        }

        return servers;
    }
}
