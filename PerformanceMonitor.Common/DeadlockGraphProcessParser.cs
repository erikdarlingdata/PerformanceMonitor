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
using System.Linq;
using System.Xml.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The shared sp_BlitzLock-style per-process deadlock-graph walk for Lite and the Darling viewer. Each host passes its grid
/// rows as <see cref="DeadlockGraphInput"/> and gets its own <typeparamref name="T"/> (a <see cref="DeadlockProcessInfo"/>
/// subclass). The walk is CPU-bound XML work, so callers run it off the UI thread.
/// </summary>
public static class DeadlockGraphProcessParser
{
    /// <summary>
    /// Host-neutral inputs from one deadlock grid row. <c>VictimQueryPlanXml</c> is the best-effort victim plan (#1368 / V7).
    /// </summary>
    public readonly record struct DeadlockGraphInput(
        string? DeadlockGraphXml,
        DateTime? DeadlockTime,
        string? VictimSqlText,
        string? VictimQueryPlanXml);

    /// <summary>
    /// Parses deadlock rows into per-process rows of <typeparamref name="T"/>. A row with no graph contributes nothing,
    /// and a row whose graph does not parse contributes the victim-only fallback row from <see cref="TryParseGraph{T}"/>.
    /// </summary>
    public static List<T> Parse<T>(IEnumerable<DeadlockGraphInput> rows)
        where T : DeadlockProcessInfo, new()
    {
        var details = new List<T>();
        foreach (var row in rows)
        {
            if (string.IsNullOrEmpty(row.DeadlockGraphXml))
                continue;

            if (TryParseGraph<T>(row, out var processes))
            {
                details.AddRange(processes);
                continue;
            }

            /* If XML parsing fails, add a single fallback row */
            details.Add(new T
            {
                DeadlockTime = row.DeadlockTime,
                SqlText = row.VictimSqlText ?? "",
                IsVictim = true,
                DeadlockGraphXml = row.DeadlockGraphXml,
                VictimQueryPlanXml = row.VictimQueryPlanXml
            });
        }
        return details;
    }

    /// <summary>
    /// Parses ONE graph into its per-process rows, or returns false when the graph is absent or does not parse.
    /// <see cref="Parse{T}"/> substitutes a victim-only fallback row with <see cref="DeadlockProcessInfo.Spid"/> 0, which
    /// would read as a real session id in rendered text, so a text caller uses this and decides for itself.
    /// <paramref name="processes"/> is empty rather than null on false.
    /// </summary>
    public static bool TryParseGraph<T>(DeadlockGraphInput row, out List<T> processes)
        where T : DeadlockProcessInfo, new()
    {
        processes = new List<T>();

        if (string.IsNullOrEmpty(row.DeadlockGraphXml))
            return false;

        try
        {
            var doc = System.Xml.Linq.XElement.Parse(row.DeadlockGraphXml);

            /* Detect parallel deadlock */
            var resourceList = doc.Descendants("resource-list").FirstOrDefault();
            var isParallel = resourceList != null &&
                (resourceList.Elements("exchangeEvent").Any() || resourceList.Elements("SyncPoint").Any());
            var deadlockType = isParallel ? "Parallel" : "Regular";

            /* Get victim IDs from victim-list */
            var victimIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var vp in doc.Descendants("victimProcess"))
            {
                var id = vp.Attribute("id")?.Value;
                if (id != null) victimIds.Add(id);
            }

            /* Parse lock resources to build per-process owner/waiter modes and object names */
            var processOwnerModes = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
            var processWaiterModes = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
            var processObjectNames = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);

            if (resourceList != null)
            {
                /* Every lock kind a graph can carry (DeadlockGraphParser's set): a row, page or object lock, and also an
                   applicationlock (sp_getapplock), metadatalock, hobtlock, allocunitlock or filegrouplock. A parallel
                   exchangeEvent or SyncPoint is in the set too; its owners and waiters carry no mode and no object name, so
                   they add nothing here. */
                foreach (var lockNode in resourceList.Elements().Where(e => DeadlockGraphParser.LockElementNames.Contains(e.Name.LocalName)))
                {
                    var objectName = lockNode.Attribute("objectname")?.Value ?? "";

                    /* Parse owners */
                    foreach (var owner in lockNode.Descendants("owner"))
                    {
                        var ownerId = owner.Attribute("id")?.Value ?? "";
                        var ownerMode = owner.Attribute("mode")?.Value ?? "";
                        if (!string.IsNullOrEmpty(ownerId) && !string.IsNullOrEmpty(ownerMode))
                        {
                            if (!processOwnerModes.ContainsKey(ownerId))
                                processOwnerModes[ownerId] = new HashSet<string>();
                            processOwnerModes[ownerId].Add(ownerMode);
                        }
                        if (!string.IsNullOrEmpty(ownerId) && !string.IsNullOrEmpty(objectName))
                        {
                            if (!processObjectNames.ContainsKey(ownerId))
                                processObjectNames[ownerId] = new HashSet<string>();
                            processObjectNames[ownerId].Add(objectName);
                        }
                    }

                    /* Parse waiters */
                    foreach (var waiter in lockNode.Descendants("waiter"))
                    {
                        var waiterId = waiter.Attribute("id")?.Value ?? "";
                        var waiterMode = waiter.Attribute("mode")?.Value ?? "";
                        if (!string.IsNullOrEmpty(waiterId) && !string.IsNullOrEmpty(waiterMode))
                        {
                            if (!processWaiterModes.ContainsKey(waiterId))
                                processWaiterModes[waiterId] = new HashSet<string>();
                            processWaiterModes[waiterId].Add(waiterMode);
                        }
                        if (!string.IsNullOrEmpty(waiterId) && !string.IsNullOrEmpty(objectName))
                        {
                            if (!processObjectNames.ContainsKey(waiterId))
                                processObjectNames[waiterId] = new HashSet<string>();
                            processObjectNames[waiterId].Add(objectName);
                        }
                    }
                }
            }

            /* Parse each process */
            foreach (var proc in doc.Descendants("process"))
            {
                var id = proc.Attribute("id")?.Value ?? "";

                /* Get proc name from execution stack */
                var procName = "";
                foreach (var frame in proc.Descendants("frame"))
                {
                    var frameProcName = frame.Attribute("procname")?.Value ?? "";
                    if (!string.IsNullOrEmpty(frameProcName) && frameProcName != "adhoc" && frameProcName != "unknown")
                    {
                        procName = frameProcName;
                        break;
                    }
                }

                processes.Add(new T
                {
                    DeadlockTime = row.DeadlockTime,
                    ProcessId = id,
                    IsVictim = victimIds.Contains(id),
                    Spid = ParseInt(proc.Attribute("spid")?.Value),
                    DatabaseName = proc.Attribute("currentdbname")?.Value ?? "",
                    SqlText = proc.Element("inputbuf")?.Value?.Trim() ?? "",
                    WaitResource = proc.Attribute("waitresource")?.Value ?? "",
                    WaitTime = ParseLong(proc.Attribute("waittime")?.Value),
                    LockMode = proc.Attribute("lockMode")?.Value ?? "",
                    IsolationLevel = proc.Attribute("isolationlevel")?.Value ?? "",
                    LogUsed = ParseLong(proc.Attribute("logused")?.Value),
                    TransactionCount = ParseInt(proc.Attribute("trancount")?.Value),
                    ClientApp = proc.Attribute("clientapp")?.Value ?? "",
                    HostName = proc.Attribute("hostname")?.Value ?? "",
                    LoginName = proc.Attribute("loginname")?.Value ?? "",
                    Status = proc.Attribute("status")?.Value ?? "",
                    DeadlockGraphXml = row.DeadlockGraphXml,
                    VictimQueryPlanXml = row.VictimQueryPlanXml,
                    DeadlockType = deadlockType,
                    ProcName = procName,
                    TransactionName = proc.Attribute("transactionname")?.Value ?? "",
                    Priority = ParseInt(proc.Attribute("priority")?.Value),
                    LastTranStarted = ParseDateTime(proc.Attribute("lasttranstarted")?.Value),
                    LastBatchStarted = ParseDateTime(proc.Attribute("lastbatchstarted")?.Value),
                    LastBatchCompleted = ParseDateTime(proc.Attribute("lastbatchcompleted")?.Value),
                    OwnerMode = processOwnerModes.TryGetValue(id, out var om) ? string.Join(", ", om) : "",
                    WaiterMode = processWaiterModes.TryGetValue(id, out var wm) ? string.Join(", ", wm) : "",
                    ObjectNames = processObjectNames.TryGetValue(id, out var on) ? string.Join(", ", on) : ""
                });
            }
        }
        catch
        {
            processes = new List<T>();
            return false;
        }

        return true;
    }

    /* The graph's numbers and stamps are written by SQL Server in one invariant shape, so they are read invariant, as
       DeadlockGraphParser reads them, whatever the thread culture is. */
    private static int ParseInt(string? value) =>
        int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : 0;

    private static long ParseLong(string? value) =>
        long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : 0;

    private static DateTime? ParseDateTime(string? value) =>
        DateTime.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.None, out var v) ? v : null;
}
