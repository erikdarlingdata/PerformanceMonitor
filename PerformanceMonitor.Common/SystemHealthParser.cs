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
using System.Text;
using System.Xml;
using System.Xml.Linq;

namespace PerformanceMonitor.Common
{
    /// <summary>
    /// Shreds raw <c>system_health</c> XE XML into the eight warning-category records, a port of
    /// <c>sp_HealthParser</c>'s xpath. Pure, and a malformed event yields no record instead of throwing.
    /// <para>The proc's warnings_only predicates are not applied, so events can be reprocessed. The exception is
    /// <see cref="ParseSevereError"/>'s base floor.</para>
    /// <para>Dispatch is by XE event name. <c>sp_server_diagnostics_component_result</c> routes on its component and
    /// yields that component's record alone. IO issues is the only many-per-event category, so it returns a list.</para>
    /// </summary>
    public static class SystemHealthParser
    {
        // XE event names — the Stage 1 capture filter and this dispatcher agree on this set.
        public const string SchedulerMonitorEvent = "scheduler_monitor_system_health_ring_buffer_recorded";
        public const string ErrorReportedEvent = "error_reported";
        public const string SpServerDiagnosticsEvent = "sp_server_diagnostics_component_result";
        public const string MemoryBrokerEvent = "memory_broker_ring_buffer_recorded";
        public const string MemoryNodeOomEvent = "memory_node_oom_ring_buffer_recorded";
        public const string WaitInfoEvent = "wait_info";

        public const string DeadlockedSchedulersEvent = "scheduler_monitor_deadlock_ring_buffer_recorded";
        public const string NonYieldingSchedulerEvent = "scheduler_monitor_non_yielding_ring_buffer_recorded";
        public const string NonYieldingIocpEvent = "scheduler_monitor_non_yielding_iocp_ring_buffer_recorded";
        public const string NonYieldingResourceMonitorEvent = "scheduler_monitor_non_yielding_rm_ring_buffer_recorded";
        public const string StalledDispatcherEvent = "scheduler_monitor_stalled_dispatcher_ring_buffer_recorded";

        /// <summary>The events that report a hung or nearly hung scheduler (#12885).</summary>
        public static readonly IReadOnlyList<string> SchedulerProblemEvents = new[]
        {
            DeadlockedSchedulersEvent,
            NonYieldingSchedulerEvent,
            NonYieldingIocpEvent,
            NonYieldingResourceMonitorEvent,
            StalledDispatcherEvent,
        };

        /// <summary>The stored event types a read of <paramref name="eventType"/> takes: Scheduler Issues is the utilization
        /// sample and the <see cref="SchedulerProblemEvents"/> (#12885), every other read is its own type.</summary>
        public static string[] StoredTypes(string eventType) =>
            eventType == SchedulerMonitorEvent ? SchedulerProblemEvents.Prepend(SchedulerMonitorEvent).ToArray() : new[] { eventType };

        /// <summary>
        /// Shreds a batch of captured events into the per-category lists. <paramref name="events"/> is the
        /// (<c>event_type</c>, <c>event_xml</c>) pair per stored row. A null, blank or unrecognized entry is skipped.
        /// Never throws.
        /// </summary>
        public static SystemHealthParseResult ParseEvents(IEnumerable<(string? EventType, string? EventXml)> events)
        {
            var result = new SystemHealthParseResult();
            if (events == null)
                return result;

            foreach (var (eventType, eventXml) in events)
                ParseInto(eventType, eventXml, result);

            return result;
        }

        /// <summary>
        /// Dispatches one event on <paramref name="eventType"/> (falling back to the XML's own <c>@name</c> when blank)
        /// and appends the shredded record, if any, to <paramref name="result"/>. Never throws.
        /// </summary>
        public static void ParseInto(string? eventType, string? eventXml, SystemHealthParseResult result)
        {
            if (result == null || string.IsNullOrWhiteSpace(eventXml))
                return;

            var name = eventType;
            if (string.IsNullOrWhiteSpace(name))
                name = EventRoot(eventXml)?.Attribute("name")?.Value;
            if (string.IsNullOrWhiteSpace(name))
                return;

            switch (name)
            {
                case SchedulerMonitorEvent:
                case DeadlockedSchedulersEvent:
                case NonYieldingSchedulerEvent:
                case NonYieldingIocpEvent:
                case NonYieldingResourceMonitorEvent:
                case StalledDispatcherEvent:
                    Add(result.SchedulerIssues, ParseSchedulerIssue(eventXml));
                    break;
                case ErrorReportedEvent:
                    Add(result.SevereErrors, ParseSevereError(eventXml));
                    break;
                case SpServerDiagnosticsEvent:
                    // One event carries one component; each parser is a no-op unless its component node is present.
                    Add(result.SystemHealth, ParseSystemHealth(eventXml));
                    Add(result.MemoryConditions, ParseMemoryConditions(eventXml));
                    Add(result.CpuTasks, ParseCpuTasks(eventXml));
                    result.IoIssues.AddRange(ParseIoIssues(eventXml));
                    break;
                case MemoryBrokerEvent:
                    Add(result.MemoryBroker, ParseMemoryBroker(eventXml));
                    break;
                case MemoryNodeOomEvent:
                    Add(result.MemoryNodeOom, ParseMemoryNodeOom(eventXml));
                    break;
                case WaitInfoEvent:
                    Add(result.SignificantWaits, ParseSignificantWait(eventXml));
                    break;
                default:
                    break; // Not a captured event — ignore (parity with the Stage 1 capture filter).
            }
        }

        private static void Add<T>(List<T> list, T? record) where T : class
        {
            if (record != null)
                list.Add(record);
        }

        // ── per-category shredders (each independently testable with one raw event XML) ──

        /// <summary>
        /// Shreds a utilization sample or a scheduler problem event into a
        /// <see cref="SchedulerIssueRecord"/>. The problem fields stay null for a sample. Returns null for null/blank or unparseable XML.
        /// </summary>
        public static SchedulerIssueRecord? ParseSchedulerIssue(string? eventXml)
        {
            var ev = EventRoot(eventXml);
            if (ev == null)
                return null;

            var sqlCpu = ParseInt(DataValue(ev, "process_utilization"));
            var idle = ParseInt(DataValue(ev, "system_idle"));

            var problem = ev.Attribute("name")?.Value switch
            {
                DeadlockedSchedulersEvent => "deadlocked schedulers",
                NonYieldingSchedulerEvent => "non-yielding scheduler",
                NonYieldingIocpEvent => "non-yielding IOCP listener",
                NonYieldingResourceMonitorEvent => "non-yielding resource monitor",
                StalledDispatcherEvent => "stalled dispatcher",
                _ => null,
            };

            var record = new SchedulerIssueRecord
            {
                EventTime = ParseTimestamp(ev),
                SqlCpuUtilization = sqlCpu,
                OtherProcessCpu = sqlCpu is { } sc && idle is { } id ? 100 - sc - id : (int?)null,
                SystemIdle = idle,
                MemoryUtilization = ParseInt(DataValue(ev, "memory_utilization")),
                PageFaults = ParseLong(DataValue(ev, "page_faults")),
                WorkingSetDeltaMb = MbFromBytes(DataValue(ev, "working_set_delta")),
            };

            if (problem == null)
                return record;

            return record with
            {
                Problem = problem,
                Opcode = DataText(ev, "opcode"),
                NodeId = ParseInt(DataValue(ev, "node_id")),
                Scheduler = DataValue(ev, "scheduler"),
                WorkerUtilization = ParseInt(DataValue(ev, "worker_utilization")),
                UserModeTimeMs = MsFromUnsignedTicks(DataValue(ev, "user_mode_time")),
                KernelModeTimeMs = MsFromUnsignedTicks(DataValue(ev, "kernel_mode_time")),
            };
        }

        /// <summary>An unsigned 64-bit time in 100 ns units as milliseconds. A value above <see cref="long.MaxValue"/> is negative.</summary>
        private static long? MsFromUnsignedTicks(string? s) =>
            ulong.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var ticks) ? unchecked((long)ticks) / 10_000 : null;

        /// <summary>
        /// Shreds an <c>error_reported</c> event into a <see cref="SevereErrorRecord"/>. Null for blank or unparseable
        /// XML, severity below 16, and errors 17830 and 18056, which sp_HealthParser never surfaces.
        /// <see cref="SystemHealthSignificance.IsSignificant(SevereErrorRecord)"/> adds the severity-19 raise.
        /// <see cref="SevereErrorRecord.DatabaseName"/> stays null: a DB-free shred cannot run <c>DB_NAME</c>.
        /// </summary>
        public static SevereErrorRecord? ParseSevereError(string? eventXml)
        {
            var record = ParseErrorReported(eventXml);

            // sp_HealthParser's always-on base filter (line ~4900): severity < 16 never surfaces, and
            // 17830/18056 never surface, whatever @warnings_only is set to.
            if (record == null || record.Severity is null or < 16)
                return null;
            if (record.ErrorNumber is { } number && SystemHealthSignificance.IgnoredSevereErrorNumbers.Contains(number))
                return null;

            return record;
        }

        /// <summary>
        /// Shreds any <c>error_reported</c> event, whatever its severity or number. Null only for blank or unparseable XML.
        /// <see cref="ParseSevereError"/> is this with sp_HealthParser's base filter.
        /// </summary>
        public static SevereErrorRecord? ParseErrorReported(string? eventXml)
        {
            var ev = EventRoot(eventXml);
            if (ev == null)
                return null;

            return new SevereErrorRecord
            {
                EventTime = ParseTimestamp(ev),
                ErrorNumber = ParseInt(DataValue(ev, "error_number")),
                Severity = ParseInt(DataValue(ev, "severity")),
                State = ParseInt(DataValue(ev, "state")),
                Message = DataValue(ev, "message"),
                DatabaseName = null, // sp_HealthParser: DB_NAME(database_id) — needs a live connection.
                // database_id rides on error_reported as an ACTION, not a data element (sp_HealthParser's own
                // comment: the data axis returns NULL for every event; session_id reads the action axis the
                // same way).
                DatabaseId = ParseInt(ActionValue(ev, "database_id")),
            };
        }

        /// <summary>
        /// Shreds the SYSTEM component of an <c>sp_server_diagnostics_component_result</c> event into a
        /// <see cref="SystemHealthRecord"/> from the <c>&lt;system&gt;</c> node's attributes. Returns null for blank or
        /// unparseable XML or when there is no <c>&lt;system&gt;</c> node. Counters are raw bigint and the spinlock-type
        /// strings are verbatim.
        /// </summary>
        public static SystemHealthRecord? ParseSystemHealth(string? eventXml)
        {
            var ev = EventRoot(eventXml);
            var system = ev?.Descendants("system").FirstOrDefault();
            if (ev == null || system == null)
                return null;

            return new SystemHealthRecord
            {
                EventTime = ParseTimestamp(ev),
                State = DataText(ev, "state"),
                SpinlockBackoffs = ParseLong((string?)system.Attribute("spinlockBackoffs")),
                SickSpinlockType = (string?)system.Attribute("sickSpinlockType"),
                SickSpinlockTypeAfterAv = (string?)system.Attribute("sickSpinlockTypeAfterAv"),
                LatchWarnings = ParseLong((string?)system.Attribute("latchWarnings")),
                IsAccessViolationOccurred = ParseLong((string?)system.Attribute("isAccessViolationOccurred")),
                WriteAccessViolationCount = ParseLong((string?)system.Attribute("writeAccessViolationCount")),
                TotalDumpRequests = ParseLong((string?)system.Attribute("totalDumpRequests")),
                IntervalDumpRequests = ParseLong((string?)system.Attribute("intervalDumpRequests")),
                NonYieldingTasksReported = ParseLong((string?)system.Attribute("nonYieldingTasksReported")),
                PageFaults = ParseLong((string?)system.Attribute("pageFaults")),
                SystemCpuUtilization = ParseLong((string?)system.Attribute("systemCpuUtilization")),
                SqlCpuUtilization = ParseLong((string?)system.Attribute("sqlCpuUtilization")),
                BadPagesDetected = ParseLong((string?)system.Attribute("BadPagesDetected")),
                BadPagesFixed = ParseLong((string?)system.Attribute("BadPagesFixed")),
            };
        }

        /// <summary>
        /// Shreds the RESOURCE component of an <c>sp_server_diagnostics_component_result</c> event into a
        /// <see cref="MemoryConditionsRecord"/>. Returns null for blank or unparseable XML or when there is no
        /// <c>&lt;resource&gt;</c> node.
        /// </summary>
        public static MemoryConditionsRecord? ParseMemoryConditions(string? eventXml)
        {
            var ev = EventRoot(eventXml);
            var resource = ev?.Descendants("resource").FirstOrDefault();
            if (ev == null || resource == null)
                return null;

            return new MemoryConditionsRecord
            {
                EventTime = ParseTimestamp(ev),
                LastNotification = (string?)resource.Attribute("lastNotification"),
                OutOfMemoryExceptions = ParseLong((string?)resource.Attribute("outOfMemoryExceptions")),
                IsAnyPoolOutOfMemory = ParseBool((string?)resource.Attribute("isAnyPoolOutOfMemory")),
                ProcessOutOfMemoryPeriod = ParseLong((string?)resource.Attribute("processOutOfMemoryPeriod")),
                Name = (string?)resource.Descendants("memoryReport").FirstOrDefault()?.Attribute("name"),
                AvailablePhysicalMemoryGb = GbFromBytes(EntryValue(resource, "Available Physical Memory")),
                AvailableVirtualMemoryGb = GbFromBytes(EntryValue(resource, "Available Virtual Memory")),
                AvailablePagingFileGb = GbFromBytes(EntryValue(resource, "Available Paging File")),
                WorkingSetGb = GbFromBytes(EntryValue(resource, "Working Set")),
                PercentOfCommittedMemoryInWs = ParseLong(EntryValue(resource, "Percent of Committed Memory in WS")),
                PageFaults = ParseLong(EntryValue(resource, "Page Faults")),
                SystemPhysicalMemoryHigh = ParseLong(EntryValue(resource, "System physical memory high")),
                SystemPhysicalMemoryLow = ParseLong(EntryValue(resource, "System physical memory low")),
                ProcessPhysicalMemoryLow = ParseLong(EntryValue(resource, "Process physical memory low")),
                ProcessVirtualMemoryLow = ParseLong(EntryValue(resource, "Process virtual memory low")),
                VmReservedGb = GbFromKb(EntryValue(resource, "VM Reserved")),
                VmCommittedGb = GbFromKb(EntryValue(resource, "VM Committed")),
                LockedPagesAllocated = ParseLong(EntryValue(resource, "Locked Pages Allocated")),
                LargePagesAllocated = ParseLong(EntryValue(resource, "Large Pages Allocated")),
                EmergencyMemoryGb = GbFromKb(EntryValue(resource, "Emergency Memory")),
                EmergencyMemoryInUseGb = GbFromKb(EntryValue(resource, "Emergency Memory In Use")),
                TargetCommittedGb = GbFromKb(EntryValue(resource, "Target Committed")),
                CurrentCommittedGb = GbFromKb(EntryValue(resource, "Current Committed")),
                PagesAllocated = ParseLong(EntryValue(resource, "Pages Allocated")),
                PagesReserved = ParseLong(EntryValue(resource, "Pages Reserved")),
                PagesFree = ParseLong(EntryValue(resource, "Pages Free")),
                PagesInUse = ParseLong(EntryValue(resource, "Pages In Use")),
                PageAllocPotential = ParseLong(EntryValue(resource, "Page Alloc Potential")),
                NumaGrowthPhase = ParseLong(EntryValue(resource, "NUMA Growth Phase")),
                LastOomFactor = ParseLong(EntryValue(resource, "Last OOM Factor")),
                LastOsError = ParseLong(EntryValue(resource, "Last OS Error")),
            };
        }

        /// <summary>
        /// Shreds the QUERY_PROCESSING component of an <c>sp_server_diagnostics_component_result</c> event into a
        /// <see cref="CpuTasksRecord"/>. Returns null for blank or unparseable XML or when there is no
        /// <c>&lt;queryProcessing&gt;</c> node.
        /// </summary>
        public static CpuTasksRecord? ParseCpuTasks(string? eventXml)
        {
            var ev = EventRoot(eventXml);
            var qp = ev?.Descendants("queryProcessing").FirstOrDefault();
            if (ev == null || qp == null)
                return null;

            return new CpuTasksRecord
            {
                EventTime = ParseTimestamp(ev),
                State = DataText(ev, "state"),
                MaxWorkers = ParseLong((string?)qp.Attribute("maxWorkers")),
                WorkersCreated = ParseLong((string?)qp.Attribute("workersCreated")),
                WorkersIdle = ParseLong((string?)qp.Attribute("workersIdle")),
                TasksCompletedWithinInterval = ParseLong((string?)qp.Attribute("tasksCompletedWithinInterval")),
                PendingTasks = ParseLong((string?)qp.Attribute("pendingTasks")),
                OldestPendingTaskWaitingTime = ParseLong((string?)qp.Attribute("oldestPendingTaskWaitingTime")),
                HasUnresolvableDeadlockOccurred = ParseBool((string?)qp.Attribute("hasUnresolvableDeadlockOccurred")),
                HasDeadlockedSchedulersOccurred = ParseBool((string?)qp.Attribute("hasDeadlockedSchedulersOccurred")),
                // A definite bit, never null. IsRealBlocking says which reports count.
                DidBlockingOccur = qp.Descendants("blocked-process-report").Any(IsRealBlocking),
            };
        }

        private static readonly string[] LockResourcePrefixes =
        {
            "KEY:", "PAGE:", "RID:", "OBJECT:", "DATABASE:", "FILE:", "EXTENT:", "APPLICATION:", "METADATA:", "HOBT:",
            "ALLOCATION_UNIT:", "XACT:", "ROWGROUP:", "ROW_GROUP:", "OIB:",
        };

        /// <summary>
        /// SQL Server also writes a blocked process report for a task that waits on nobody or on itself. It is
        /// blocking when the blocker is another session, or there is no blocker and the wait is on a lock.
        /// </summary>
        private static bool IsRealBlocking(XElement report)
        {
            var blocked = report.Element("blocked-process")?.Element("process");
            var blocker = (string?)report.Element("blocking-process")?.Element("process")?.Attribute("spid");
            if (!string.IsNullOrEmpty(blocker))
                return blocker != (string?)blocked?.Attribute("spid");

            var resource = (string?)blocked?.Attribute("waitresource");
            return resource != null && LockResourcePrefixes.Any(p => resource.StartsWith(p, StringComparison.Ordinal));
        }

        /// <summary>
        /// Shreds the IO_SUBSYSTEM component of an <c>sp_server_diagnostics_component_result</c> event into
        /// <see cref="IoIssuesRecord"/> rows, one per distinct pending-request file with its longest <c>@duration</c>.
        /// Returns an empty list for blank or unparseable XML, no <c>&lt;ioSubsystem&gt;</c> node, or no pending request
        /// carrying a duration (the proc's <c>longestPendingRequests_duration_ms IS NOT NULL</c>). Never throws.
        /// </summary>
        public static List<IoIssuesRecord> ParseIoIssues(string? eventXml)
        {
            var records = new List<IoIssuesRecord>();

            var ev = EventRoot(eventXml);
            var io = ev?.Descendants("ioSubsystem").FirstOrDefault();
            if (ev == null || io == null)
                return records;

            var eventTime = ParseTimestamp(ev);
            var state = DataText(ev, "state");
            var ioLatchTimeouts = ParseLong((string?)io.Attribute("ioLatchTimeouts"));
            var intervalLongIos = ParseLong((string?)io.Attribute("intervalLongIos"));
            var totalLongIos = ParseLong((string?)io.Attribute("totalLongIos"));

            // One row per pendingRequest with a duration, grouped by filePath (ISNULL -> "N/A") with the
            // longest duration kept. sp_HealthParser sums them, but the pending requests overlap in time (#13488).
            var groups = io.Descendants("pendingRequest")
                .Select(pr => (Duration: ParseLong((string?)pr.Attribute("duration")), FilePath: (string?)pr.Attribute("filePath")))
                .Where(pr => pr.Duration.HasValue)
                .GroupBy(pr => pr.FilePath ?? "N/A", StringComparer.Ordinal);

            foreach (var group in groups)
            {
                records.Add(new IoIssuesRecord
                {
                    EventTime = eventTime,
                    State = state,
                    IoLatchTimeouts = ioLatchTimeouts,
                    IntervalLongIos = intervalLongIos,
                    TotalLongIos = totalLongIos,
                    LongestPendingRequestsDurationMs = group.Max(pr => pr.Duration!.Value),
                    LongestPendingRequestsFilePath = group.Key,
                });
            }

            return records;
        }

        /// <summary>
        /// Shreds a <c>memory_broker_ring_buffer_recorded</c> event into a <see cref="MemoryBrokerRecord"/>.
        /// Returns null for null/blank or unparseable XML.
        /// </summary>
        public static MemoryBrokerRecord? ParseMemoryBroker(string? eventXml)
        {
            var ev = EventRoot(eventXml);
            if (ev == null)
                return null;

            return new MemoryBrokerRecord
            {
                EventTime = ParseTimestamp(ev),
                BrokerId = ParseLong(DataValue(ev, "id")),
                PoolMetadataId = ParseLong(DataValue(ev, "pool_metadata_id")),
                DeltaTime = ParseLong(DataValue(ev, "delta_time")),
                MemoryRatio = ParseLong(DataValue(ev, "memory_ratio")),
                NewTarget = ParseLong(DataValue(ev, "new_target")),
                Overall = ParseLong(DataValue(ev, "overall")),
                Rate = ParseLong(DataValue(ev, "rate")),
                CurrentlyPredicated = ParseLong(DataValue(ev, "currently_predicated")),
                CurrentlyAllocated = ParseLong(DataValue(ev, "currently_allocated")),
                PreviouslyAllocated = ParseLong(DataValue(ev, "previously_allocated")),
                Broker = DataValue(ev, "broker"),
                Notification = DataValue(ev, "notification"),
            };
        }

        /// <summary>
        /// Shreds a <c>memory_node_oom_ring_buffer_recorded</c> event into a <see cref="MemoryNodeOomRecord"/>.
        /// Returns null for null/blank or unparseable XML.
        /// </summary>
        public static MemoryNodeOomRecord? ParseMemoryNodeOom(string? eventXml)
        {
            var ev = EventRoot(eventXml);
            if (ev == null)
                return null;

            return new MemoryNodeOomRecord
            {
                EventTime = ParseTimestamp(ev),
                NodeId = ParseLong(DataValue(ev, "id")),
                MemoryNodeId = ParseLong(DataValue(ev, "memory_node_id")),
                MemoryUtilizationPct = ParseLong(DataValue(ev, "memory_utilization_pct")),
                TotalPhysicalMemoryKb = ParseLong(DataValue(ev, "total_physical_memory_kb")),
                AvailablePhysicalMemoryKb = ParseLong(DataValue(ev, "available_physical_memory_kb")),
                TotalPageFileKb = ParseLong(DataValue(ev, "total_page_file_kb")),
                AvailablePageFileKb = ParseLong(DataValue(ev, "available_page_file_kb")),
                TotalVirtualAddressSpaceKb = ParseLong(DataValue(ev, "total_virtual_address_space_kb")),
                AvailableVirtualAddressSpaceKb = ParseLong(DataValue(ev, "available_virtual_address_space_kb")),
                TargetKb = ParseLong(DataValue(ev, "target_kb")),
                ReservedKb = ParseLong(DataValue(ev, "reserved_kb")),
                CommittedKb = ParseLong(DataValue(ev, "committed_kb")),
                SharedCommittedKb = ParseDecimal(DataValue(ev, "shared_committed_kb")),
                AweKb = ParseLong(DataValue(ev, "awe_kb")),
                PagesKb = ParseLong(DataValue(ev, "pages_kb")),
                FailureType = DataText(ev, "failure"),
                FailureValue = ParseLong(DataValue(ev, "failure")),
                Resources = ParseLong(DataValue(ev, "resources")),
                FactorText = DataText(ev, "factor"),
                FactorValue = ParseLong(DataValue(ev, "factor")),
                LastError = ParseLong(DataValue(ev, "last_error")),
                PoolMetadataId = ParseLong(DataValue(ev, "pool_metadata_id")),
                IsProcessInJob = DataValue(ev, "is_process_in_job"),
                IsSystemPhysicalMemoryHigh = DataValue(ev, "is_system_physical_memory_high"),
                IsSystemPhysicalMemoryLow = DataValue(ev, "is_system_physical_memory_low"),
                IsProcessPhysicalMemoryLow = DataValue(ev, "is_process_physical_memory_low"),
                IsProcessVirtualMemoryLow = DataValue(ev, "is_process_virtual_memory_low"),
            };
        }

        /// <summary>
        /// Shreds a <c>wait_info</c> event into a <see cref="SignificantWaitRecord"/>. Returns null for
        /// null/blank or unparseable XML.
        /// </summary>
        public static SignificantWaitRecord? ParseSignificantWait(string? eventXml)
        {
            var ev = EventRoot(eventXml);
            if (ev == null)
                return null;

            return new SignificantWaitRecord
            {
                EventTime = ParseTimestamp(ev),
                /* Trimmed like every other wait name read from the server (the collectors use
                   PerformanceMonitor.Collectors.WaitTypeName, which this assembly cannot reference): the
                   significance gate matches this against an exact-match ignore set. */
                WaitType = DataText(ev, "wait_type")?.TrimEnd(),
                DurationMs = ParseLong(DataValue(ev, "duration")),
                SignalDurationMs = ParseLong(DataValue(ev, "signal_duration")),
                WaitResource = DataValue(ev, "wait_resource"),
                QueryText = CleanSqlText(ActionValue(ev, "sql_text")),
                SessionId = ParseInt(ActionValue(ev, "session_id")),
            };
        }

        // ── XML navigation helpers ──

        /// <summary>
        /// Parses <paramref name="xml"/> and returns its <c>&lt;event&gt;</c> element (the root itself or the first
        /// event descendant). Null for blank or unparseable XML, like <see cref="DeadlockGraphParser"/>.
        /// </summary>
        private static XElement? EventRoot(string? xml)
        {
            if (string.IsNullOrWhiteSpace(xml))
                return null;

            XElement root;
            try
            {
                // CheckCharacters=false: wait_info sql_text carries control characters that SQL Server serializes as
                // &#x01;-style references, which a default XML 1.0 reader rejects. CleanSqlText strips them after.
                // Ignorable whitespace stays significant so element text round-trips.
                using var reader = XmlReader.Create(
                    new StringReader(xml.TrimStart()),
                    new XmlReaderSettings { CheckCharacters = false });
                root = XElement.Load(reader);
            }
            catch
            {
                return null;
            }

            return root.Name.LocalName == "event"
                ? root
                : root.DescendantsAndSelf("event").FirstOrDefault();
        }

        /// <summary>The <c>&lt;value&gt;</c> text of the <c>&lt;data name="name"&gt;</c> child of the event.</summary>
        private static string? DataValue(XElement ev, string name) =>
            DataNode(ev, name)?.Element("value")?.Value;

        /// <summary>The <c>&lt;text&gt;</c> text of the <c>&lt;data name="name"&gt;</c> child (friendly enum text).</summary>
        private static string? DataText(XElement ev, string name) =>
            DataNode(ev, name)?.Element("text")?.Value;

        private static XElement? DataNode(XElement ev, string name) =>
            ev.Elements("data").FirstOrDefault(d => string.Equals((string?)d.Attribute("name"), name, StringComparison.Ordinal));

        /// <summary>The <c>&lt;value&gt;</c> text of the <c>&lt;action name="name"&gt;</c> child of the event.</summary>
        private static string? ActionValue(XElement ev, string name) =>
            ev.Elements("action")
              .FirstOrDefault(a => string.Equals((string?)a.Attribute("name"), name, StringComparison.Ordinal))
              ?.Element("value")?.Value;

        /// <summary>
        /// The <c>@value</c> of the first <c>memoryReport/entry</c> whose <c>@description</c> matches, across all
        /// memoryReport groups, like sp_HealthParser's <c>(//memoryReport/entry[@description[.="X"]]/@value)[1]</c>.
        /// </summary>
        private static string? EntryValue(XElement resource, string description) =>
            (string?)resource.Descendants("entry")
                .FirstOrDefault(e => string.Equals((string?)e.Attribute("description"), description, StringComparison.Ordinal))
                ?.Attribute("value");

        // ── value conversions (mirror the sp_HealthParser .value() cast types) ──

        private static DateTime? ParseTimestamp(XElement ev)
        {
            var ts = (string?)ev.Attribute("timestamp");
            if (string.IsNullOrWhiteSpace(ts))
                return null;
            return DateTimeOffset.TryParse(ts, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var dto)
                ? dto.UtcDateTime
                : (DateTime?)null;
        }

        private static int? ParseInt(string? s) =>
            int.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : (int?)null;

        private static long? ParseLong(string? s) =>
            long.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : (long?)null;

        private static decimal? ParseDecimal(string? s) =>
            decimal.TryParse(s, NumberStyles.Number, CultureInfo.InvariantCulture, out var v) ? v : (decimal?)null;

        /// <summary>SQL Server bit text: "1"/"true" -&gt; true, "0"/"false" -&gt; false, anything else -&gt; null.</summary>
        private static bool? ParseBool(string? s)
        {
            if (string.IsNullOrWhiteSpace(s))
                return null;
            if (s == "1" || s.Equals("true", StringComparison.OrdinalIgnoreCase))
                return true;
            if (s == "0" || s.Equals("false", StringComparison.OrdinalIgnoreCase))
                return false;
            return null;
        }

        /// <summary>Bytes -&gt; GB (÷1024³) kept to 2 decimals like <see cref="MbFromBytes"/>, so a server with under 1 GB available reads 0.88 and not 0 (#7465). sp_HealthParser's bigint division truncates here; matching it is not worth a zero on a low-memory row.</summary>
        private static decimal? GbFromBytes(string? s) => ParseLong(s) is { } v ? Math.Round(v / 1073741824m, 2, MidpointRounding.AwayFromZero) : (decimal?)null;

        /// <summary>KB -&gt; GB (÷1024²) kept to 2 decimals, for the same reason as <see cref="GbFromBytes"/> (#7465).</summary>
        private static decimal? GbFromKb(string? s) => ParseLong(s) is { } v ? Math.Round(v / 1048576m, 2, MidpointRounding.AwayFromZero) : (decimal?)null;

        /// <summary>Bytes -&gt; MB (÷1,048,576) as decimal(19,2), matching sp_HealthParser's <c>CONVERT(decimal(19,2), bigint / 1048576.)</c> — real division, then rounded to 2 places (banker's rounding via decimal.Round, matching CONVERT's rounding behavior).</summary>
        private static decimal? MbFromBytes(string? s) => ParseLong(s) is { } v ? Math.Round(v / 1048576m, 2, MidpointRounding.AwayFromZero) : (decimal?)null;

        /// <summary>
        /// Replaces control characters — except tab (9), line feed (10) and carriage return (13) — with '?',
        /// the exact set sp_HealthParser strips when building its query_text column. Null in, null out.
        /// </summary>
        private static string? CleanSqlText(string? sql)
        {
            if (sql == null)
                return null;

            StringBuilder? sb = null;
            for (int i = 0; i < sql.Length; i++)
            {
                var c = sql[i];
                if (c < 32 && c != '\t' && c != '\n' && c != '\r')
                {
                    sb ??= new StringBuilder(sql, 0, i, sql.Length);
                    sb.Append('?');
                }
                else
                {
                    sb?.Append(c);
                }
            }
            return sb?.ToString() ?? sql;
        }
    }
}
