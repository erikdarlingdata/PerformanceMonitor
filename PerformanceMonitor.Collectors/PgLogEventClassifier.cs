/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The log-event PIPELINE (#3601): raw server-log text in, classified <see cref="PgLogEvent"/> rows out, identical on both
/// transports. <see cref="Classify"/> is <see cref="PgLogEntryAssembler.Assemble"/> followed by a walk over the registered
/// <see cref="IPgLogFamilyParser"/>s, first acceptance wins. <see cref="PgLogEventsCollector"/> hands it the self-hosted
/// tail's body and <c>RdsLogEventIngestor</c> the RDS chunk's text, so neither knows a family.
///
/// <para>The deadlock and plan collectors do not go through this: their block regexes run server-side on the
/// <c>pg_read_file</c> route and their tables have their own identity columns. They share the TAILER
/// (<see cref="PgServerLogTail"/>).</para>
///
/// <para>One cursor, every parser on every line: one identity per entry (<see cref="PgLogEvent.RawLineHash"/>) and one overlap
/// to dedupe, with no per-family resume markers on the RDS side. Sibling families (#3602, #3603) register a parser here and
/// add nullable columns to the same row (V130).</para>
/// </summary>
public sealed class PgLogEventClassifier
{
    /// <summary>
    /// The registration order is the rule (see <see cref="IPgLogFamilyParser"/>): severity first, then the LOG-level families
    /// by message shape, then the recognised-only shapes. A sibling family's parser goes BEFORE
    /// <see cref="PgRecognisedFamilyParser"/> so it takes its lines out of the generic arm (#3602
    /// <see cref="PgTempFileEventParser"/>, #3603 <see cref="PgAutovacuumEventParser"/>).
    /// </summary>
    public static IReadOnlyList<IPgLogFamilyParser> DefaultParsers { get; } = new IPgLogFamilyParser[]
    {
        new PgCorruptionEventParser(),
        new PgErrorEventParser(),
        new PgConnectionEventParser(),
        new PgLockWaitEventParser(),
        new PgTempFileEventParser(),
        new PgAutovacuumEventParser(),
        new PgSlowStatementEventParser(),
        new PgLifecycleEventParser(),
        new PgRecognisedFamilyParser(),
    };

    private readonly IReadOnlyList<IPgLogFamilyParser> _parsers;
    private readonly PgLogHashKey _key;

    /// <summary>
    /// The classifier every transport uses: <see cref="DefaultParsers"/>, stamping each event's identities under
    /// <paramref name="key"/>, the store's log-hash key (#4004). There is no keyless instance: one that could hash without
    /// the key is the unkeyed oracle #4004 removed.
    /// </summary>
    public PgLogEventClassifier(PgLogHashKey key)
        : this(DefaultParsers, key)
    {
    }

    /// <summary>A classifier over <paramref name="parsers"/>, in order, stamping under <paramref name="key"/>.</summary>
    public PgLogEventClassifier(IReadOnlyList<IPgLogFamilyParser> parsers, PgLogHashKey key)
    {
        _parsers = parsers ?? throw new ArgumentNullException(nameof(parsers));
        _key = key ?? throw new ArgumentNullException(nameof(key));
    }

    /// <summary>The parsers this classifier consults, in order.</summary>
    public IReadOnlyList<IPgLogFamilyParser> Parsers => _parsers;

    /// <summary>
    /// Every classified event in a slab of log text, in log order. Entries no parser claims are dropped
    /// (see <see cref="PgLogFamilies"/>).
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">The log is stamped in a non-UTC zone; nothing is
    /// returned and the caller records the refusal (#2993).</exception>
    public List<PgLogEvent> Classify(string? logBody)
        => Classify(PgLogEntryAssembler.Assemble(logBody));

    /// <summary>
    /// <see cref="Classify(string?)"/> for a caller that read the target's <c>log_timezone</c> with the text (#4046): under a
    /// setting that renders UTC, a line in another zone is skipped and counted in <paramref name="foreignZoneLines"/>. See
    /// <see cref="PgLogEntryAssembler.Assemble(string?, bool, out int)"/>.
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">Only when <paramref name="logTimezoneIsUtc"/> is false: the
    /// log is stamped in a non-UTC zone (#2993).</exception>
    public List<PgLogEvent> Classify(string? logBody, bool logTimezoneIsUtc, out int foreignZoneLines)
        => Classify(PgLogEntryAssembler.Assemble(logBody, logTimezoneIsUtc, out foreignZoneLines));

    /// <summary>
    /// <see cref="Classify(string?, bool, out int)"/> for a caller that also read the target's <c>log_line_prefix</c> with the
    /// text (#4501). It goes to <see cref="PgLogEntryAssembler.Assemble(string?, bool, string?, out int)"/>, which decides from
    /// it whether the forgery rule applies and what separator it requires. Null (not collected) means no separator check.
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">Only when <paramref name="logTimezoneIsUtc"/> is
    /// false: the log is stamped in a non-UTC zone (#2993).</exception>
    public List<PgLogEvent> Classify(string? logBody, bool logTimezoneIsUtc, string? logLinePrefix, out int foreignZoneLines)
        => Classify(PgLogEntryAssembler.Assemble(logBody, logTimezoneIsUtc, logLinePrefix, out foreignZoneLines));

    /// <summary>
    /// <see cref="Classify(string?, bool, string?, out int)"/> for a target whose <c>log_timezone</c> is a named local zone
    /// the server has proved the lines of (#6866): see
    /// <see cref="PgLogEntryAssembler.Assemble(string?, bool, string?, PgLogZoneMap?, out int)"/>. Null
    /// <paramref name="zones"/> is the overload above, refusal included.
    /// </summary>
    public List<PgLogEvent> Classify(
        string? logBody, bool logTimezoneIsUtc, string? logLinePrefix, PgLogZoneMap? zones, out int foreignZoneLines)
        => Classify(PgLogEntryAssembler.Assemble(logBody, logTimezoneIsUtc, logLinePrefix, zones, out foreignZoneLines));

    /// <summary>
    /// <see cref="Classify(string?, bool, string?, PgLogZoneMap?, out int)"/> for a caller that read the target's
    /// <c>log_error_verbosity</c> (#12075): see
    /// <see cref="PgLogEntryAssembler.Assemble(string?, bool, string?, PgLogZoneMap?, PgLogErrorVerbosity, out int)"/>.
    /// </summary>
    public List<PgLogEvent> Classify(
        string? logBody, bool logTimezoneIsUtc, string? logLinePrefix, PgLogZoneMap? zones, PgLogErrorVerbosity verbosity, out int foreignZoneLines)
        => Classify(PgLogEntryAssembler.Assemble(logBody, logTimezoneIsUtc, logLinePrefix, zones, verbosity, out foreignZoneLines));

    /// <summary>The walk itself, over entries already assembled — for a transport that assembled them for another consumer too.</summary>
    public List<PgLogEvent> Classify(IReadOnlyList<PgLogEntry> entries)
        => Classify(entries, monitoringLogin: null);

    /// <summary>
    /// <see cref="Classify(IReadOnlyList{PgLogEntry})"/> for a caller that knows the login the service monitors the target as
    /// (#12086): the wait sampler's own sleep statements from that login are left out
    /// (<see cref="PgSlowStatementEventParser.IsSamplerSleep"/>). Null never matches a line that names a user.
    /// </summary>
    public List<PgLogEvent> Classify(IReadOnlyList<PgLogEntry> entries, string? monitoringLogin)
    {
        var events = new List<PgLogEvent>();

        if (entries is null)
        {
            return events;
        }

        foreach (var entry in entries)
        {
            if (PgSlowStatementEventParser.IsSamplerSleep(entry, monitoringLogin))
            {
                continue;
            }

            foreach (var parser in _parsers)
            {
                if (parser.TryParse(entry, out var logEvent))
                {
                    /* #4004: the identities are keyed here, the one step every claimed entry passes through, so no
                       parser needs the key and no event leaves without them. */
                    events.Add(_key.Stamp(logEvent, entry));
                    break;
                }
            }
        }

        return events;
    }
}
