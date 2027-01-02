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
using System.Text.Json;
using System.Text.Json.Serialization;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Notifications;

/// <summary>The newest sample behind an alert (#5642): <paramref name="Source"/> is a short label ("CPU",
/// "Wait stats"), <paramref name="InstantUtc"/> the newest sample's UTC instant, and <paramref name="Age"/>
/// the gap to the fire time, computed once when the alert fires.</summary>
public sealed record AlertNewestSample(string Source, DateTime InstantUtc, TimeSpan Age);

/// <summary>Where an external alert came from (#5654): the source's registered name, the alert key it chose, and the
/// id of the queue row Darling drained, which is how a restart tells whether a claimed row was delivered.</summary>
public sealed record AlertExternalOrigin(string Source, string Key, long PendingId);

/// <summary>
/// Optional detail context attached to alert emails.
/// Populated from blocking/deadlock detail queries at alert time.
/// </summary>
public class AlertContext
{
    public List<AlertDetailItem> Details { get; set; } = new();

    /// <summary>
    /// The alert's current-value text when only some of its items are delivered (#10433). A card whose headline counts
    /// per-fingerprint items (Long-Running Query counts its sessions) sets this from the detail items the delivery filter
    /// keeps. <see cref="IncidentDeliveryFilter"/> calls it only when it holds incidents back. Live-render data like
    /// <see cref="EmailHtmlBody"/>: never persisted and not copied by the filter, so history keeps the full count.
    /// </summary>
    public Func<IReadOnlyCollection<AlertDetailItem>, string?>? CurrentValueForDelivery { get; set; }

    public string? AttachmentXml { get; set; }
    public string? AttachmentFileName { get; set; }

    /// <summary>
    /// A finished HTML email body for a scheduled report that renders its own page (the Daily Health Report) (#7041).
    /// <see cref="EmailSendCore"/> sends it as the HTML view in place of the shared alert template, and the plain view stays
    /// the alert's detail text. Unpersisted like <see cref="AttachmentXml"/>, so alert-history context JSON never carries a page.
    /// </summary>
    public string? EmailHtmlBody { get; set; }

    /// <summary>
    /// #7041: the email subject line to use in place of the shared <c>[SQL Monitor Alert] ... on ...</c> subject
    /// when it is set. Unpersisted for the same reason as <see cref="EmailHtmlBody"/>.
    /// </summary>
    public string? EmailSubject { get; set; }

    /// <summary>
    /// Forces the rendered severity tier for runtime-graded metrics (#1136). <c>null</c> uses the <see cref="AlertSeverity"/> map.
    /// Persisted as the JSON <c>Severity</c> member so history rows keep the fired tier (#3539, #2711).
    /// <see cref="AttachmentXml"/> is not persisted (size).
    /// </summary>
    public AlertSeverityLevel? SeverityOverride { get; set; }

    /// <summary>
    /// The tier a notification route's severity filter reads when it is not the alert's own (#8525). A recovery delivered
    /// as its own alert ("Server Restored", "AG Replica Reconnected") carries the tier of the firing it closes, so it takes
    /// that firing's route. Read only by <see cref="AlertSeverity.RouteTierOf"/>. The badge still comes from
    /// <see cref="SeverityOverride"/>, so the recovery renders RESOLVED. Never persisted or rendered.
    /// </summary>
    public AlertSeverityLevel? RouteSeverity { get; set; }

    /// <summary>
    /// True when this firing is a tier escalation the engine wants delivered at once (#5641): an open incident delivered at
    /// Warning has just been graded Critical. The email and webhook cooldowns (<see cref="IncidentCooldown"/>) and the repeat
    /// ceiling (<see cref="RepeatDeliveryBudget"/>) let it through inside the window, and a successful send still stamps the
    /// cooldown. Set by the engine's <c>TierEscalation</c> helper for the alerts that opt in, and when a database changes
    /// from its announced state (#13544). Never persisted or rendered.
    /// </summary>
    public bool EscalationBypassesCooldown { get; set; }

    /// <summary>
    /// True when <see cref="Incidents"/> holds one entry that only keys this alert (#13544): the alert is about one subject and
    /// its own details describe it, so Per-event mode sends it whole. Never persisted or rendered.
    /// </summary>
    public bool IncidentOnlyKeysAlert { get; set; }

    /// <summary>
    /// One entry per distinct grouped incident this alert covers (#1140): a stable dedup fingerprint and the involved
    /// objects, which downstream automation uses to collapse recurrences. <c>null</c> or empty means no fingerprintable
    /// incident. Persisted in the alert-history context JSON.
    /// </summary>
    public List<AlertIncident>? Incidents { get; set; }

    /// <summary>
    /// The events this alert counts that no entry of <see cref="Incidents"/> holds (#14641), such as the sessions past the card's
    /// cap. Read only by <see cref="MuteJudgment.JudgeSplit"/>. The statements are raw, so it is never persisted or rendered.
    /// </summary>
    public IReadOnlyList<AlertMuteEvent>? MuteEventsOutsideIncidents { get; set; }

    /// <summary>
    /// Where this firing's posts went (#3598): the alert's family, the matched route, and each delivered channel with the
    /// route that supplied its destination. Set by the deliverer after the channels ran and persisted as the trailing
    /// <c>Route</c> member, so history can answer "which destination matched". Null on a row that never reached resolution
    /// (throttled, folded, muted, no channel configured) and on rows without the member. Never rendered to a channel.
    /// </summary>
    public AlertRouteDto? Route { get; set; }

    /// <summary>
    /// The corroboration gate's <c>page</c> or <c>digest</c> decision with its reason (#3712), persisted as <c>Routing</c>.
    /// Null on engine alerts and never rendered. Unlike <see cref="Route"/>, it records whether fan-out ran at all.
    /// </summary>
    public AlertRoutingDto? Routing { get; set; }

    /// <summary>
    /// The open engine alert an analysis finding was attached to instead of paging (#7084), or null. An alert-history row has
    /// no id, so the reference is the server (the finding's own row), the engine alert's metric and its fire time.
    /// Persisted as the trailing <c>AttachedTo</c> member of the JSON projection.
    /// </summary>
    public AlertAttachedToDto? AttachedTo { get; set; }

    /// <summary>
    /// The wait type this firing is about (#4223 Poison Wait notebook), as data a reader need not regex out of
    /// <see cref="Details"/>. Set by the Poison Wait fire sites on both engines: the SQL Server evaluator's worst-graded
    /// <c>WaitType</c> and the PostgreSQL evaluator's <c>Subject</c> (<c>"IPC:BtreePage"</c>), the value each engine's mute
    /// context keys on (<c>AlertMuteContext.WaitType</c>). Null on every other alert.
    /// </summary>
    public string? WaitType { get; set; }

    /// <summary>The <see cref="ValueUnit"/> of a value in GB.</summary>
    public const string GigabytesUnit = "GB";

    /// <summary>
    /// The unit of the stored value and threshold when it is not the one its metric usually has (#13309): a Volume Free Space
    /// firing for a drive without a known size stores GB, not a percent. Null means the metric's own unit.
    /// </summary>
    public string? ValueUnit { get; set; }

    /// <summary>
    /// The collector this firing is about (#4223 self-monitor notebook), as data a reader need not regex out of
    /// <see cref="Details"/>. Set by the Collector Cost Regression fire site (<c>DarlingSelfAlertEvaluator</c>), the value
    /// the row's cooldown key (<c>cost:{serverId}:{collector}</c>) carries. Null on every other alert.
    /// </summary>
    public string? CollectorName { get; set; }

    /// <summary>
    /// The milliseconds per run that <see cref="CollectorName"/> cost above its baseline when the alert was sent. Persisted, so
    /// after a restart the alert clears after the same number of runs. Null on every other alert.
    /// </summary>
    public double? CollectorAddedMsPerRun { get; set; }

    /// <summary>
    /// The AG replica this firing is about. <see cref="WebhookAlertService.PairedReplicaScope"/> scopes the dedup and cooldown keys
    /// by it (#5469), so one replica's reconnect closes only its own incident. Persisted (#13872), so a restart can tell which
    /// group's incident a history row is. Null on every other alert.
    /// </summary>
    public string? AgReplicaIdentity { get; set; }

    /// <summary>
    /// Every file a Database File Growth firing covers (#7068), since the card lists only the first five. Persisted so the restart
    /// seed knows the rest were announced. Null on rows without it.
    /// </summary>
    public List<AlertFileIdentity>? FileGrowthFiles { get; set; }

    /// <summary>
    /// The step a TimescaleDB policy job alert announced (#7076), read by the restart seed to tell a job owed a "re-hung" page from
    /// an escalated one. Missing is treated as escalated.
    /// </summary>
    public string? PolicyJobStep { get; set; }

    /// <summary>
    /// The databases, volumes or rule ids an alert with one state for many of them stands for, all of them, also those its text only counts.
    /// The restart seed reads it. Null on rows without it.
    /// </summary>
    public List<string>? StandingFor { get; set; }

    /// <summary>The newest source sample behind this alert (#5642): its source label, its UTC instant, and its
    /// age computed ONCE at fire time. Null when the alert has no UTC instant to age (a pre-V134 local stamp, a
    /// live read, or a check not yet wired). Persisted with the alert's context, so the age never drifts at
    /// render time. The renderers print it as one line per body.</summary>
    public AlertNewestSample? NewestSample { get; set; }

    /// <summary>The external source, key and queue row this alert came from (#5654), or null on every alert Darling
    /// raises itself. Darling builds it from the claimed row; the submitting service never supplies context. Persisted
    /// with the alert's context, which is how the history rows are tied back to the queue row and to a source.</summary>
    public AlertExternalOrigin? External { get; set; }

    /// <summary>
    /// A copy of this context that shares its member objects (#5320). The alert statement filter replaces the members it
    /// rewrites, so a member added later is carried without editing the filter. A field-by-field copy would drop it.
    /// </summary>
    public AlertContext ShallowCopy() => (AlertContext)MemberwiseClone();
}

/// <summary>
/// A dedup-able incident within an alert (#1140). Volatile per-sample values (wait time, SPIDs) are never part of
/// <see cref="DedupKey"/>, only the identity members hashed by <see cref="AlertFingerprint"/>.
/// </summary>
/// <param name="OccurrenceCount">
/// Events with this fingerprint in the rolling hour. A gauge that rises and falls.
/// </param>
/// <param name="TotalOccurrences">
/// Monotonic count for the whole incident (#2216), so throttled consumers can recover the gap. <c>null</c> means no total.
/// </param>
/// <param name="IncidentStartedUtc">
/// When the incident was first observed (#2216). If it moved, a lower total is a new incident, not a restart.
/// </param>
public sealed record AlertIncident(
    string DedupKey,
    IReadOnlyList<string> InvolvedObjects,
    int OccurrenceCount = 1,
    string? WaitRange = null,
    IReadOnlyList<AlertIncidentField>? DetailFields = null,
    long? TotalOccurrences = null,
    DateTime? IncidentStartedUtc = null,
    /* #2361: the incident's database scope, as a discrete member rather than something a consumer has to
       string-search Details[] for. That search is exact only for deadlocks -- they are self-contained, built
       with includeDetailFields: true -- while every other fingerprinted alert appends a BARE Incident item
       beside its data item, so the incident's own section carries no Database at all and the fallback becomes
       "any Database anywhere in the payload". On a multi-incident alert spanning databases that is not an
       approximation, it is the wrong value with nothing marking it wrong.

       Distinct from InvolvedObjects, which is what the incident is ABOUT (tables, mount points, job names).
       This is where it lives. Null when the alert is not database-scoped -- a volume or a job is not. */
    string? Database = null,
    /* #2361: the newest event in this incident, the counterpart to IncidentStartedUtc. Populated from
       IncidentOccurrenceState.LastObservedUtc, which the accumulator already computes and persists as the
       value its staleness horizon compares against -- so this is a projection of something that existed, not
       a new measurement. Null on any alert the accumulator does not run for. */
    DateTime? LastEventUtc = null,
    /* #3330: the forensic XML file THIS incident's representative event produced -- the deadlock graph or
       the blocked-process report. Transient, like DetailFields: absent from AlertIncidentDto, so the
       history row and the {{incidents_json}} token are unchanged.

       It rides on the incident because AlertContext.AttachmentXml is one string for a whole alert while the
       cards that carry it are per-incident, and a bare string has no fingerprint beside it for a splitter or
       a delivery filter to select on. Null is a normal outcome, not a gap: a blocking incident grouped
       entirely from DMV-snapshot rows has no report to attach (see BlockedProcessAlertRow.HasReportXml), and
       an unlabelled graph belonging to a different fingerprint is worse than none. */
    AlertIncidentAttachment? Attachment = null,
    /* #14641: the events this incident groups, as the mute and digest rules read them. The statements are raw and whole,
       so this is transient like DetailFields: absent from AlertIncidentDto and never rendered. */
    IReadOnlyList<AlertMuteEvent>? MuteEvents = null);

/// <summary>
/// An incident's XML file (#3330) that an email attaches. One value carries both halves, because a name without contents
/// would advertise a file the email does not carry.
/// </summary>
/// <param name="Xml">The file's contents, as captured.</param>
/// <param name="FileName">The attachment name, one of the two constants below.</param>
public sealed record AlertIncidentAttachment(string Xml, string FileName)
{
    /// <summary>Attachment name for a deadlock graph. Spelled once for every producer of one.</summary>
    public const string DeadlockGraphFileName = "deadlock_graph.xml";

    /// <summary>Attachment name for a blocked-process report. Spelled once for every producer of one.</summary>
    public const string BlockedProcessReportFileName = "blocked_process_report.xml";

    /// <summary>
    /// True when both halves are present, the condition <c>EmailSendCore</c> attaches on. An incomplete pair is treated as
    /// absent: a file name alone prints "Attached: &lt;name&gt;" and carries nothing. A record can still be constructed with an
    /// empty string, so the producers' "did this row have one" test lives here.
    /// </summary>
    public bool IsComplete => !string.IsNullOrEmpty(Xml) && !string.IsNullOrEmpty(FileName);

    /// <summary>
    /// The first incident's own attachment, or <c>null</c>. No alert-level fallback, which could attach another fingerprint's
    /// evidence. Selects from the objects because a blank <see cref="AlertIncident.DedupKey"/> is unaddressable by key.
    /// </summary>
    public static AlertIncidentAttachment? ForIncidents(IReadOnlyList<AlertIncident>? incidents)
    {
        if (incidents is null)
        {
            return null;
        }

        foreach (var incident in incidents)
        {
            if (incident.Attachment is { IsComplete: true } attachment)
            {
                return attachment;
            }
        }

        return null;
    }
}

/// <summary>
/// A forensic label/value pair on an <see cref="AlertIncident"/> for per-event delivery (#1141), such as Victim SQL for a
/// deadlock or Blocked Query and Lock Mode for a blocking chain. Populated by the incident groupers and rendered into the
/// per-event card by <see cref="PerEventNotification"/>. Not persisted, because the Summary card already lists the
/// per-incident detail and the per-event card's rendered Details are what get saved. Summary rendering ignores it.
/// </summary>
public sealed record AlertIncidentField(string Label, string Value);

/// <summary>
/// A single detail item (e.g., one blocking chain or one deadlock participant).
/// </summary>
public class AlertDetailItem
{
    public string Heading { get; set; } = "";
    public List<(string Label, string Value)> Fields { get; set; } = new();

    /// <summary>
    /// The Dedup Key of the incident this item is per-fingerprint data of (a Long-Running Query session, a blocking chain,
    /// a failed job), or null for an item describing the whole alert (#10433). <see cref="IncidentDeliveryFilter"/> drops an
    /// owned item with its incident when the cooldown holds that incident back. Not rendered or persisted: it is a link for
    /// the filter, and the incident's own item still carries the Dedup Key fact.
    /// </summary>
    public string? OwnerDedupKey { get; set; }

    /// <summary>
    /// How long the session this item describes has been running, in seconds, or null for an item that is not a Long-Running
    /// Query session block (#10433). The card's delivered headline takes the longest of the delivered items that carry it.
    /// It travels on the item so <see cref="ShallowCopy"/> keeps it when the statement filter rewrites the item's text (a copy
    /// is not the builder's original object, so a reference match would miss it). Not rendered or persisted.
    /// </summary>
    public long? ElapsedSeconds { get; set; }

    /// <summary>
    /// <see cref="Fields"/> regrouped by source record (#3644), for items flattened from arrays. Renderers that know it prefer it:
    /// Slack lays <c>fields</c> two-across, which scrambles a repeating record. Not persisted, and hand-built items leave it empty.
    /// </summary>
    public List<AlertDetailRecord> Records { get; set; } = new();

    /// <summary>
    /// Multi-paragraph prose for this item (advice Investigation or Remediation). When non-null, renderers emit flowing
    /// paragraph text instead of label/value rows.
    /// </summary>
    public string? Body { get; set; }

    /// <summary>
    /// Marks this item as a copy-paste code block. Renderers emit a monospace &lt;pre&gt; (HTML), fenced text (plain), or a
    /// Consolas TextBox with a copy button (dialog). Webhooks emit only the heading and a "see email or in-app dialog for the
    /// copy-paste T-SQL" hint.
    /// </summary>
    public bool IsCodeBlock { get; set; }

    /// <summary>
    /// Structured remediation payload that lets the in-app dialog drive a parameterised Apply from this code block
    /// (PLAN_REGRESSION force-plan). Null for any item that is not an applicable remediation T-SQL block, and for legacy
    /// persisted contexts, which get no Apply button.
    /// </summary>
    public RemediationAction? Remediation { get; set; }

    /// <summary>A copy that shares its member objects (#5320); see <see cref="AlertContext.ShallowCopy"/>.</summary>
    public AlertDetailItem ShallowCopy() => (AlertDetailItem)MemberwiseClone();
}

/// <summary>
/// One record of a record-shaped detail item (#3644). <see cref="Summary"/> is the scalar <c>Label: value</c> pairs without the
/// <see cref="Ordinal"/>. <see cref="Texts"/> are the SQL string properties, in full rather than the flat field's 300-character cut.
/// </summary>
public sealed record AlertDetailRecord(int Ordinal, string Summary, List<(string Label, string Text)> Texts);

/// <summary>One file a Database File Growth firing is about (#7068): the database and file name, matched by exact equality. Doubles as the persisted shape.</summary>
public record AlertFileIdentity(string Database, string File);

/// <summary>
/// DTO for persisting <see cref="AlertContext"/> as JSON, since System.Text.Json will not round-trip ValueTuple fields.
/// Attachments are not persisted. <c>Severity</c> (#3539) is serialized by name, so inserting an enum member cannot change
/// stored values.
/// </summary>
public record AlertContextDto(
    List<AlertDetailItemDto> Details,
    List<AlertIncidentDto>? Incidents = null,
    [property: JsonConverter(typeof(JsonStringEnumConverter))] AlertSeverityLevel? Severity = null,
    AlertRouteDto? Route = null,
    AlertRoutingDto? Routing = null,
    /* #4223 Poison Wait: trailing and nullable like Route/Routing, so a row written before this member
       existed rehydrates to null ("this row carries no wait type") rather than a fabricated value. */
    string? WaitType = null,
    /* #4223 self-monitor notebook: trailing and nullable like WaitType, so a row written before this
       member existed rehydrates to null ("this row carries no collector name") rather than a fabricated
       value. */
    string? CollectorName = null,
    /* #5642 sample age: trailing and nullable like CollectorName, so a row written before this member
       existed rehydrates to null ("this row carries no sample age") rather than a fabricated age. */
    AlertNewestSampleDto? NewestSample = null,
    /* #5654 external alerts: trailing and nullable like NewestSample, so a row written before this member
       existed rehydrates to null ("this row came from no external source"). */
    AlertExternalDto? External = null,
    /* #7068 file growth: trailing and nullable like External, so a row written before this member existed rehydrates
       to null ("this row lists no files beyond its details"). */
    List<AlertFileIdentity>? FileGrowthFiles = null,
    /* #7076 policy job step: trailing and nullable like FileGrowthFiles, so a row written before this member existed rehydrates
       to null ("this row does not say which step it announced"). */
    string? PolicyJobStep = null,
    /* #7084 part 4: trailing and nullable like External, so a row written before this member existed rehydrates to
       null ("this finding is not attached to an engine alert"). */
    AlertAttachedToDto? AttachedTo = null,
    /* #13309: left out of the JSON when null, so only a firing that stores another unit carries it. */
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? ValueUnit = null,
    /* #13872: left out of the JSON when null, so only an AG replica alert carries it. */
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? AgReplicaIdentity = null,
    /* #14256: left out of the JSON when null, so only an alert that stands for several databases or rules carries it. */
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] List<string>? StandingFor = null,
    /* Left out of the JSON when null, so only a Collector Cost Regression carries it. */
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] double? CollectorAddedMsPerRun = null);

/// <summary>
/// The engine alert a held analysis finding was attached to (#7084), as the delivered row's metric and its UTC fire time.
/// With the finding's server id it names the alert, since the log has no row id.
/// </summary>
public record AlertAttachedToDto(string Metric, DateTime AlertTimeUtc);

/// <summary>JSON mirror of <see cref="AlertExternalOrigin"/> (#5654). <c>PendingId</c> is the LAST member on purpose:
/// <see cref="AlertContextSerializer.BuildPendingIdLikePattern"/> anchors on <c>"PendingId":&lt;n&gt;}</c>.</summary>
public record AlertExternalDto(string Source, string Key, long PendingId);

/// <summary>
/// JSON mirror of <see cref="AlertNewestSample"/> (#5642). The age is computed once at fire time, so every surface repeats
/// the notification's figure.
/// </summary>
public record AlertNewestSampleDto(string Source, DateTime InstantUtc, double AgeSeconds);

/// <summary>
/// The persisted routing decision for an analysis finding (#3712). Trailing and nullable: null means the row carries none.
/// <c>Route</c> is <see cref="FindingRouting.RouteText"/> (<c>page</c> or <c>digest</c>), a name rather than an ordinal like
/// <c>Severity</c>. <c>Reason</c> is the gate's one-sentence explanation.
/// </summary>
public record AlertRoutingDto(string Route, string Reason);

/// <summary>
/// The persisted routing provenance of one alert-history row (#3598). Trailing and nullable: null means no routing record.
/// <c>RouteId</c> is the most specific matching route (null = the parent defaults). <c>Destinations</c> holds one entry per
/// channel that resolved, each with its supplying route and the <see cref="RouteSource"/> member's name (the column
/// outlives any build, so no ordinal) and, per #4750, the send's outcome.
/// </summary>
public record AlertRouteDto(string Family, int? RouteId, List<AlertRouteDestinationDto> Destinations);

/// <summary>
/// One channel of an <see cref="AlertRouteDto"/> (#3598, #4750). No error text, since a webhook message can name the secret URL.
/// <para><c>SentKey</c> (#6718) is the dedup key as sent, so a resolution after a restart closes it. Not named <c>DedupKey</c>,
/// so the cooldown seed's <c>"DedupKey"</c> match never reads it as an incident.</para>
/// </summary>
public record AlertRouteDestinationDto(string Channel, int? RouteId, string Source, string? Outcome = null, string? SentKey = null);

/// <summary>
/// The spellings of <see cref="AlertRouteDestinationDto.Outcome"/> (#4750). Persisted in <c>context_json</c> and returned
/// as-is by the MCP history reads: never rename a value, only add.
/// </summary>
public static class AlertRouteOutcomes
{
    /// <summary>The channel's send went out.</summary>
    public const string Delivered = "delivered";

    /// <summary>The channel's send was attempted and did not succeed. The reason is not stored here.</summary>
    public const string Failed = "failed";

    /// <summary>The channel resolved to a destination but nothing was sent to it on this firing: a cooldown
    /// or a fold held the send, the alert was muted, or the fan-out never reached the channel.</summary>
    public const string NotAttempted = "not attempted";
}

public record AlertDetailItemDto(string Heading, List<FieldDto> Fields, string? Body, bool IsCodeBlock, RemediationActionDto? Remediation = null);
public record FieldDto(string Label, string Value);

/// <summary>
/// JSON mirror of <see cref="AlertIncident"/> (#1140). Trailing optional members, #2216's two included, read null on older rows.
/// <see cref="AlertIncident.DetailFields"/> and <see cref="AlertIncident.Attachment"/> are not persisted: the dialog has no
/// attachment surface and a deadlock graph per incident would add megabytes to every row.
/// </summary>
public record AlertIncidentDto(
    string DedupKey,
    List<string> InvolvedObjects,
    int OccurrenceCount = 1,
    string? WaitRange = null,
    long? TotalOccurrences = null,
    DateTime? IncidentStartedUtc = null,
    /* #2361. Trailing and optional for the same reason the rest of this DTO is: legacy contextJson written
       before these existed deserializes them to null rather than failing the round trip. */
    string? Database = null,
    DateTime? LastEventUtc = null);

/// <summary>
/// JSON mirror of <see cref="RemediationAction"/> / <see cref="ForcePlanTarget"/> (PerformanceMonitor.Analysis).
/// Trailing nullable members deserialize to null when the JSON lacks them.
/// </summary>
public record RemediationActionDto(
    string FactKey,
    string Action,
    List<ForcePlanTargetDto> Targets,
    List<DbConfigTargetDto>? DbConfigTargets = null,
    RcsiInactionFiguresDto? RcsiFigures = null,
    List<FileGrowthTargetDto>? FileGrowthTargets = null,
    List<RcsiTargetDto>? RcsiTargets = null,
    List<MissingIndexTargetDto>? MissingIndexTargets = null);

/// <summary>
/// JSON mirror of <see cref="RcsiTarget"/>. Carried on a DB_CONFIG action only so the Recommendations reader can fan out
/// per-database RCSI cards on read. Never executed from the DB_CONFIG action itself.
/// </summary>
public record RcsiTargetDto(
    string Database,
    RcsiInactionFiguresDto Figures);

/// <summary>
/// JSON mirror of <see cref="RcsiInactionFigures"/>. Persisted so the consent dialog shows the real figures at apply time,
/// when the UI call site has no finding.
/// </summary>
public record RcsiInactionFiguresDto(
    int BlockingEvents,
    int Deadlocks,
    int? ReaderWriterPct);
/// <summary>
/// JSON mirror of <c>ForcePlanTarget</c>. <see cref="ReplicaRole"/>, <see cref="ParameterSensitivityCoFired"/> (#2138),
/// <see cref="BestPlanLastSeenUtc"/> (#3953) and <see cref="BestPlanAgeDays"/> (#4736) are appended last and defaulted, so
/// older rows read null. Each must be mirrored here: the apps render the pasted command and the MCP findings read from the
/// deserialized action, so a member missing here reads back null for every persisted target.
/// </summary>
public record ForcePlanTargetDto(
    string Database,
    long QueryId,
    long PlanId,
    string? BestPlanHash,
    string? LatestPlanHash,
    double LatestCpuPerExecUs,
    double BestCpuPerExecUs,
    double RegressionFactor,
    string? ReplicaRole = null,
    bool ParameterSensitivityCoFired = false,
    DateTime? BestPlanLastSeenUtc = null,
    double? BestPlanAgeDays = null);

/// <summary>
/// JSON mirror of <see cref="DbConfigTarget"/>. <see cref="Setting"/> is persisted as the enum's int value.
/// </summary>
public record DbConfigTargetDto(
    string Database,
    int Setting,
    string? CurrentValue);

/// <summary>
/// JSON mirror of <see cref="FileGrowthTarget"/>. Carried so the copy-paste MODIFY FILE statements survive the persisted-action
/// round-trip. Advisory only: there is no handler, so it never drives Apply.
/// </summary>
public record FileGrowthTargetDto(
    string Database,
    string LogicalFileName,
    double CurrentSizeMb,
    int CurrentGrowthPercent,
    int RecommendedGrowthMb);

/// <summary>
/// JSON mirror of <see cref="MissingIndexTarget"/>. Carried so the Recommendations reader can render the suggested CREATE on read.
/// Copy-paste only: there is no handler, so it never drives Apply.
/// </summary>
public record MissingIndexTargetDto(
    string Table,
    double Impact,
    string CreateStatement);

/// <summary>
/// Maps <see cref="AlertContext"/> to/from <see cref="AlertContextDto"/>, so the persistence write (EmailAlertService) and
/// the dialog read (AlertDetailWindow) cannot drift.
/// </summary>
public static class AlertContextSerializer
{
    /// <summary>
    /// True when <paramref name="contextJson"/> carries the fingerprint (#1140, #1154), matched JSON-escaped (#2716). False on null or
    /// blank. Lite and Darling restate the anchor in SQL via <see cref="BuildDedupKeyLikePattern"/>.
    /// </summary>
    public static bool ContextJsonContainsDedupKey(string? contextJson, string? dedupKey)
    {
        if (string.IsNullOrEmpty(contextJson) || string.IsNullOrEmpty(dedupKey))
            return false;
        return contextJson.Contains(BuildDedupKeyJsonFragment(dedupKey), StringComparison.Ordinal);
    }

    /// <summary>The detail headings of a persisted context, empty on null, blank or unparseable JSON.</summary>
    public static IReadOnlyList<string> ReadDetailHeadings(string? contextJson) =>
        ReadDetails(contextJson).Select(d => d.Heading).ToList();

    /// <summary>The heading and fields of each detail item of a persisted context, empty on null, blank or unparseable JSON.</summary>
    public static IReadOnlyList<(string Heading, IReadOnlyList<FieldDto> Fields)> ReadDetails(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return [];

        try
        {
            return JsonSerializer.Deserialize<AlertContextDto>(contextJson)?.Details?
                .Select(d => (d.Heading ?? "", (IReadOnlyList<FieldDto>)(d.Fields ?? []))).ToList() ?? [];
        }
        catch (JsonException)
        {
            return [];
        }
    }

    /// <summary>
    /// #7068: true when one detail item of <paramref name="contextJson"/> carries every one of <paramref name="fields"/> with an
    /// equal label and value (ordinal). Equality, not substring: a context naming database <c>Sales2</c> does not name
    /// <c>Sales</c>. False on null, blank or unparseable JSON, or a context with no details.
    /// </summary>
    public static bool ContextJsonHasDetailFields(string? contextJson, params (string Label, string Value)[] fields)
    {
        if (string.IsNullOrWhiteSpace(contextJson) || fields.Length == 0)
            return false;

        try
        {
            return DetailsHaveFields(JsonSerializer.Deserialize<AlertContextDto>(contextJson), fields);
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool DetailsHaveFields(AlertContextDto? dto, params (string Label, string Value)[] fields) =>
        dto?.Details is { } details
        && details.Any(item => item.Fields is { } present
            && fields.All(want => present.Any(f =>
                string.Equals(f.Label, want.Label, StringComparison.Ordinal)
                && string.Equals(f.Value, want.Value, StringComparison.Ordinal))));

    /// <summary>
    /// #7068: true when the Database File Growth <paramref name="contextJson"/> names file <paramref name="fileName"/> of
    /// database <paramref name="databaseName"/> (ordinal). A stored file list (<see cref="AlertContext.FileGrowthFiles"/>)
    /// answers when present, because the card truncates its list. Otherwise the detail items answer, as
    /// <see cref="ContextJsonHasDetailFields"/> reads them. False on null, blank or unparseable JSON.
    /// </summary>
    public static bool ContextJsonNamesFile(string? contextJson, string databaseName, string fileName)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return false;

        try
        {
            var dto = JsonSerializer.Deserialize<AlertContextDto>(contextJson);
            if (dto?.FileGrowthFiles is { } files)
            {
                return files.Any(f =>
                    string.Equals(f.Database, databaseName, StringComparison.Ordinal)
                    && string.Equals(f.File, fileName, StringComparison.Ordinal));
            }

            return DetailsHaveFields(dto, ("Database", databaseName), ("File", fileName));
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <summary>The databases whose files a stored file growth fire names. Empty when the row holds no file list.</summary>
    public static List<string> ReadFileGrowthDatabases(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return [];

        try
        {
            return JsonSerializer.Deserialize<AlertContextDto>(contextJson)?.FileGrowthFiles?
                .Select(f => f.Database).Distinct(StringComparer.Ordinal).ToList() ?? [];
        }
        catch (JsonException)
        {
            return [];
        }
    }

    /// <summary>
    /// The exact JSON fragment <see cref="Serialize"/> produces for this dedup key's <c>"DedupKey":"..."</c> property. It
    /// round-trips through
    /// <see cref="JsonSerializer.Serialize{TValue}(TValue, System.Text.Json.JsonSerializerOptions?)"/>
    /// with default options, so the escaping cannot drift from what is written.
    /// </summary>
    public static string BuildDedupKeyJsonFragment(string dedupKey)
    {
        var quoted = JsonSerializer.Serialize(dedupKey);
        // JsonSerializer.Serialize(string) always returns a quoted JSON string literal (e.g. "café"),
        // so stripping exactly one leading and one trailing quote yields the escaped inner content.
        var escaped = quoted.Substring(1, quoted.Length - 2);
        return "\"DedupKey\":\"" + escaped + "\"";
    }

    /// <summary>
    /// The full <c>LIKE</c> pattern (with <c>%</c> wildcards) for finding <paramref name="dedupKey"/> in a <c>ContextJson</c>
    /// column, paired with <c>ESCAPE '\'</c>. It escapes <c>\</c>, <c>%</c> and <c>_</c> after the JSON escaping, so
    /// <c>orders_db</c> does not match <c>ordersXdb</c>. The backslash goes first so the backslashes the other two insert
    /// are not escaped again.
    /// </summary>
    public static string BuildDedupKeyLikePattern(string dedupKey)
    {
        var fragment = BuildDedupKeyJsonFragment(dedupKey);
        var likeSafe = fragment
            .Replace("\\", "\\\\", StringComparison.Ordinal)
            .Replace("%", "\\%", StringComparison.Ordinal)
            .Replace("_", "\\_", StringComparison.Ordinal);
        return "%" + likeSafe + "%";
    }

    /// <summary>The <c>LIKE</c> pattern a <c>ContextJson</c> matches when it carries any incident at all.</summary>
    public const string AnyDedupKeyLikePattern = "%\"DedupKey\":%";

    /// <summary>
    /// The <c>LIKE</c> pattern (<c>%</c> wildcards, no escape character) for the history rows an external alert's queue row wrote
    /// (#5654): the serialized <c>"PendingId":&lt;n&gt;}</c> that closes the nested <c>External</c> object. The closing brace
    /// stops <c>12</c> from matching <c>123</c>.
    /// </summary>
    public static string BuildPendingIdLikePattern(long pendingId) =>
        "%\"PendingId\":" + pendingId.ToString(System.Globalization.CultureInfo.InvariantCulture) + "}%";

    /// <summary>The external origin a persisted history row carries (#5654), or null when it carries none.</summary>
    public static AlertExternalOrigin? TryReadExternal(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.External), out var external)
                || external.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            var dto = external.Deserialize<AlertExternalDto>();
            return dto is not null && !string.IsNullOrWhiteSpace(dto.Source)
                ? new AlertExternalOrigin(dto.Source, dto.Key, dto.PendingId)
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>The external source name a persisted history row carries (#5654), or null. Reads the one property, like
    /// <see cref="TryReadNewestSample"/>.</summary>
    public static string? TryReadExternalSource(string? contextJson) => TryReadExternal(contextJson)?.Source;

    public static string Serialize(AlertContext context)
    {
        var dto = new AlertContextDto(
            context.Details.ConvertAll(d => new AlertDetailItemDto(
                d.Heading,
                d.Fields.ConvertAll(f => new FieldDto(f.Label, f.Value)),
                d.Body,
                d.IsCodeBlock,
                ToDto(d.Remediation))),
            ToDto(context.Incidents),
            /* #3539 A8e: the tier the alert fired at rides the row. Both SKUs' deliverers fold
               AlertOutcome.Severity into this property before serializing (#2090), so a graded fire on
               either engine persists its grade here with no store change on either side. */
            context.SeverityOverride,
            /* #3598: where the posts went. Already the persisted shape, so it rides through as-is. */
            context.Route,
            /* #3712: whether the fan-out was allowed to run, and why. Already the persisted shape. */
            context.Routing,
            /* #4223: the wait type this firing is about, as structured data. Already the persisted shape. */
            context.WaitType,
            /* #4223: the collector this firing is about, as structured data. Already the persisted shape. */
            context.CollectorName,
            /* #5642: the newest sample's source, instant and fire-time age. */
            context.NewestSample is { } sample
                ? new AlertNewestSampleDto(sample.Source, DateTime.SpecifyKind(sample.InstantUtc, DateTimeKind.Utc), sample.Age.TotalSeconds)
                : null,
            /* #5654: the external source, key and queue row. */
            context.External is { } external ? new AlertExternalDto(external.Source, external.Key, external.PendingId) : null,
            /* #7068: every file a file growth firing is about, beyond the five its card lists. */
            context.FileGrowthFiles,
            /* #7076: the policy job step this firing announced. */
            context.PolicyJobStep,
            /* #7084 part 4: the open engine alert this finding was attached to. Already the persisted shape. */
            context.AttachedTo,
            context.ValueUnit,
            context.AgReplicaIdentity,
            context.StandingFor,
            context.CollectorAddedMsPerRun);
        return JsonSerializer.Serialize(dto);
    }

    /// <summary>
    /// One stored value or threshold as the history surfaces print it: in the unit the row carries
    /// (<see cref="AlertContext.ValueUnit"/>), else in its metric's own.
    /// </summary>
    public static string FormatHistoryValue(string? metricName, double value, string? contextJson)
    {
        /* The text test first: these surfaces format every row, and nearly none carries a unit. */
        if (contextJson is not null && contextJson.Contains("\"ValueUnit\":", StringComparison.Ordinal))
        {
            try
            {
                using var document = JsonDocument.Parse(contextJson);
                if (document.RootElement.ValueKind == JsonValueKind.Object
                    && document.RootElement.TryGetProperty(nameof(AlertContextDto.ValueUnit), out var unit)
                    && unit.ValueKind == JsonValueKind.String)
                {
                    return $"{value:F1} {unit.GetString()}";
                }
            }
            catch (JsonException)
            {
            }
        }

        return PerformanceMonitor.Common.AlertMetricClassifier.FormatHistoryValue(metricName, value);
    }

    /// <summary>
    /// The wait type a persisted alert-history row carries (#4223 Poison Wait notebook), or <c>null</c> when it carries none or
    /// the JSON is unparseable. Reads the one property, for the reason <see cref="TryReadRoute"/> gives.
    /// </summary>
    public static string? TryReadWaitType(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.WaitType), out var waitType)
                || waitType.ValueKind != JsonValueKind.String)
            {
                return null;
            }

            return waitType.GetString();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>The <see cref="AlertContext.PolicyJobStep"/> of a job that was automatically re-armed and announced (#7076).</summary>
    public const string PolicyJobStepReArmed = "ReArmed";

    /// <summary>The <see cref="AlertContext.PolicyJobStep"/> of a job that was escalated, or whose repeat page was sent (#7076).</summary>
    public const string PolicyJobStepEscalated = "Escalated";

    /// <summary>
    /// The policy job step a persisted alert-history row carries (#7076), or <c>null</c> when it carries none or the JSON is
    /// unparseable. Reads the one property, for the reason <see cref="TryReadRoute"/> gives.
    /// </summary>
    public static string? TryReadPolicyJobStep(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.PolicyJobStep), out var step)
                || step.ValueKind != JsonValueKind.String)
            {
                return null;
            }

            return step.GetString();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The names a persisted alert-history row stands for (<see cref="AlertContext.StandingFor"/>), or <c>null</c> when it carries
    /// none or the JSON is unparseable. Reads the one property, for the reason <see cref="TryReadRoute"/> gives.
    /// </summary>
    public static IReadOnlyList<string>? TryReadStandingFor(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.StandingFor), out var names)
                || names.ValueKind != JsonValueKind.Array)
            {
                return null;
            }

            return names.EnumerateArray().Where(n => n.ValueKind == JsonValueKind.String).Select(n => n.GetString()!).ToList();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The added cost per run a persisted alert-history row carries (<see cref="AlertContext.CollectorAddedMsPerRun"/>), or
    /// <c>null</c> when it carries none or the JSON is unparseable.
    /// </summary>
    public static double? TryReadCollectorAddedMsPerRun(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            return document.RootElement.ValueKind == JsonValueKind.Object
                && document.RootElement.TryGetProperty(nameof(AlertContextDto.CollectorAddedMsPerRun), out var added)
                && added.ValueKind == JsonValueKind.Number
                    ? added.GetDouble()
                    : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The collector name a persisted alert-history row carries (#4223 self-monitor notebook), or <c>null</c> when it carries
    /// none or the JSON is unparseable. Reads the one property, for the reason <see cref="TryReadRoute"/> gives.
    /// </summary>
    public static string? TryReadCollectorName(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.CollectorName), out var collectorName)
                || collectorName.ValueKind != JsonValueKind.String)
            {
                return null;
            }

            return collectorName.GetString();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The AG replica incident identity a persisted alert-history row carries (#13872), or <c>null</c> when it carries none or the
    /// JSON is unparseable. Reads the one property, for the reason <see cref="TryReadRoute"/> gives.
    /// </summary>
    public static string? TryReadAgReplicaIdentity(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.AgReplicaIdentity), out var identity)
                || identity.ValueKind != JsonValueKind.String)
            {
                return null;
            }

            return identity.GetString();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The engine alert a persisted analysis-finding row was attached to (#7084 part 4), or <c>null</c> when it carries none
    /// or the JSON is unparseable. Reads the one property, for the reason <see cref="TryReadRoute"/> gives.
    /// </summary>
    public static AlertAttachedToDto? TryReadAttachedTo(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.AttachedTo), out var attached)
                || attached.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            var dto = attached.Deserialize<AlertAttachedToDto>();
            return dto is { Metric: not null } ? dto : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The routing decision a persisted alert-history row carries (#3712), or <c>null</c> when it carries none or the JSON is
    /// unparseable. Reads the one property, for the reason <see cref="TryReadRoute"/> gives: the MCP history read calls this
    /// once per row and the digest reader once per digest-routed row.
    /// </summary>
    public static AlertRoutingDto? TryReadRouting(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.Routing), out var routing)
                || routing.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            var dto = routing.Deserialize<AlertRoutingDto>();
            /* A record with a null Route is a hand-edited or foreign shape; "no decision" is the honest read. */
            return dto is { Route: not null } ? dto : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The routing record a persisted alert-history row carries (#3598), or <c>null</c> when it carries none (a row that never
    /// reached resolution, a resolution row) or the JSON is unparseable. Reads the one property rather than rehydrating the
    /// whole context, because the MCP history read calls this once per row.
    /// </summary>
    public static AlertRouteDto? TryReadRoute(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.Route), out var route)
                || route.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            return route.Deserialize<AlertRouteDto>();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The newest-sample carrier a persisted alert-history row holds (#5642): source label, UTC instant and the age computed
    /// once at fire time. <c>null</c> when the row carries none or the JSON is unparseable. Reads the one property, for the
    /// reason <see cref="TryReadRoute"/> gives. Every surface that shows the age reads it here and never re-measures it.
    /// </summary>
    public static AlertNewestSample? TryReadNewestSample(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.NewestSample), out var sample)
                || sample.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            var dto = sample.Deserialize<AlertNewestSampleDto>();
            return dto is not null && !string.IsNullOrWhiteSpace(dto.Source)
                ? new AlertNewestSample(dto.Source, DateTime.SpecifyKind(dto.InstantUtc, DateTimeKind.Utc),
                    TimeSpan.FromSeconds(Math.Max(0, dto.AgeSeconds)))
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The tier a persisted alert-history row fired at (#3539 A8e), or <c>null</c> when the row carries none (no override
    /// decided it, a resolution row with a null context) or the JSON is unparseable. Reads the one property because the grids
    /// call this once per row and a Details list with remediation actions is the expensive part of a row they do not need.
    /// </summary>
    public static AlertSeverityLevel? TryReadSeverity(string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty(nameof(AlertContextDto.Severity), out var severity)
                || severity.ValueKind != JsonValueKind.String)
            {
                return null;
            }

            /* Name match only, exact: the writer emits the enum's name, and Enum.TryParse on its own would
               also accept a bare digit ("1"), which is the ordinal coupling the string form exists to avoid
               — so the parsed member must spell itself back to the stored text. */
            var text = severity.GetString();
            return Enum.TryParse<AlertSeverityLevel>(text, ignoreCase: false, out var level)
                && string.Equals(Enum.GetName(level), text, StringComparison.Ordinal)
                ? level
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// #2302: just the incidents array, for the generic webhook's <c>{{incidents_json}}</c> token. It uses the same
    /// <see cref="AlertIncidentDto"/> projection <see cref="Serialize"/> embeds in ContextJson. <c>"[]"</c> for a null context
    /// or an alert with no fingerprintable incident, so <c>"incidents": {{incidents_json}}</c> stays well-formed JSON.
    /// </summary>
    public static string SerializeIncidents(AlertContext? context)
    {
        var incidents = ToDto(context?.Incidents);
        return incidents is null ? "[]" : JsonSerializer.Serialize(incidents);
    }

    private static List<AlertIncidentDto>? ToDto(List<AlertIncident>? incidents) =>
        incidents?.ConvertAll(i => new AlertIncidentDto(
            i.DedupKey,
            new List<string>(i.InvolvedObjects),
            i.OccurrenceCount,
            i.WaitRange,
            i.TotalOccurrences,
            i.IncidentStartedUtc,
            i.Database,
            i.LastEventUtc));

    /// <summary>
    /// Serializes a single <see cref="RemediationAction"/> for persistence on a finding row, through the same private
    /// <see cref="ToDto(RemediationAction?)"/> the alert-context write uses, so it round-trips identically to one in an alert's
    /// ContextJson. Returns null when the action is null.
    /// </summary>
    public static string? SerializeAction(RemediationAction? action)
    {
        if (action is null)
            return null;
        return JsonSerializer.Serialize(ToDto(action));
    }

    /// <summary>
    /// Deserializes a finding's persisted <c>remediation_action_json</c> through the same private
    /// <see cref="FromDto(RemediationActionDto?)"/> the alert-context read uses. Returns null for null, blank or garbage JSON
    /// (mirroring <see cref="TryDeserialize"/>), so a corrupt column degrades to "no Apply affordance" rather than throwing.
    /// </summary>
    public static RemediationAction? DeserializeAction(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
            return null;
        try
        {
            return FromDto(JsonSerializer.Deserialize<RemediationActionDto>(json));
        }
        catch
        {
            return null;
        }
    }

    public static bool TryDeserialize(string? json, out AlertContext context)
    {
        context = new AlertContext();
        if (string.IsNullOrWhiteSpace(json))
            return false;

        try
        {
            var dto = JsonSerializer.Deserialize<AlertContextDto>(json);
            if (dto?.Details is null)
                return false;

            /* #3539 A8e: the tier the alert fired at. A row written before the member existed rehydrates it
               null, which is the same state a fire with no override left it in. */
            context.SeverityOverride = dto.Severity;

            /* #3598: the routing record, null on every row written before it existed. */
            context.Route = dto.Route;

            /* #3712: the corroboration gate's decision, null on engine alerts and pre-#3712 rows. */
            context.Routing = dto.Routing;

            /* #4223: the wait type this firing is about, null on every non-Poison-Wait alert and every row
               written before this member existed. */
            context.WaitType = dto.WaitType;
            context.ValueUnit = dto.ValueUnit;
            context.AgReplicaIdentity = dto.AgReplicaIdentity;

            /* #4223: the collector this firing is about, null on every non-Collector-Cost-Regression alert
               and every row written before this member existed. */
            context.CollectorName = dto.CollectorName;
            context.CollectorAddedMsPerRun = dto.CollectorAddedMsPerRun;

            /* #5642: the fire-time sample age, null on every alert without a UTC sample instant and every row
               written before this member existed. */
            context.NewestSample = dto.NewestSample is { } newest && !string.IsNullOrWhiteSpace(newest.Source)
                ? new AlertNewestSample(newest.Source, DateTime.SpecifyKind(newest.InstantUtc, DateTimeKind.Utc),
                    TimeSpan.FromSeconds(Math.Max(0, newest.AgeSeconds)))
                : null;

            /* #7068: the files a file growth firing is about, null on every other alert and every row written before this
               member existed. */
            context.FileGrowthFiles = dto.FileGrowthFiles;

            /* #7076: the policy job step this firing announced, null on every other alert and every row written before this
               member existed. */
            context.PolicyJobStep = dto.PolicyJobStep;

            context.StandingFor = dto.StandingFor;

            /* #5654: the external source that raised this firing, null on every alert not raised through the store's
               submission function and every row written before this member existed. */
            context.External = dto.External is { } external && !string.IsNullOrWhiteSpace(external.Source)
                ? new AlertExternalOrigin(external.Source, external.Key, external.PendingId)
                : null;

            /* #7084 part 4: the engine alert this finding was attached to, null on every other row and every row
               written before this member existed. */
            context.AttachedTo = dto.AttachedTo is { } attached && !string.IsNullOrWhiteSpace(attached.Metric) ? attached : null;

            foreach (var d in dto.Details)
            {
                var item = new AlertDetailItem
                {
                    Heading = d.Heading,
                    Body = d.Body,
                    IsCodeBlock = d.IsCodeBlock,
                    Remediation = FromDto(d.Remediation)
                };
                if (d.Fields is not null)
                {
                    foreach (var f in d.Fields)
                        item.Fields.Add((f.Label, f.Value));
                }
                context.Details.Add(item);
            }

            /* #1140: rehydrate the dedup incidents. Legacy contextJson without the field leaves
               dto.Incidents null -> context.Incidents stays null (backward-compatible). */
            if (dto.Incidents is { Count: > 0 })
            {
                context.Incidents = new List<AlertIncident>(dto.Incidents.Count);
                foreach (var i in dto.Incidents)
                {
                    context.Incidents.Add(new AlertIncident(
                        i.DedupKey ?? string.Empty,
                        i.InvolvedObjects ?? new List<string>(),
                        i.OccurrenceCount,
                        i.WaitRange,
                        TotalOccurrences: i.TotalOccurrences,
                        IncidentStartedUtc: i.IncidentStartedUtc));
                }
            }
            return true;
        }
        catch
        {
            return false;
        }
    }

    private static RemediationActionDto? ToDto(RemediationAction? action)
    {
        if (action is null)
            return null;

        var targets = new List<ForcePlanTargetDto>(action.Targets.Count);
        foreach (var t in action.Targets)
        {
            targets.Add(new ForcePlanTargetDto(
                t.Database,
                t.QueryId,
                t.PlanId,
                t.BestPlanHash,
                t.LatestPlanHash,
                t.LatestCpuPerExecUs,
                t.BestCpuPerExecUs,
                t.RegressionFactor,
                t.ReplicaRole,
                t.ParameterSensitivityCoFired,
                t.BestPlanLastSeenUtc,
                t.BestPlanAgeDays));
        }

        List<DbConfigTargetDto>? dbConfigTargets = null;
        if (action.DbConfigTargets is not null)
        {
            dbConfigTargets = new List<DbConfigTargetDto>(action.DbConfigTargets.Count);
            foreach (var t in action.DbConfigTargets)
                dbConfigTargets.Add(new DbConfigTargetDto(t.Database, (int)t.Setting, t.CurrentValue));
        }

        var rcsiFigures = action.RcsiFigures is { } f
            ? new RcsiInactionFiguresDto(f.BlockingEvents, f.Deadlocks, f.ReaderWriterPct)
            : null;

        // WS3 (percent-autogrowth advisory): persist the file targets so the Recommendations
        // reader can render the copy-paste MODIFY FILE statements on read (the drill-down is
        // ephemeral). Null for every other fact key -> backward-compatible.
        List<FileGrowthTargetDto>? fileGrowthTargets = null;
        if (action.FileGrowthTargets is not null)
        {
            fileGrowthTargets = new List<FileGrowthTargetDto>(action.FileGrowthTargets.Count);
            foreach (var t in action.FileGrowthTargets)
                fileGrowthTargets.Add(new FileGrowthTargetDto(
                    t.Database, t.LogicalFileName, t.CurrentSizeMb, t.CurrentGrowthPercent, t.RecommendedGrowthMb));
        }

        // Per-db RCSI targets (carried on a DB_CONFIG action for the read-time card fan-out).
        // Persist them so the Recommendations reader can fan per-db RCSI cards after the round-
        // trip (the drill-down they came from is ephemeral). Null for every other fact key ->
        // backward-compatible. Never executed from the DB_CONFIG action.
        List<RcsiTargetDto>? rcsiTargets = null;
        if (action.RcsiTargets is not null)
        {
            rcsiTargets = new List<RcsiTargetDto>(action.RcsiTargets.Count);
            foreach (var t in action.RcsiTargets)
                rcsiTargets.Add(new RcsiTargetDto(
                    t.Database,
                    new RcsiInactionFiguresDto(t.Figures.BlockingEvents, t.Figures.Deadlocks, t.Figures.ReaderWriterPct)));
        }

        // WS4 (missing-index advisory): persist the suggested CREATE statements so the Recommendations
        // reader can render them as copy-paste on read (the drill-down is ephemeral). Copy-paste only —
        // no handler, never Apply. Null for every other fact key -> backward-compatible.
        List<MissingIndexTargetDto>? missingIndexTargets = null;
        if (action.MissingIndexTargets is not null)
        {
            missingIndexTargets = new List<MissingIndexTargetDto>(action.MissingIndexTargets.Count);
            foreach (var t in action.MissingIndexTargets)
                missingIndexTargets.Add(new MissingIndexTargetDto(t.Table, t.Impact, t.CreateStatement));
        }

        return new RemediationActionDto(action.FactKey, action.Action, targets, dbConfigTargets,
            rcsiFigures, fileGrowthTargets, rcsiTargets, missingIndexTargets);
    }

    private static RemediationAction? FromDto(RemediationActionDto? dto)
    {
        if (dto is null)
            return null;

        var targets = new List<ForcePlanTarget>(dto.Targets?.Count ?? 0);
        if (dto.Targets is not null)
        {
            foreach (var t in dto.Targets)
            {
                targets.Add(new ForcePlanTarget(
                    t.Database,
                    t.QueryId,
                    t.PlanId,
                    t.BestPlanHash,
                    t.LatestPlanHash,
                    t.LatestCpuPerExecUs,
                    t.BestCpuPerExecUs,
                    t.RegressionFactor,
                    t.ReplicaRole,
                    t.ParameterSensitivityCoFired,
                    t.BestPlanLastSeenUtc,
                    t.BestPlanAgeDays));
            }
        }

        // The ctor's trailing DbConfigTargets defaults to null, so omitting them would silently drop a DB_CONFIG action's
        // targets on the round-trip and make it un-applyable from any persisted context.
        List<DbConfigTarget>? dbConfigTargets = null;
        if (dto.DbConfigTargets is not null)
        {
            dbConfigTargets = new List<DbConfigTarget>(dto.DbConfigTargets.Count);
            foreach (var t in dto.DbConfigTargets)
                dbConfigTargets.Add(new DbConfigTarget(t.Database, (DbConfigSetting)t.Setting, t.CurrentValue));
        }

        // B3 Phase 3: the RCSI risk figures must survive the round-trip so the dialog
        // shows the REAL numbers at apply time. Legacy/non-RCSI JSON without the field
        // deserializes to null -> the disclosure falls back to the finding/weak-case.
        var rcsiFigures = dto.RcsiFigures is { } f
            ? new RcsiInactionFigures(f.BlockingEvents, f.Deadlocks, f.ReaderWriterPct)
            : null;

        // WS3: rebuild the percent-autogrowth file targets from the DTO and PASS them to the
        // ctor (the trailing FileGrowthTargets member defaults to null, so a short call would
        // silently drop them on the round-trip). Legacy JSON without the field -> null.
        List<FileGrowthTarget>? fileGrowthTargets = null;
        if (dto.FileGrowthTargets is not null)
        {
            fileGrowthTargets = new List<FileGrowthTarget>(dto.FileGrowthTargets.Count);
            foreach (var t in dto.FileGrowthTargets)
                fileGrowthTargets.Add(new FileGrowthTarget(
                    t.Database, t.LogicalFileName, t.CurrentSizeMb, t.CurrentGrowthPercent, t.RecommendedGrowthMb));
        }

        // Per-db RCSI targets: rebuild from the DTO and PASS them to the ctor (the trailing
        // RcsiTargets member defaults to null, so a short call would silently drop them on the
        // round-trip — the reader would then fan no RCSI cards). Legacy JSON without the field
        // deserializes to null → backward-compatible.
        List<RcsiTarget>? rcsiTargets = null;
        if (dto.RcsiTargets is not null)
        {
            rcsiTargets = new List<RcsiTarget>(dto.RcsiTargets.Count);
            foreach (var t in dto.RcsiTargets)
                rcsiTargets.Add(new RcsiTarget(
                    t.Database,
                    new RcsiInactionFigures(t.Figures.BlockingEvents, t.Figures.Deadlocks, t.Figures.ReaderWriterPct)));
        }

        // WS4: rebuild the missing-index targets from the DTO and PASS them to the ctor (the trailing
        // MissingIndexTargets member defaults to null, so a short call would silently drop them on the
        // round-trip — the reader would then render no missing-index copy-paste). Legacy JSON without
        // the field deserializes to null → backward-compatible.
        List<MissingIndexTarget>? missingIndexTargets = null;
        if (dto.MissingIndexTargets is not null)
        {
            missingIndexTargets = new List<MissingIndexTarget>(dto.MissingIndexTargets.Count);
            foreach (var t in dto.MissingIndexTargets)
                missingIndexTargets.Add(new MissingIndexTarget(t.Table, t.Impact, t.CreateStatement));
        }

        return new RemediationAction(dto.FactKey, dto.Action, targets, dbConfigTargets, rcsiFigures,
            fileGrowthTargets, rcsiTargets, missingIndexTargets);
    }
}
