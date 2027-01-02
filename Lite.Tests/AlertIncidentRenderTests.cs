using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Notifications;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Guards <see cref="AlertIncidentRenderer"/> (#1140): incidents project into <see cref="AlertContext.Details"/>
/// so the dedup fingerprint renders on every surface (Teams / Slack / email HTML + plaintext) via the
/// shared detail-item path, without touching any individual renderer.
/// </summary>
public class AlertIncidentRenderTests
{
    private static readonly AlertBranding Branding = new("Test Edition", null);

    [Fact]
    public void Apply_SetsIncidentsAndAppendsDetailWithoutDisturbingExistingOrder()
    {
        var ctx = new AlertContext();
        ctx.Details.Add(new AlertDetailItem { Heading = "Diagnosis" });

        AlertIncidentRenderer.Apply(ctx, new[] { new AlertIncident("key1", new[] { "SalesDB.dbo.Orders" }) });

        Assert.NotNull(ctx.Incidents);
        Assert.Single(ctx.Incidents!);
        Assert.Equal("Diagnosis", ctx.Details[0].Heading); // existing item untouched
        var incident = ctx.Details.Single(d => d.Heading == "Incident");
        Assert.Contains(incident.Fields, f => f.Label == "Dedup Key" && f.Value == "key1");
        Assert.Contains(incident.Fields, f => f.Label == "Involved Objects" && f.Value == "SalesDB.dbo.Orders");
    }

    [Fact]
    public void Apply_NoIncidents_IsNoOp()
    {
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, null);
        AlertIncidentRenderer.Apply(ctx, Array.Empty<AlertIncident>());
        Assert.Null(ctx.Incidents);
        Assert.Empty(ctx.Details);
    }

    [Fact]
    public void Apply_MultipleIncidents_NumbersHeadingsShowsOccurrencesAndWaitRange()
    {
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, new[]
        {
            new AlertIncident("k1", new[] { "db.dbo.A" }, OccurrenceCount: 8, WaitRange: "80-90 s"),
            new AlertIncident("k2", new[] { "db.dbo.B" })
        });

        var first = ctx.Details.Single(d => d.Heading == "Incident 1 of 2");
        var second = ctx.Details.Single(d => d.Heading == "Incident 2 of 2");
        Assert.Contains(first.Fields, f => f.Label == "Occurrences" && f.Value == "8");
        Assert.Contains(first.Fields, f => f.Label == "Wait Range" && f.Value == "80-90 s");
        Assert.DoesNotContain(second.Fields, f => f.Label == "Occurrences"); // count 1 is omitted
    }

    [Fact]
    public void Apply_UnresolvedObjects_RendersPlaceholder()
    {
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, new[] { new AlertIncident("k", Array.Empty<string>()) });
        var incident = ctx.Details.Single(d => d.Heading == "Incident");
        Assert.Contains(incident.Fields, f => f.Label == "Involved Objects" && f.Value == "(unresolved)");
    }

    [Fact]
    public void TeamsPayload_EachFieldsItem_GetsItsOwnLabeledSection()
    {
        /* #2108: the association between an item's fields IS the item boundary — a flat fact list
           loses it. Each Fields-carrying detail item becomes its own section of the Teams card, titled by
           its heading and carrying ONLY its own facts; advice prose stays folded into the lead
           facts, because it is commentary on the whole alert. */
        var ctx = new AlertContext();
        ctx.Details.Add(new AlertDetailItem
        {
            Heading = "Deadlock 1 of 2",
            Fields = new() { ("Database", "SalesDB"), ("Dedup Key", "aaa") }
        });
        ctx.Details.Add(new AlertDetailItem
        {
            Heading = "Deadlock 2 of 2",
            Fields = new() { ("Database", "OtherDb"), ("Dedup Key", "bbb") }
        });
        ctx.Details.Add(new AlertDetailItem { Heading = "Check the graph", Body = "Advice prose." });

        var payload = WebhookAlertService.BuildTeamsPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx);

        var card = TeamsCard.Parse(payload);
        /* One section per Fields item, and no snooze footer (Branding has none here). */
        Assert.Equal(2, card.Sections.Count);

        Assert.Contains("Deadlocks Detected", card.Title);
        Assert.Contains(card.Facts, f => f.Title == "Advice");

        var first = card.Sections[0];
        Assert.Equal("Deadlock 1 of 2", first.Heading);
        Assert.Equal([("Database", "SalesDB"), ("Dedup Key", "aaa")], first.Facts);

        var second = card.Sections[1];
        Assert.Equal("Deadlock 2 of 2", second.Heading);
        Assert.Contains(second.Facts, f => f.Value == "bbb");
    }

    /// <summary>
    /// #3313: the delivery filter's output renders correctly on every shared surface. The filter removes a
    /// stale incident's item and appends a one-line footer; this pins that all four renderers — Teams facts,
    /// Slack fields, and the two independently-built email bodies — show the surviving fingerprint and the
    /// footer, and none of them shows the stale one.
    ///
    /// <para>Lite and Darling share these builders, so a delivery pin on one SKU's service says nothing
    /// about whether the other's renderers handle the shape. Read from the filter's own constants rather
    /// than a copy of its text: a footer whose wording changed while this pin kept passing against the old
    /// string would be asserting nothing.</para>
    /// </summary>
    [Fact]
    public void AFilteredContext_RendersItsSurvivorAndFooter_OnEveryVehicle()
    {
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, new[]
        {
            new AlertIncident("stale-fingerprint", new[] { "SalesDb.dbo.Orders" }),
            new AlertIncident("fresh-fingerprint", new[] { "SalesDb.dbo.Shipments" })
        });

        var render = IncidentDeliveryFilter.ForDelivery(ctx, null, new[] { "fresh-fingerprint" });
        var filtered = render.Context;
        Assert.Equal(1, render.SuppressedIncidentCount);

        var teams = WebhookAlertService.BuildTeamsPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: filtered);
        var slack = WebhookAlertService.BuildSlackPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: filtered);
        var (html, plain) = EmailTemplateBuilder.BuildAlertEmail(
            "Deadlocks Detected", "S1", "2", "n/a", 15, Branding, filtered);

        foreach (var vehicle in new[] { teams, slack, html, plain })
        {
            Assert.Contains("fresh-fingerprint", vehicle);
            /* The held-back incident's own item stays off the card. Its key rides the footer (#10433). */
            Assert.DoesNotContain("SalesDb.dbo.Orders", vehicle);
            Assert.Contains("stale-fingerprint", vehicle);
            Assert.Contains(IncidentDeliveryFilter.OtherIncidentsHeading, vehicle);
            Assert.Contains(IncidentDeliveryFilter.OtherIncidentsLabel, vehicle);
        }
    }

    /// <summary>
    /// The delivery filter's two hand-rolled copies — the filtered render and the roster press
    /// (<see cref="IncidentDeliveryFilter"/>'s WithRoster remarks explain why they enumerate members rather
    /// than clone) — must carry every member the render reads. Stated two ways, because either alone rots
    /// silently: the census is a reflection pin of <see cref="AlertContext"/>'s whole public member set, so
    /// a member added to the type is a decision about the copies rather than an accident; and the carry
    /// half sets the members a COPY must keep and reads them back off both copies, so a copy that forgets
    /// one goes red here. Exact, not a floor, so a REMOVAL is a decision too.
    /// </summary>
    [Fact]
    public void TheDeliveryFilterCopies_CarryEveryRenderMember_TheCensusPinsAlertContext()
    {
        var census = typeof(AlertContext).GetProperties()
            .Select(p => p.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(
            new[]
            {
                /* #10433: CurrentValueForDelivery is read off the UNFILTERED context to build the render's CurrentValue, so neither copy carries the function.
                   #7041: EmailHtmlBody and EmailSubject belong to the Daily Health Report, which carries no incidents, so no delivery filter or split copy touches it.
                   #13544: IncidentOnlyKeysAlert is read by PerEventNotification.Splits, on the deliverer's own context before any copy is made.
                   #14641: MuteEventsOutsideIncidents is read by MuteJudgment.JudgeSplit, also before any copy.
                   The copies deliberately leave them out. */
                "AgReplicaIdentity", "AttachedTo", "AttachmentFileName", "AttachmentXml", "CollectorAddedMsPerRun", "CollectorName", "CurrentValueForDelivery", "Details",
                "EmailHtmlBody", "EmailSubject", "EscalationBypassesCooldown", "External", "FileGrowthFiles", "IncidentOnlyKeysAlert", "Incidents", "MuteEventsOutsideIncidents", "NewestSample", "PolicyJobStep", "Route", "RouteSeverity", "Routing", "SeverityOverride", "StandingFor", "ValueUnit", "WaitType"
            },
            census);

        var context = AgAlertContexts.ForReplica("OrdersAG", "REPLICA-A");
        context.SeverityOverride = AlertSeverityLevel.Critical;
        /* #5654: the external origin rides every copy, so a delivered card keeps its title mark. */
        context.External = new AlertExternalOrigin("billing", "queue-depth", 1);
        context.CollectorAddedMsPerRun = 70;
        context.AttachmentXml = "<graph/>";
        context.AttachmentFileName = "deadlock_graph.xml";
        /* #5641: a tier escalation's cooldown bypass rides every copy (the cooldown reads it off the context it is handed). */
        context.EscalationBypassesCooldown = true;
        /* #5642: the fire-time sample age rides every copy, so the delivered body prints the age line. */
        context.NewestSample = new AlertNewestSample("CPU", new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc), TimeSpan.FromSeconds(45));
        AlertIncidentRenderer.Apply(context, new[]
        {
            new AlertIncident("stale-census", new[] { "SalesDb.dbo.Orders" }),
            new AlertIncident("fresh-census", new[] { "SalesDb.dbo.Shipments" })
        });

        var filtered = IncidentDeliveryFilter.ForDelivery(context, null, new[] { "fresh-census" }).Context;
        var pressed = IncidentDeliveryFilter.ForDelivery(
            context, null, deliverableDedupKeys: null,
            aggregateRoster: new AlertDetailItem { Heading = "roster-census" }).Context;

        Assert.NotNull(filtered);
        Assert.NotNull(pressed);
        Assert.NotSame(context, filtered);
        Assert.NotSame(context, pressed);

        /* The two copies carry different halves (both deliberate): the FILTERED render resolves the
           attachment from the incidents it KEEPS (none here, so none — the alert-level graph may belong
           to a held-back incident) and keeps only the delivered incident, while the roster press copies
           the alert-level pair and the whole incident list as-is (the press filters nothing). Severity and
           the identity are identical on both. */
        foreach (var copy in new[] { filtered!, pressed! })
        {
            Assert.Equal(AlertSeverityLevel.Critical, copy.SeverityOverride);
            Assert.Equal("OrdersAG:REPLICA-A", copy.AgReplicaIdentity);
            Assert.Equal(context.External, copy.External);
            Assert.Equal(context.NewestSample, copy.NewestSample);
            Assert.Equal(70, copy.CollectorAddedMsPerRun);
            Assert.True(copy.EscalationBypassesCooldown);
        }

        /* The per-event split's messages are the third copy; each is delivered (and cooled down) on its own. */
        foreach (var message in PerEventNotification.Split(context, 10))
        {
            Assert.True(message.Context.EscalationBypassesCooldown);
        }

        /* And an alert that is NOT an escalation stays unflagged through every copy (the default is not forced on). */
        var plain = AgAlertContexts.ForReplica("OrdersAG", "REPLICA-A");
        AlertIncidentRenderer.Apply(plain, new[] { new AlertIncident("fresh-census", new[] { "SalesDb.dbo.Shipments" }) });
        Assert.False(IncidentDeliveryFilter.ForDelivery(plain, null, new[] { "fresh-census" }).Context!.EscalationBypassesCooldown);

        Assert.Null(filtered!.AttachmentXml);
        Assert.Null(filtered!.AttachmentFileName);
        Assert.Equal(new[] { "fresh-census" }, filtered!.Incidents!.Select(i => i.DedupKey).ToArray());

        Assert.Equal("<graph/>", pressed!.AttachmentXml);
        Assert.Equal("deadlock_graph.xml", pressed!.AttachmentFileName);
        Assert.Equal(new[] { "stale-census", "fresh-census" }, pressed!.Incidents!.Select(i => i.DedupKey).ToArray());
    }

    [Fact]
    public void DedupKey_RendersOnTeamsSlackAndBothEmailBodies()
    {
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, new[] { new AlertIncident("fingerprint-abc", new[] { "SalesDB.dbo.Orders" }) });

        var teams = WebhookAlertService.BuildTeamsPayload("Blocking Detected", "S1", "8", "n/a", Branding, context: ctx);
        var slack = WebhookAlertService.BuildSlackPayload("Blocking Detected", "S1", "8", "n/a", Branding, context: ctx);
        var (html, plain) = EmailTemplateBuilder.BuildAlertEmail("Blocking Detected", "S1", "8", "n/a", 15, Branding, ctx);

        Assert.Contains("fingerprint-abc", teams);
        Assert.Contains("fingerprint-abc", slack);
        Assert.Contains("fingerprint-abc", html);
        Assert.Contains("fingerprint-abc", plain);
    }

    /// <summary>
    /// #2710: the Datadog-parity resource_name/env tags — promoted to the LEAD section/fields
    /// (not just nested inside the per-incident "Incident" item #1140 already renders), so a
    /// reader/automation scanning only the top-level facts sees what the alert is about, matching
    /// Datadog's <c>resource_name:</c> tag. First incident wins on a multi-incident alert, same
    /// anchor <c>DerivePagerDutyDedupKey</c> already uses.
    /// </summary>
    [Fact]
    public void ResourceNameAndDatabase_PromotedToTopLevel_OnTeamsAndSlack()
    {
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, new[]
        {
            new AlertIncident("k1", new[] { "SalesDB.dbo.Orders" }, Database: "SalesDB"),
            new AlertIncident("k2", new[] { "OtherDb.dbo.Widgets" }, Database: "OtherDb"),
        });

        var teams = WebhookAlertService.BuildTeamsPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx);
        var leadFacts = TeamsCard.Parse(teams).Facts;
        Assert.Contains(("Resource", "SalesDB.dbo.Orders"), leadFacts);
        Assert.Contains(("Database", "SalesDB"), leadFacts);

        var slack = WebhookAlertService.BuildSlackPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx);
        Assert.Contains("*Resource:*\\nSalesDB.dbo.Orders", slack);
        Assert.Contains("*Database:*\\nSalesDB", slack);
    }

    [Fact]
    public void ResourceNameAndDatabase_Absent_WhenAlertHasNoIncident()
    {
        var teams = WebhookAlertService.BuildTeamsPayload("High CPU", "S1", "97%", "90%", Branding);
        var slack = WebhookAlertService.BuildSlackPayload("High CPU", "S1", "97%", "90%", Branding);

        Assert.DoesNotContain(TeamsCard.Parse(teams).Facts, f => f.Title == "Resource");
        Assert.DoesNotContain("Resource:", slack);
    }

    /// <summary>
    /// Review catch (#2710): a caller can pass a blank display object through
    /// <see cref="AlertFingerprint.ForKey"/> without going through the object-filtering
    /// <see cref="AlertFingerprint.ForObjects"/> callers get — the joined resource_name must not
    /// render as a labeled-but-empty tag in that case, the exact failure the design otherwise avoids
    /// by omitting the tag entirely on a null.
    /// </summary>
    [Fact]
    public void ResourceName_Absent_WhenInvolvedObjectsIsBlank()
    {
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, new[] { new AlertIncident("k", new[] { "" }) });

        var teams = WebhookAlertService.BuildTeamsPayload("Low Disk Space", "S1", "5%", "10%", Branding, context: ctx);
        Assert.DoesNotContain(TeamsCard.Parse(teams).Facts, f => f.Title == "Resource");
    }

    /// <summary>
    /// #3297, the constraint the fix had to satisfy to be safe: an ENGINE alert's detail text is
    /// <see cref="AlertDetailText.Flatten"/> of its own context, built that way at every
    /// <c>AlertEngine</c> fire site. So carrying the detail text on top of the structured render would
    /// print the same content twice on every channel — a regression in precisely the alerts that already
    /// read correctly (blocking, deadlocks), which are the ones populating a structured context.
    /// <para>Asserted by counting a marker from the flattened text rather than comparing whole payloads,
    /// because every builder stamps <c>DateTime.UtcNow</c> and a byte comparison would be a clock race.
    /// One marker in, one marker out, on all four channels and both email bodies.</para>
    /// </summary>
    [Fact]
    public void AnEngineAlertsFlattenedDetail_IsNotRenderedTwice_OnAnyChannel()
    {
        const string Marker = "SalesDB.dbo.Orders";
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, new[] { new AlertIncident("fingerprint-abc", new[] { Marker }) });
        var flattened = AlertDetailText.Flatten(ctx)!;
        Assert.Contains(Marker, flattened, StringComparison.Ordinal);

        static int Count(string haystack, string needle)
        {
            int n = 0, i = 0;
            while ((i = haystack.IndexOf(needle, i, StringComparison.Ordinal)) >= 0) { n++; i += needle.Length; }
            return n;
        }

        var teamsWithout = WebhookAlertService.BuildTeamsPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx);
        var teamsWith = WebhookAlertService.BuildTeamsPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx, detailText: flattened);
        Assert.Equal(Count(teamsWithout, Marker), Count(teamsWith, Marker));

        var slackWithout = WebhookAlertService.BuildSlackPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx);
        var slackWith = WebhookAlertService.BuildSlackPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx, detailText: flattened);
        Assert.Equal(Count(slackWithout, Marker), Count(slackWith, Marker));

        var pdWithout = WebhookAlertService.BuildPagerDutyPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, "rk", context: ctx);
        var pdWith = WebhookAlertService.BuildPagerDutyPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, "rk", context: ctx, detailText: flattened);
        Assert.Equal(Count(pdWithout, Marker), Count(pdWith, Marker));

        var genericWithout = WebhookAlertService.BuildGenericPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx);
        var genericWith = WebhookAlertService.BuildGenericPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx, detailText: flattened);
        Assert.Equal(Count(genericWithout, Marker), Count(genericWith, Marker));

        var (htmlWithout, plainWithout) = EmailTemplateBuilder.BuildAlertEmail("Deadlocks Detected", "S1", "2", "n/a", 15, Branding, ctx);
        var (htmlWith, plainWith) = EmailTemplateBuilder.BuildAlertEmail("Deadlocks Detected", "S1", "2", "n/a", 15, Branding, ctx, flattened);
        Assert.Equal(Count(htmlWithout, Marker), Count(htmlWith, Marker));
        Assert.Equal(Count(plainWithout, Marker), Count(plainWith, Marker));
    }

    /// <summary>
    /// The complement, so the pin above cannot be satisfied by a channel that simply ignores the detail
    /// text: an alert carrying prose the context does NOT already say adds that prose on every channel.
    /// A pin that only ever asserts an absence is green whether the feature exists or not.
    /// </summary>
    [Fact]
    public void IndependentProse_IsAdded_OnEveryChannel()
    {
        const string Prose = "Run the --backfill-rollups operator action, then RESTART the service.";
        var ctx = new AlertContext();
        AlertIncidentRenderer.Apply(ctx, new[] { new AlertIncident("fingerprint-abc", new[] { "SalesDB.dbo.Orders" }) });

        Assert.Contains(Prose, WebhookAlertService.BuildTeamsPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx, detailText: Prose), StringComparison.Ordinal);
        Assert.Contains(Prose, WebhookAlertService.BuildSlackPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx, detailText: Prose), StringComparison.Ordinal);
        Assert.Contains(Prose, WebhookAlertService.BuildPagerDutyPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, "rk", context: ctx, detailText: Prose), StringComparison.Ordinal);
        Assert.Contains(Prose, WebhookAlertService.BuildGenericPayload("Deadlocks Detected", "S1", "2", "n/a", Branding, context: ctx, detailText: Prose), StringComparison.Ordinal);

        var (html, plain) = EmailTemplateBuilder.BuildAlertEmail("Deadlocks Detected", "S1", "2", "n/a", 15, Branding, ctx, Prose);
        Assert.Contains(System.Net.WebUtility.HtmlEncode(Prose), html, StringComparison.Ordinal);
        Assert.Contains(Prose, plain, StringComparison.Ordinal);
    }
    /* ---------------- Slack's per-section field ceiling (#3442) ----------------
       Slack rejects a section block whose `fields` array holds more than 10 items, and it rejects the
       whole message rather than the block — so a body that grows past the ceiling is not a degraded
       alert, it is no alert. Nothing upstream bounds the field count of one item: the forensic detail,
       the dedup metadata, the occurrence counts, the incident start and #3442's per-party deadlock facts
       all land on the same item from different producers. The split lives in the Slack builder for that
       reason, so no producer has to know what the others contributed. */

    private const int SlackFieldsPerSection = 10;

    private static List<System.Text.Json.JsonElement> SlackSections(string payload)
    {
        using var doc = System.Text.Json.JsonDocument.Parse(payload);
        return doc.RootElement.GetProperty("attachments")[0].GetProperty("blocks").EnumerateArray()
            .Where(b => b.TryGetProperty("fields", out _))
            .Select(b => b.Clone())
            .ToList();
    }

    private static AlertContext ItemWithFields(int count)
    {
        var item = new AlertDetailItem { Heading = "Deadlock" };
        for (var n = 0; n < count; n++)
        {
            item.Fields.Add(($"Fact {(char)('A' + n)}", $"value {n}"));
        }

        var ctx = new AlertContext();
        ctx.Details.Add(item);
        return ctx;
    }

    [Fact]
    public void SlackFieldSections_StayInsideTheCeiling_AndLoseNoField()
    {
        /* 13 fields plus the heading entry is 14, which one section cannot carry. */
        var ctx = ItemWithFields(13);
        var sections = SlackSections(
            WebhookAlertService.BuildSlackPayload("Deadlocks Detected", "S1", "1", "n/a", Branding, context: ctx));

        var detailSections = sections.Skip(1).ToList();   // sections[0] is the lead server/value block
        Assert.True(detailSections.Count > 1, "13 fields still rendered as a single section");

        var entries = new List<string>();
        foreach (var section in detailSections)
        {
            var fields = section.GetProperty("fields").EnumerateArray().ToList();
            Assert.InRange(fields.Count, 1, SlackFieldsPerSection);
            entries.AddRange(fields.Select(f => f.GetProperty("text").GetString()!));
        }

        /* Split, not sampled: the heading entry and all 13 facts arrive, in order. */
        Assert.Equal(14, entries.Count);
        Assert.Equal("*Deadlock*", entries[0]);
        Assert.Equal(
            Enumerable.Range(0, 13).Select(n => $"*Fact {(char)('A' + n)}:*\n{"value " + n}").ToList(),
            entries.Skip(1).ToList());
    }

    [Fact]
    public void SlackFieldSections_DoNotSplitWhatFits()
    {
        /* The discriminator for the pin above: at nine fields plus the heading the item is one section, so
           a "split" assertion cannot be satisfied by a builder that splits unconditionally. */
        var ctx = ItemWithFields(9);
        var sections = SlackSections(
            WebhookAlertService.BuildSlackPayload("Deadlocks Detected", "S1", "1", "n/a", Branding, context: ctx));

        var detail = Assert.Single(sections.Skip(1));
        Assert.Equal(SlackFieldsPerSection, detail.GetProperty("fields").GetArrayLength());
    }

    [Fact]
    public void SlackLeadSection_IsAlsoSubjectToTheCeiling()
    {
        /* The lead block builds its own field list and would cross the ceiling by the same route; it goes
           through the same splitter rather than a second rule. */
        foreach (var section in SlackSections(
            WebhookAlertService.BuildSlackPayload("High CPU", "S1", "97%", "90%", Branding)))
        {
            Assert.InRange(section.GetProperty("fields").GetArrayLength(), 1, SlackFieldsPerSection);
        }
    }
}
