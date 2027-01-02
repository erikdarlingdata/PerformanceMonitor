/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The Mute Rules page's form logic, from the shipped <c>mute-rules.js</c> run under Node
/// (<c>mute-rules-harness.mjs</c>): which fields a PATCH carries, the explicit-null clear, the empty-create
/// warning and each server response the page handles. Skipped when Node is not installed.
/// </summary>
public sealed class MuteRulesBehaviourTests
{
    internal static bool TryRun(string scenario, out JsonElement result, string refusal = "")
    {
        result = default;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "mute-rules-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "mute-rules.js"));
        psi.ArgumentList.Add(scenario);
        psi.Environment["MUTE_METRICS"] = JsonSerializer.Serialize(AlertFamily.MetricFamilies.Keys.Append("Unlisted Alert"));
        psi.Environment["MUTE_REFUSAL"] = refusal;

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return false;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the mute rules harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the mute rules harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            result = doc.RootElement.Clone();
            return true;
        }
    }

    [Fact]
    public void ANewRule_EndsIn24Hours_AnEditedRuleKeepsItsOwnEnd_AndAClearedBoxMeansNever()
    {
        if (!TryRun("newRuleEnd", out var r)) return;

        Assert.InRange(r.GetProperty("fresh").GetDouble(), 23.9, 24.0);
        Assert.InRange(r.GetProperty("link").GetDouble(), 23.9, 24.0);
        Assert.Equal("", r.GetProperty("edited").GetString());
        Assert.False(r.GetProperty("cleared").TryGetProperty("expires_at_utc", out _));
    }

    [Fact]
    public void ARepeatSchedule_EmptiesAnUntouchedExpiry_AndNeverOneThePersonSet()
    {
        if (!TryRun("scheduleEnd", out var r)) return;

        var untouched = r.GetProperty("untouched");
        string? End(string step) => untouched.GetProperty(step).GetProperty("end").GetString();
        var start = End("start");
        Assert.NotEqual("", start);
        Assert.Equal("", End("time"));
        Assert.Equal(JsonValueKind.Null, untouched.GetProperty("time").GetProperty("sent").ValueKind);
        Assert.Equal(start, End("timeCleared"));
        Assert.Equal(JsonValueKind.String, untouched.GetProperty("timeCleared").GetProperty("sent").ValueKind);
        Assert.Equal("", End("day"));
        Assert.Equal(start, End("dayCleared"));

        Assert.All(r.GetProperty("typed").EnumerateArray(), e => Assert.Equal("2099-01-01T06:00", e.GetString()));
        Assert.All(r.GetProperty("blanked").EnumerateArray(), e => Assert.Equal("", e.GetString()));
        var stored = r.GetProperty("edited")[0].GetString();
        Assert.NotEqual("", stored);
        Assert.All(r.GetProperty("edited").EnumerateArray(), e => Assert.Equal(stored, e.GetString()));
    }

    [Fact]
    public async Task ARuleThatExpiresBeforeItsFirstWindow_IsRefusedBesideTheExpiryBox()
    {
        var now = DateTime.UtcNow;
        var store = new FakeMuteRuleStore();
        var body = new JsonObject
        {
            ["metric_name"] = "High CPU",
            ["expires_at_utc"] = now.AddHours(3).ToString("o", CultureInfo.InvariantCulture),
            ["recur_start"] = now.AddHours(6).ToString("HH:mm", CultureInfo.InvariantCulture),
            ["recur_end"] = now.AddHours(7).ToString("HH:mm", CultureInfo.InvariantCulture),
            ["recur_time_zone"] = "UTC",
        };
        var refusal = await DarlingMcpAlertTools.CreateMuteRuleCore(store, body.ToJsonString());
        Assert.Equal("invalid", JsonNode.Parse(refusal)!["status"]!.GetValue<string>());
        Assert.Equal(0, store.Count);

        if (!TryRun("refusalBox", out var r, refusal)) return;
        Assert.Equal("expires_at_utc", Assert.Single(r.GetProperty("fields").EnumerateArray()).GetString());
    }

    [Fact]
    public void TheMetricBox_SuggestsTheViewersNames()
    {
        if (!TryRun("metricChoices", out var r)) return;

        Assert.Equal(
            new[]
            {
                "Blocking Detected", "Blocking Wait Time", "Deadlocks Detected", "High CPU", "Capacity at ceiling", "Poison Wait",
                "Runnable Queue", "Client Timeouts", "Long-Running Query", "tempdb Space", "Volume Free Space", "Long-Running Job",
            },
            r.GetProperty("choices").EnumerateArray().Select(c => c.GetString()!));
    }

    [Fact]
    public void APatchCarriesOnlyTheChangedFields_AndNeverEnabled()
    {
        if (!TryRun("patch", out var r)) return;

        Assert.Equal("{\"reason\":\"now quiet\"}", r.GetProperty("onlyChanged").GetRawText());
        Assert.Equal("{}", r.GetProperty("nothing").GetRawText());
        Assert.False(r.GetProperty("withEnabled").GetBoolean());
    }

    /// <summary>#12950: the box holds minutes, so a start or end nobody changed is not sent and keeps its seconds.</summary>
    [Fact]
    public void AnUntouchedStartOrEnd_IsNotSent_AndAChangedOneIs()
    {
        if (!TryRun("untouchedTimes", out var r)) return;

        Assert.Equal("{\"reason\":\"now quiet\"}", r.GetProperty("reasonOnly").GetRawText());
        var changed = r.GetProperty("changedEnd");
        Assert.True(changed.TryGetProperty("expires_at_utc", out _));
        Assert.False(changed.TryGetProperty("starts_at_utc", out _));
    }

    /// <summary>#12950: a half-typed end or daily start has no value in the browser. It is refused, on a second Save too, not sent as
    /// null.</summary>
    [Theory]
    [InlineData("halfTypedEnd", "Expires must be a complete date and time, or blank.")]
    [InlineData("halfTypedDailyStart", "From must be a complete time, or blank.")]
    public void AHalfTypedTime_IsRefused_AndASecondSaveSendsNothingEither(string scenario, string message)
    {
        if (!TryRun(scenario, out var r)) return;

        Assert.Equal(0, r.GetProperty("sent").GetInt32());
        Assert.Equal(message, r.GetProperty("message").GetString());
    }

    [Fact]
    public void ABlankedField_IsSentAsAnExplicitNull()
    {
        if (!TryRun("clear", out var r)) return;

        Assert.Equal("{\"server_name\":null}", r.GetProperty("cleared").GetRawText());
        Assert.Equal("{\"expires_at_utc\":null}", r.GetProperty("expiryCleared").GetRawText());
    }

    [Fact]
    public void AnEmptyCreate_IsRecognised_AndATrimmedBodyHoldsOnlyFilledFields()
    {
        if (!TryRun("empty", out var r)) return;

        Assert.True(r.GetProperty("blank").GetBoolean());
        Assert.True(r.GetProperty("reasonOnly").GetBoolean());
        Assert.False(r.GetProperty("scoped").GetBoolean());
        Assert.Equal("{\"server_name\":\"A\",\"metric_name\":\"M\"}", r.GetProperty("body").GetRawText());
        Assert.Contains("mute EVERY alert", r.GetProperty("warning").GetString());
    }

    [Fact]
    public void AnEditThatTakesTheLastFilterAway_AsksBeforeItIsSent()
    {
        if (!TryRun("editRefusals", out var r)) return;

        Assert.Equal([0, 1], r.GetProperty("emptied").EnumerateArray().Select(n => n.GetInt32()));
        Assert.Equal(1, r.GetProperty("keptFilterSent").GetInt32());
    }

    [Fact]
    public void AnEdit_SendsTheRuleItOpened_AndStaysOpenWhenThatRuleChanged()
    {
        if (!TryRun("editRefusals", out var r)) return;

        var body = r.GetProperty("body");
        Assert.Equal("now quiet", body.GetProperty("reason").GetString());
        Assert.True(body.TryGetProperty("opened", out var opened), "the save does not carry the opened rule");
        Assert.True(JsonElement.DeepEquals(r.GetProperty("original"), opened));
        Assert.True(r.GetProperty("stillOpen").GetBoolean());
        Assert.Equal("changed", r.GetProperty("alert").GetString());
    }

    [Fact]
    public void EachServerResponse_IsInterpretedForThePage()
    {
        if (!TryRun("writes", out var r)) return;

        var exists = r.GetProperty("exists");
        Assert.Equal("exists", exists.GetProperty("kind").GetString());
        Assert.Equal("abc", exists.GetProperty("existingId").GetString());
        var invalid = r.GetProperty("invalid");
        Assert.Equal("invalid", invalid.GetProperty("kind").GetString());
        Assert.Equal("expires_at_utc", invalid.GetProperty("field").GetString());
        Assert.Equal("notfound", r.GetProperty("notfound").GetProperty("kind").GetString());
        Assert.Equal("readonly", r.GetProperty("readonly").GetProperty("kind").GetString());
        Assert.Equal("n1", r.GetProperty("created").GetProperty("rule").GetProperty("id").GetString());
    }

    /* The pin through the product's own matching: the body the page's "Mute this alert" produces is created by
       the real create core and judged by MuteRule.MatchesAt against the context the producer builds for that
       alert (DarlingWorker passes the stored name and the store id; the self-alert family passes its stored label
       and no id). The display name deliberately differs from the stored one. */
    private static async Task<MuteRule> CreateFrom(JsonElement body, int registeredId)
    {
        var store = new FakeMuteRuleStore();
        var result = await DarlingMcpAlertTools.CreateMuteRuleCore(store, body.GetRawText(),
            id => Task.FromResult<string?>(id == registeredId ? "stored-host" : null));
        Assert.Equal("created", DarlingMcpTestData.StatusOf(result));
        var id = (string)JsonNode.Parse(result)!["mute_rule"]!["id"]!;
        return store.Row(id)!;
    }

    [Fact]
    public async Task MuteThisAlert_OnAnEngineRow_MatchesTheProducersContext_AndNotAnotherServer()
    {
        if (!TryRun("bodies", out var r)) return;
        var rule = await CreateFrom(r.GetProperty("engine"), 7);
        var now = DateTime.UtcNow;

        Assert.True(rule.MatchesAt(new AlertMuteContext { ServerName = "stored-host", ServerId = 7, MetricName = "High CPU" }, now));
        Assert.False(rule.MatchesAt(new AlertMuteContext { ServerName = "stored-host", ServerId = 8, MetricName = "High CPU" }, now));
        Assert.False(rule.MatchesAt(new AlertMuteContext { ServerName = "stored-host", ServerId = 7, MetricName = "Blocking" }, now));

        /* High CPU carries no database or wait type, so the narrowed rule comes from a metric that carries both (#12952). */
        var narrowed = await CreateFrom(r.GetProperty("engineDetail"), 7);
        Assert.True(narrowed.MatchesAt(new AlertMuteContext { ServerName = "stored-host", ServerId = 7, MetricName = "Long-Running Query", DatabaseName = "Sales", WaitType = "LCK_M_X" }, now));
        Assert.False(narrowed.MatchesAt(new AlertMuteContext { ServerName = "stored-host", ServerId = 7, MetricName = "Long-Running Query", DatabaseName = "Other", WaitType = "LCK_M_X" }, now));
    }

    [Fact]
    public async Task MuteThisAlert_OnAnEndedAlertsRow_MatchesTheAlertItEnds()
    {
        if (!TryRun("bodies", out var r)) return;
        var rule = await CreateFrom(r.GetProperty("ended"), 7);

        Assert.True(rule.MatchesAt(new AlertMuteContext { ServerName = "stored-host", ServerId = 7, MetricName = "Long-Running Query", DatabaseName = "Sales" }, DateTime.UtcNow));

        var ofDatabase = await CreateFrom(r.GetProperty("endedDatabase"), 7);
        Assert.True(ofDatabase.MatchesAt(new AlertMuteContext { ServerName = "stored-host", ServerId = 7, MetricName = "Database State", DatabaseName = "Sales" }, DateTime.UtcNow));
        Assert.False(ofDatabase.MatchesAt(new AlertMuteContext { ServerName = "stored-host", ServerId = 7, MetricName = "Database State", DatabaseName = "Other" }, DateTime.UtcNow));
    }

    [Fact]
    public async Task MuteThisAlert_OnASelfAlertRow_MatchesItsStoredLabel_AndNotAnotherServer()
    {
        if (!TryRun("bodies", out var r)) return;
        var rule = await CreateFrom(r.GetProperty("self"), 0);
        var now = DateTime.UtcNow;

        Assert.False(r.GetProperty("self").TryGetProperty("server_id", out _));
        Assert.True(rule.MatchesAt(new AlertMuteContext { ServerName = "Monitor Store", MetricName = "Disk Pressure" }, now));
        Assert.False(rule.MatchesAt(new AlertMuteContext { ServerName = "other-host", MetricName = "Disk Pressure" }, now));
    }

    [Fact]
    public void ThePrefill_ParsesDetailText_LikeTheDesktop_AndKeysOnTheIdOnlyWhenOneExists()
    {
        if (!TryRun("prefill", out var r)) return;

        var engine = r.GetProperty("engine");
        Assert.Equal(7, engine.GetProperty("server_id").GetInt32());
        Assert.Equal("stored-host", engine.GetProperty("server_name").GetString());
        var self = r.GetProperty("self");
        Assert.Equal(JsonValueKind.Null, self.GetProperty("server_id").ValueKind);
        Assert.Equal("Monitor Store", self.GetProperty("server_name").GetString());
        Assert.Equal("Display Name", r.GetProperty("oldPayload").GetProperty("server_name").GetString());

        var detail = r.GetProperty("detail");
        Assert.Equal("Sales", detail.GetProperty("database_pattern").GetString());
        Assert.Equal("LCK_M_X", detail.GetProperty("wait_type_pattern").GetString());
        Assert.Equal("Nightly", detail.GetProperty("job_name_pattern").GetString());
        Assert.Equal("SELECT 1 FROM t", detail.GetProperty("query_text_pattern").GetString());
        Assert.Equal(JsonValueKind.Null, r.GetProperty("custom").GetProperty("database_pattern").ValueKind);
        Assert.Equal(200, r.GetProperty("longQuery").GetInt32());
        Assert.Equal(7, r.GetProperty("body").GetProperty("server_id").GetInt32());
    }

    /// <summary>#12952: a pattern the create would refuse is not filled in, and one it accepts is, for every metric.</summary>
    [Fact]
    public void ThePrefill_FillsExactlyThePatternsTheCreateAccepts_ForEveryMetric()
    {
        if (!TryRun("prefillByMetric", out var r)) return;

        foreach (var metric in r.EnumerateObject())
        {
            var accepted = Enum.GetValues<MutePatternField>().Where(f => MuteRulePatternFields.Allows(f, metric.Name)).Select(MuteRulePatternFields.WireName);
            Assert.Equal(accepted.Order(StringComparer.Ordinal), metric.Value.EnumerateArray().Select(f => f.GetString()).Order(StringComparer.Ordinal));
        }

        Assert.Equal(AlertFamily.MetricFamilies.Count + 1, r.EnumerateObject().Count());
    }

    [Fact]
    public void ALinkFillsOnlyTheFieldsTheAppsOwnLinksSend_NotTheReasonSourceStartOrExpiry()
    {
        if (!TryRun("linkPrefill", out var r)) return;

        var parsed = r.GetProperty("parsed");
        Assert.Equal(
            new[] { "client_app_pattern", "database_pattern", "job_name_pattern", "metric_name", "query_text_pattern", "server_id", "server_name", "wait_type_pattern" },
            parsed.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal).ToArray());
        Assert.Equal("Sales", parsed.GetProperty("database_pattern").GetString());
        foreach (var ignored in new[] { "reason", "external_source", "starts_at_utc", "expires_at_utc" })
        {
            Assert.False(parsed.TryGetProperty(ignored, out _), ignored + " was taken from the link");
        }

        // What a save would send: no reason, no source, no start, no expiry.
        var body = r.GetProperty("body");
        Assert.False(body.TryGetProperty("reason", out var reason) && reason.ValueKind == JsonValueKind.String && reason.GetString()!.Length > 0);
        Assert.False(body.TryGetProperty("external_source", out var source) && source.ValueKind == JsonValueKind.String && source.GetString()!.Length > 0);
        Assert.False(body.TryGetProperty("expires_at_utc", out var expires) && expires.ValueKind == JsonValueKind.String);
        Assert.False(body.TryGetProperty("starts_at_utc", out var starts) && starts.ValueKind == JsonValueKind.String);
        Assert.Equal("This form was filled in from a link. Check every field before saving.", r.GetProperty("notice").GetString());
    }

    [Fact]
    public void AnExpiredSession_IsSignInNotReadOnly_AndAnUnparseable2xxIsNotASave()
    {
        if (!TryRun("expiry", out var r)) return;

        Assert.Equal("expired", r.GetProperty("s401").GetProperty("kind").GetString());
        Assert.Equal("readonly", r.GetProperty("s403").GetProperty("kind").GetString());
        Assert.Equal("expired", r.GetProperty("html200").GetProperty("kind").GetString());
        Assert.Equal("expired", r.GetProperty("empty200").GetProperty("kind").GetString());
        Assert.Equal("ok", r.GetProperty("json201").GetProperty("kind").GetString());
        /* The 401 reached the shared sign-in takeover; the 403 did not. */
        Assert.Equal(1, r.GetProperty("after401").GetInt32());
        Assert.Equal(1, r.GetProperty("after403").GetInt32());
    }

    /// <summary>#5654: the form's External source field is empty by default, sends only when filled, clears with an
    /// explicit null, and counts as a scope on its own.</summary>
    [Fact]
    public void TheExternalSourceField_IsEmptyByDefault_AndRidesTheCreateAndPatchBodies()
    {
        if (!TryRun("source", out var r)) return;

        Assert.Equal("{\"server_name\":\"A\"}", r.GetProperty("blank").GetRawText());
        Assert.Equal("{\"server_name\":\"A\",\"external_source\":\"nagios\"}", r.GetProperty("set").GetRawText());
        Assert.False(r.GetProperty("alone").GetBoolean());
        Assert.Equal("{\"external_source\":\"nagios\"}", r.GetProperty("patchSet").GetRawText());
        Assert.Equal("{\"external_source\":null}", r.GetProperty("patchCleared").GetRawText());
        Assert.Equal("{}", r.GetProperty("patchSame").GetRawText());
        Assert.Equal("external_source", r.GetProperty("invalid").GetProperty("field").GetString());
        Assert.Contains("external_source", r.GetProperty("fields").EnumerateArray().Select(e => e.GetString()));
    }

    [Fact]
    public void TheSchedule_TravelsAsOneUnit_AndAOneOffRuleNeverCarriesTheDefaultZone()
    {
        if (!TryRun("schedule", out var r)) return;

        Assert.Equal("{\"server_name\":\"SRV1\",\"metric_name\":\"High CPU\",\"reason\":\"noisy\"}", r.GetProperty("oneOff").GetRawText());
        Assert.Equal("{}", r.GetProperty("oneOffPatch").GetRawText());
        var create = JsonNode.Parse(r.GetProperty("create").GetRawText())!.AsObject();
        Assert.Equal(["Sat", "Sun"], create["recur_days"]!.AsArray().Select(n => n!.GetValue<string>()));
        Assert.Equal("22:00", create["recur_start"]!.GetValue<string>());
        Assert.Equal("02:00", create["recur_end"]!.GetValue<string>());
        Assert.Equal("UTC", create["recur_time_zone"]!.GetValue<string>());
        var everyDay = JsonNode.Parse(r.GetProperty("everyDay").GetRawText())!.AsObject();
        Assert.False(everyDay.ContainsKey("recur_days"));
        Assert.Equal("01:00", everyDay["recur_start"]!.GetValue<string>());
        var daysOnly = JsonNode.Parse(r.GetProperty("daysOnly").GetRawText())!.AsObject();
        Assert.True(daysOnly.ContainsKey("recur_days"));
        Assert.False(daysOnly.ContainsKey("recur_start"));
        Assert.True(r.GetProperty("scheduleAloneIsNotAScope").GetBoolean());

        Assert.Equal("{}", r.GetProperty("unchanged").GetRawText());
        var changed = JsonNode.Parse(r.GetProperty("changedEnd").GetRawText())!.AsObject();
        Assert.Equal(4, changed.Count);
        Assert.Equal("03:00", changed["recur_end"]!.GetValue<string>());
        Assert.Equal("22:00", changed["recur_start"]!.GetValue<string>());
        var cleared = JsonNode.Parse(r.GetProperty("cleared").GetRawText())!.AsObject();
        Assert.Equal(4, cleared.Count);
        Assert.All(cleared, kv => Assert.Null(kv.Value));
        Assert.Equal(4, JsonNode.Parse(r.GetProperty("added").GetRawText())!.AsObject().Count);

        var values = r.GetProperty("values");
        Assert.Equal("22:00", values.GetProperty("recur_start").GetString());
        Assert.Equal(2, values.GetProperty("recur_days").GetArrayLength());
        Assert.Equal("recur_start", r.GetProperty("invalid").GetProperty("field").GetString());
        var cell = r.GetProperty("cell").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Equal("—", cell[0]);
        Assert.EndsWith("(in window now)", cell[1]);
        Assert.EndsWith("(outside window)", cell[2]);
    }

    [Fact]
    public void TheAction_RidesACreateOnlyAsADigest_APatchOnlyWhenChanged_AndTheFormLoadsItFromTheRule()
    {
        if (!TryRun("action", out var r)) return;

        Assert.False(JsonNode.Parse(r.GetProperty("muteCreate").GetRawText())!.AsObject().ContainsKey("action"));
        Assert.False(JsonNode.Parse(r.GetProperty("muteCreateExplicit").GetRawText())!.AsObject().ContainsKey("action"));
        Assert.Equal("digest", r.GetProperty("digestCreate").GetProperty("action").GetString());
        Assert.Equal("{\"action\":\"digest\"}", r.GetProperty("toDigest").GetRawText());
        Assert.Equal("{\"action\":\"mute\"}", r.GetProperty("toMute").GetRawText());
        Assert.Equal("{}", r.GetProperty("unchanged").GetRawText());
        Assert.Equal("{}", r.GetProperty("olderServerRule").GetRawText());
        Assert.Equal("digest", r.GetProperty("loadsDigest").GetString());
        Assert.Equal("mute", r.GetProperty("loadsMissing").GetString());
        Assert.Equal("mute", r.GetProperty("stray").GetString());
    }

    /// <summary>#14157: a rule for one server of a shared name shows that server's address, in the list and before a delete. A rule without an id
    /// is matched by name and covers both servers, so it shows none.</summary>
    [Fact]
    public void ARuleForOneServerOfASharedName_ShowsItsAddress()
    {
        if (!TryRun("sharedNames", out var r)) return;

        foreach (var list in new[] { "scopes", "asked" })
        {
            var texts = r.GetProperty(list).EnumerateArray().Select(e => e.GetString()!).ToArray();
            Assert.Equal(5, texts.Length);
            Assert.Contains("Sales Reporting (sql-a.example.com)", texts[0]);
            Assert.DoesNotContain("sql-b.example.com", texts[0]);
            Assert.Contains("Billing", texts[1]);
            Assert.DoesNotContain("example.com", texts[1]);
            Assert.Contains("Sales Reporting", texts[2]);
            Assert.DoesNotContain("example.com", texts[2]);
            /* The server was renamed after the rule was saved: the rule mutes the server, so it shows the server's name of today. */
            Assert.Contains("Billing", texts[3]);
            Assert.DoesNotContain("Sales Reporting", texts[3]);
            /* The server is gone. */
            Assert.Contains("Sales Reporting", texts[4]);
        }

        Assert.Equal("server_id 1", r.GetProperty("titles")[0].GetString());
    }

    [Fact]
    public void CancellingTheForm_LetsTheSameMuteLinkReopenIt()
    {
        if (!TryRun("reopen", out var r)) return;

        Assert.Equal(JsonValueKind.Null, r.GetProperty("last").ValueKind);
    }
}
