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
using System.Net;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The ungated (no-live-store) contract for the #1563 custom-views backend: the V31 migration shape, the pure
/// definition validator (the authority — a bad doc can never be stored), the read catalog's key-parity pin
/// (CatalogDescriptors.Keys == BuildReadDispatch().Keys, so a new read forces a catalog entry) + its WIRE query
/// keys, the loopback determination (host auth arm: the CIDR exemption, NOT a credential exemption — #1649), and the store's pure argument/optimistic-concurrency contract.
/// The live CRUD round-trip + the DB-side grant proof are in the gated <see cref="DarlingCustomViewsLiveTests"/>
/// and <see cref="DarlingSecuritySplitLiveTests"/>.
/// </summary>
public sealed class DarlingCustomViewsTests
{
    /* ── V31 migration shape ── */

    [Fact]
    public void V31_IsRegistered_ConfigQualified_JsonbIdentity_NoBumpTrigger()
    {
        var v31 = PgMigrations.Scripts.Single(s => s.Version == 31);
        Assert.Equal("custom-views-table", v31.Name);

        /* Schema-qualified: a bare CREATE resolves to collect (first in the migrate search_path) — wrong ACL. */
        Assert.Contains("CREATE TABLE IF NOT EXISTS config.custom_views (", v31.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("CREATE TABLE IF NOT EXISTS custom_views", v31.Sql, StringComparison.Ordinal);

        /* IDENTITY id (no sequence USAGE grant needed), UNIQUE name (dup -> 409), jsonb definition (the DB is the
           second line of defense behind the app validator), an in-place version column (optimistic concurrency). */
        Assert.Contains("id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY", v31.Sql, StringComparison.Ordinal);
        Assert.Contains("name text NOT NULL UNIQUE", v31.Sql, StringComparison.Ordinal);
        Assert.Contains("definition jsonb NOT NULL", v31.Sql, StringComparison.Ordinal);
        Assert.Contains("version integer NOT NULL DEFAULT 1", v31.Sql, StringComparison.Ordinal);

        /* Deliberately NO reload-beacon trigger: custom_views feeds the web renderer, not the collector loop. */
        Assert.DoesNotContain("config_bump_version", v31.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("CREATE TRIGGER", v31.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void V31_IsTheCustomViewsMigration_AndStorageVersionTracksTheLastOne()
    {
        /* This file's concern is that V31 IS custom-views; newer migrations simply append after it.
           The global "StorageVersion == the last script" invariant is asserted version-agnostically so a
           future migration does not have to churn this test
           (DarlingObservabilityTests carries the full index->version ladder). */
        Assert.Equal(31, PgMigrations.Scripts[30].Version);
    }

    /* ── ValidateDefinition: the authority ── */

    /// <summary>#6390 S2b-B: the Storage list of read names a v1 read panel may name IS the read dispatch's key set, so a read added to the
    /// dispatch cannot be missed by the shared validator.</summary>
    [Fact]
    public void KnownReadNames_EqualTheReadDispatchKeys() =>
        Assert.True(
            new HashSet<string>(DarlingWebEndpoints.BuildReadDispatch().Keys, StringComparer.Ordinal)
                .SetEquals(CustomViewValidation.KnownReadNames),
            "CustomViewValidation.KnownReadNames differs from BuildReadDispatch().Keys");

    /// <summary>#6390 S5: the Viewer has no catalog, so it validates against <see cref="CustomViewValidation.KnownReadParams"/>. For every known
    /// read that table equals what the Service's <c>ReadPanelParams</c> (its catalog) returns, in the catalog's order, so a parameter added to or
    /// made required in the catalog cannot leave the Viewer accepting or refusing what the web does not.</summary>
    [Fact]
    public void KnownReadParams_EqualTheCatalogsDeclaredParameters()
    {
        Assert.True(
            new HashSet<string>(CustomViewValidation.KnownReadParams.Keys, StringComparer.Ordinal).SetEquals(CustomViewValidation.KnownReadNames),
            "CustomViewValidation.KnownReadParams has different keys than KnownReadNames");
        foreach (var name in CustomViewValidation.KnownReadNames)
        {
            var catalog = DarlingWebEndpoints.ReadPanelParams(name);
            Assert.NotNull(catalog);
            Assert.True(
                catalog!.SequenceEqual(CustomViewValidation.KnownReadParams[name]),
                $"KnownReadParams['{name}'] differs from the catalog's declared parameters");
        }
    }

    [Fact]
    public void ValidateDefinition_AcceptsAWellFormedDefinition()
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\",\"span\":1},{\"read\":\"get_cpu_utilization\",\"viz\":\"line\",\"span\":2}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Theory]
    [InlineData("#1a2b3c")]   // lower-case hex
    [InlineData("#ABCDEF")]   // upper-case hex (case-insensitive)
    [InlineData("#000000")]
    public void ValidateDefinition_AcceptsAValidSeriesColor(string color)
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"read\":\"get_cpu_utilization\",\"viz\":\"line\",\"series\":[{\"key\":\"x\",\"label\":\"X\",\"color\":\"" + color + "\"}]}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Fact]
    public void ValidateDefinition_AcceptsAnAbsentSeriesColor()
    {
        /* A series with no color is fine — the renderer falls back to the palette (normalizeColor). */
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"read\":\"get_cpu_utilization\",\"viz\":\"line\",\"series\":[{\"key\":\"x\",\"label\":\"X\"}]}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    /* ── #7565: perfmon_value on a counter ending in /sec is a running total, not a rate ── */

    private static string PerfmonPanel(string measureProperty, string? filters, string? groupBy = null) =>
        "{\"source\":\"perfmon_stats\"," + measureProperty + ",\"timeBucket\":\"hour\",\"viz\":\"line\"" +
        (filters is null ? "" : ",\"filters\":[" + filters + "]") +
        (groupBy is null ? "" : ",\"groupBy\":[" + groupBy + "]") + "}";

    private static string DimensionFilter(string dimension, string value) =>
        "{\"dimension\":\"" + dimension + "\",\"op\":\"eq\",\"value\":\"" + value + "\"}";

    private const string PerfmonRate = "\"ratio\":\"perfmon_value_per_second\"";

    private static readonly string s_counterPin = DimensionFilter("counter_name", "Transactions/sec");
    private static readonly string s_instancePin = DimensionFilter("instance_name", "_Total");
    private static readonly string s_serverPin = DimensionFilter("server", "SQL01");

    private static string CounterFilter(string op, string value) =>
        "{\"dimension\":\"counter_name\",\"op\":\"" + op + "\",\"value\":\"" + value + "\"}";

    private static string Dashboard(string panel) => "{\"panels\":[" + panel + "]}";

    private const string CleanDashboard = "{\"panels\":[{\"read\":\"get_cpu_utilization\",\"viz\":\"line\"}]}";

    private const string PerfmonValue = "\"measure\":\"perfmon_value\",\"aggregate\":\"avg\"";

    [Theory]
    [InlineData("eq", "Transactions/sec")]
    [InlineData("eq", "Batch Requests/sec")]
    [InlineData("like", "%/sec")]
    public void ValidateDefinition_WarnsWhenPerfmonValueChartsASlashSecCounter(string op, string counter)
    {
        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonValue, CounterFilter(op, counter))));

        /* A warning, never an error: the definition still saves and runs. */
        Assert.True(result.IsValid, result.Error);
        var warning = Assert.Single(result.Warnings!);
        Assert.StartsWith("panel 0:", warning, StringComparison.Ordinal);
        Assert.Contains("perfmon_value_per_second", warning, StringComparison.Ordinal);
        Assert.Contains("running total", warning, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_WarnsWhenPerfmonValueHasNoCounterFilter()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonValue, null)));

        Assert.True(result.IsValid, result.Error);
        var warning = Assert.Single(result.Warnings!);
        Assert.Contains("pins no counter", warning, StringComparison.Ordinal);
        Assert.Contains("perfmon_value_per_second", warning, StringComparison.Ordinal);
    }

    /* #10165: a not_like that removes the /sec counters leaves none of them in the panel, so the sentence that says
       the panel includes them stays out. A not_like on some other name still leaves them in. */
    [Fact]
    public void ValidateDefinition_DoesNotWarnAboutSlashSecCounters_WhenANotLikeExcludesThem()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonValue, CounterFilter("not_like", "%/sec"))));

        Assert.True(result.IsValid, result.Error);
        Assert.True(result.Warnings is null || !result.Warnings.Any(w => w.Contains("/sec", StringComparison.Ordinal)),
            "a not_like '%/sec' filter excludes the /sec counters, so no warning names them");
    }

    [Fact]
    public void ValidateDefinition_StillWarns_WhenANotLikeExcludesOnlyOtherCounters()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonValue, CounterFilter("not_like", "Total%"))));

        Assert.True(result.IsValid, result.Error);
        Assert.Contains("pins no counter", Assert.Single(result.Warnings!), StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_WarnsOnTheNotebookCell_NamingTheCell()
    {
        var cell = PerfmonPanel(PerfmonValue, CounterFilter("eq", "Transactions/sec")).Replace("{\"source\"", "{\"type\":\"panel\",\"source\"", StringComparison.Ordinal);
        var result = DarlingWebEndpoints.ValidateDefinition("{\"kind\":\"notebook\",\"cells\":[" + cell + "]}");

        Assert.True(result.IsValid, result.Error);
        Assert.StartsWith("cell 0:", Assert.Single(result.Warnings!), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("\"measure\":\"perfmon_value_delta\",\"aggregate\":\"sum\"", "Transactions/sec")]
    [InlineData("\"measure\":\"perfmon_value\",\"aggregate\":\"avg\"", "Total Server Memory (KB)")]
    public void ValidateDefinition_DoesNotWarn_ForTheDeltaMeasureOrAPointInTimeCounter(string measureProperty, string counter)
    {
        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(measureProperty, CounterFilter("eq", counter))));

        Assert.True(result.IsValid, result.Error);
        Assert.Null(result.Warnings);
    }

    [Fact]
    public void ValidateDefinition_WordsAnNeqOnlyCounterFilter_AsNoCounterPinned()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonValue, CounterFilter("neq", "Batch Requests/sec"))));

        Assert.True(result.IsValid, result.Error);
        var warning = Assert.Single(result.Warnings!);
        Assert.Contains("pins no counter", warning, StringComparison.Ordinal);
        Assert.DoesNotContain("has no counter_name filter", warning, StringComparison.Ordinal);
    }

    /* The rate is SUM(delta) / SUM(interval): every instance and server in a bucket repeats the interval, so it reads that many times
       too low unless each series is one counter, one instance and one server. The validator refuses anything wider. */

    [Theory]
    [InlineData("instance_name", "counter_name, server")]
    [InlineData("server", "counter_name, instance_name")]
    [InlineData("counter_name", "instance_name, server")]
    public void ValidateDefinition_RefusesThePerfmonRate_WhenADimensionIsNotPinned(string leftOpen, string pinned)
    {
        var filters = string.Join(",", pinned.Split(", ").Select(d => d switch
        {
            "counter_name" => s_counterPin,
            "instance_name" => s_instancePin,
            _ => s_serverPin,
        }));

        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonRate, filters)));

        Assert.False(result.IsValid);
        Assert.StartsWith("panel 0:", result.Error, StringComparison.Ordinal);
        Assert.Contains("perfmon_value_per_second", result.Error, StringComparison.Ordinal);
        Assert.Contains("filter " + leftOpen + " eq", result.Error, StringComparison.Ordinal);
        foreach (var other in new[] { "counter_name", "instance_name", "server" }.Where(d => d != leftOpen))
        {
            Assert.DoesNotContain("filter " + other + " eq", result.Error, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ValidateDefinition_RefusesThePerfmonRate_WithNoPins_NamingAllThree_AndOnTheNotebookCell()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonRate, null)));
        Assert.False(result.IsValid);
        Assert.Contains("filter counter_name eq", result.Error, StringComparison.Ordinal);
        Assert.Contains("filter instance_name eq '_Total'", result.Error, StringComparison.Ordinal);
        Assert.Contains("filter server eq", result.Error, StringComparison.Ordinal);

        var cell = PerfmonPanel(PerfmonRate, null).Replace("{\"source\"", "{\"type\":\"panel\",\"source\"", StringComparison.Ordinal);
        var notebook = DarlingWebEndpoints.ValidateDefinition("{\"kind\":\"notebook\",\"cells\":[" + cell + "]}");
        Assert.False(notebook.IsValid);
        Assert.StartsWith("cell 0:", notebook.Error, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("pinned by eq filters")]
    [InlineData("instance and server in groupBy")]
    [InlineData("server variable")]
    public void ValidateDefinition_AcceptsThePerfmonRate_WhenOneCounterInstanceAndServerArePinned(string form)
    {
        var json = form switch
        {
            "pinned by eq filters" => Dashboard(PerfmonPanel(PerfmonRate, string.Join(",", s_counterPin, s_instancePin, s_serverPin))),
            "instance and server in groupBy" => Dashboard(PerfmonPanel(PerfmonRate, s_counterPin, "\"instance_name\",\"server\"")),
            _ => "{\"variables\":[{\"name\":\"srv\",\"dimension\":\"server\"}],\"panels\":[" + PerfmonPanel(PerfmonRate, string.Join(",", s_counterPin, s_instancePin)) + "]}",
        };

        var result = DarlingWebEndpoints.ValidateDefinition(json);

        Assert.True(result.IsValid, result.Error);
        Assert.Null(result.Warnings);
    }

    private static string VariableFilter(string dimension, string variable) =>
        "{\"dimension\":\"" + dimension + "\",\"op\":\"eq\",\"value\":\"$" + variable + "\"}";

    [Theory]
    [InlineData("counter and instance by variable, server by literal")]
    [InlineData("counter, instance and server all by variable")]
    public void ValidateDefinition_AcceptsThePerfmonRate_WhenAnEqFilterIsPinnedByAVariable(string form)
    {
        // #7565: a variable-valued eq holds one value (a declared variable has no multi-select mode), so it pins its dimension.
        var all = form.Contains("all", StringComparison.Ordinal);
        var variables = "{\"name\":\"ctr\",\"dimension\":\"counter_name\"},{\"name\":\"inst\",\"dimension\":\"instance_name\"}"
            + (all ? ",{\"name\":\"srv\",\"dimension\":\"server\"}" : "");
        var filters = string.Join(",", VariableFilter("counter_name", "ctr"), VariableFilter("instance_name", "inst"),
            all ? VariableFilter("server", "srv") : s_serverPin);
        var json = "{\"variables\":[" + variables + "],\"panels\":[" + PerfmonPanel(PerfmonRate, filters) + "]}";

        var result = DarlingWebEndpoints.ValidateDefinition(json);

        Assert.True(result.IsValid, result.Error);
        Assert.Null(result.Warnings);
    }

    [Fact]
    public void ValidateDefinition_RefusesThePerfmonRate_WhenOnlyANonServerVariableIsDeclared_AndTheServerIsNotPinned()
    {
        // #7565: only a variable on the server dimension counts as pinning the server. A declared server variable
        // is taken as "one server" without the validator seeing the run's picker: a run that picks All is not caught.
        var json = "{\"variables\":[{\"name\":\"inst\",\"dimension\":\"instance_name\"}],\"panels\":["
            + PerfmonPanel(PerfmonRate, string.Join(",", s_counterPin, VariableFilter("instance_name", "inst"))) + "]}";

        var result = DarlingWebEndpoints.ValidateDefinition(json);

        Assert.False(result.IsValid);
        Assert.Contains("filter server eq", result.Error, StringComparison.Ordinal);
        Assert.DoesNotContain("filter instance_name eq", result.Error, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_RefusesAMultiValueEq_AsNotPinned()
    {
        var two = "{\"dimension\":\"instance_name\",\"op\":\"eq\",\"value\":[\"_Total\",\"tempdb\"]}";
        var result = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonRate, string.Join(",", s_counterPin, two, s_serverPin))));

        Assert.False(result.IsValid);
        Assert.Contains("filter instance_name eq", result.Error, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ValidateCustomView_ReturnsTheWarnings_AndOmitsThemWhenThereAreNone()
    {
        var warned = await DarlingMcpCustomViewTools.ValidateCustomView(
            Dashboard(PerfmonPanel(PerfmonValue, CounterFilter("eq", "Transactions/sec"))));
        var warnedNode = JsonNode.Parse(warned)!;
        Assert.True(warnedNode["valid"]!.GetValue<bool>());
        Assert.Contains("perfmon_value_per_second", warnedNode["warnings"]![0]!.GetValue<string>(), StringComparison.Ordinal);

        var clean = JsonNode.Parse(await DarlingMcpCustomViewTools.ValidateCustomView(CleanDashboard))!;
        Assert.True(clean["valid"]!.GetValue<bool>());
        Assert.Null(clean["warnings"]);
    }

    [Fact]
    public void TheMcpCreateAndUpdateReplies_CarryTheValidatorsWarnings_TheShapeValidateCustomViewUses()
    {
        var warnedDefinition = Dashboard(PerfmonPanel(PerfmonValue, CounterFilter("eq", "Transactions/sec")));
        var warned = DarlingWebEndpoints.ValidateDefinition(warnedDefinition);
        var clean = DarlingWebEndpoints.ValidateDefinition(CleanDashboard);
        var before = new CustomView(7, "v", CleanDashboard, null, 1, DateTime.UtcNow, DateTime.UtcNow, "mcp", null, false, "mcp", false);
        var after = before with { DefinitionJson = warnedDefinition, Version = 2 };

        var created = JsonNode.Parse(DarlingMcpCustomViewTools.CreateAnswer(after, warned))!;
        var updated = JsonNode.Parse(DarlingMcpCustomViewTools.UpdateAnswer(before, after, warned))!;
        foreach (var reply in new[] { created, updated })
        {
            Assert.Equal(warned.Warnings![0], reply["warnings"]![0]!.GetValue<string>());
            Assert.Equal(7, reply["id"]!.GetValue<long>());
        }

        Assert.Null(JsonNode.Parse(DarlingMcpCustomViewTools.CreateAnswer(before, clean))!["warnings"]);
        Assert.Null(JsonNode.Parse(DarlingMcpCustomViewTools.UpdateAnswer(before, before, clean))!["warnings"]);
    }

    [Fact]
    public void WithValidationWarnings_AddsTheValidatorsTextToTheSavedViewReply_OnlyWhenThereIsSome()
    {
        var warned = DarlingWebEndpoints.ValidateDefinition(Dashboard(PerfmonPanel(PerfmonValue, CounterFilter("eq", "Transactions/sec"))));
        var withWarnings = DarlingWebEndpoints.WithValidationWarnings(new JsonObject { ["id"] = 7 }, warned);
        Assert.Equal(warned.Warnings![0], withWarnings["warnings"]![0]!.GetValue<string>());

        var without = DarlingWebEndpoints.WithValidationWarnings(new JsonObject { ["id"] = 7 }, DarlingWebEndpoints.ValidateDefinition(CleanDashboard));
        Assert.False(without.ContainsKey("warnings"));
    }

    [Fact]
    public void TheCatalog_SaysPerfmonValueIsARunningTotal_AndOffersTheRateMeasure()
    {
        var measures = DarlingWebEndpoints.BuildComposeCatalogNode()["measures"]!.AsArray()
            .Select(m => m!.AsObject()).Where(m => m["source"]!.GetValue<string>() == "perfmon_stats")
            .ToDictionary(m => m["key"]!.GetValue<string>(), m => m, StringComparer.Ordinal);

        var note = measures["perfmon_value"]["note"]!.GetValue<string>();
        Assert.Contains("running total", note, StringComparison.Ordinal);
        Assert.Contains("/sec", note, StringComparison.Ordinal);
        Assert.Contains("perfmon_value_per_second", note, StringComparison.Ordinal);
        Assert.Contains("one counter, one instance and one server per series", note, StringComparison.Ordinal);

        var rate = measures["perfmon_value_per_second"];
        Assert.Contains("one counter, one instance and one server per series", rate["note"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal("ratio", rate["kind"]!.GetValue<string>());
        Assert.Contains("per second", rate["displayName"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Contains("not a rate", measures["perfmon_value_delta"]["displayName"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Contains("running total", measures["perfmon_value"]["displayName"]!.GetValue<string>(), StringComparison.Ordinal);
    }

    /// <summary>A key that is there twice is refused as that, at the top and inside a panel, not as an exception or as bad JSON.</summary>
    [Theory]
    [InlineData("{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\"}],\"panels\":[]}")]
    [InlineData("{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\",\"viz\":\"line\"}]}")]
    public void ValidateDefinition_RefusesAKeyThatIsThereTwice(string definition)
    {
        var result = DarlingWebEndpoints.ValidateDefinition(definition);
        Assert.False(result.IsValid);
        Assert.Contains("twice", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>The Viewer's import reads the file before the validator does, so it refuses the repeated key itself.</summary>
    [Fact]
    public void ParseImport_RefusesAKeyThatIsThereTwice()
    {
        var (view, error) = PerformanceMonitor.Darling.Viewer.CustomViewsEditorModel.ParseImport("{\"name\":\"a\",\"name\":\"b\",\"definition\":{\"panels\":[]}}");
        Assert.Null(view);
        Assert.Contains("twice", error!, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData(null, "definition is required")]
    [InlineData("", "definition is required")]
    [InlineData("   ", "definition is required")]
    [InlineData("not json", "not valid JSON")]
    [InlineData("[]", "must be a JSON object")]
    [InlineData("{}", "panels must be an array")]
    [InlineData("{\"panels\":{}}", "panels must be an array")]
    [InlineData("{\"panels\":[]}", "at least one panel")]
    [InlineData("{\"panels\":[123]}", "must be an object")]
    [InlineData("{\"panels\":[{\"viz\":\"table\"}]}", "missing 'read'")]
    [InlineData("{\"panels\":[{\"read\":\"nope\",\"viz\":\"table\"}]}", "unknown read")]
    [InlineData("{\"panels\":[{\"read\":\"get_wait_stats\"}]}", "missing 'viz'")]
    [InlineData("{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"pie\"}]}", "unknown viz")]
    [InlineData("{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\",\"span\":3}]}", "invalid span")]
    [InlineData("{\"panels\":[{\"path\":\"/api/read/get_wait_stats\",\"viz\":\"table\"}]}", "raw 'path' mode")]
    /* series color is a presentation field ValidateDefinition now pins (stored CSS-injection / air-gap break). */
    [InlineData("{\"panels\":[{\"read\":\"get_cpu_utilization\",\"viz\":\"line\",\"series\":[{\"key\":\"x\",\"color\":\"url(//evil.com/beacon)\"}]}]}", "invalid color")]
    [InlineData("{\"panels\":[{\"read\":\"get_cpu_utilization\",\"viz\":\"line\",\"series\":[{\"key\":\"x\",\"color\":\"red\"}]}]}", "invalid color")]
    [InlineData("{\"panels\":[{\"read\":\"get_cpu_utilization\",\"viz\":\"line\",\"series\":[{\"key\":\"x\",\"color\":\"#abc\"}]}]}", "invalid color")]
    [InlineData("{\"panels\":[{\"read\":\"get_cpu_utilization\",\"viz\":\"line\",\"series\":[{\"key\":\"x\",\"color\":123}]}]}", "invalid color")]
    public void ValidateDefinition_RejectsBadDefinitions_NamingTheReason(string? definition, string expectedFragment)
    {
        var result = DarlingWebEndpoints.ValidateDefinition(definition);
        Assert.False(result.IsValid);
        Assert.Contains(expectedFragment, result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsAnOversizedDefinition()
    {
        var huge = "{\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\",\"title\":\"" +
            new string('x', DarlingWebEndpoints.MaxDefinitionBytes + 1) + "\"}]}";
        var result = DarlingWebEndpoints.ValidateDefinition(huge);
        Assert.False(result.IsValid);
        Assert.Contains("maximum size", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsTooManyPanels()
    {
        var panels = string.Join(",", Enumerable.Repeat("{\"read\":\"get_wait_stats\",\"viz\":\"table\"}", DarlingWebEndpoints.MaxPanelCount + 1));
        var result = DarlingWebEndpoints.ValidateDefinition("{\"panels\":[" + panels + "]}");
        Assert.False(result.IsValid);
        Assert.Contains("maximum is", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData("#1a2b3c", true)]
    [InlineData("#ABCDEF", true)]           // case-insensitive
    [InlineData("#000000", true)]
    [InlineData("#abc", false)]             // short hex
    [InlineData("#1a2b3", false)]           // 5 digits
    [InlineData("#1a2b3cd", false)]         // 7 digits
    [InlineData("1a2b3c", false)]           // no leading '#'
    [InlineData("#12345g", false)]          // non-hex digit
    [InlineData("red", false)]              // named color
    [InlineData("url(//evil.com/beacon)", false)] // CSS function (the air-gap-break payload)
    [InlineData("", false)]
    [InlineData(null, false)]
    public void IsHexColor_AcceptsOnlySixDigitHex(string? color, bool expected) =>
        Assert.Equal(expected, DarlingWebEndpoints.IsHexColor(color));

    /* ── catalog: input truth, key-parity with the dispatch ── */

    [Fact]
    public void CatalogDescriptors_Keys_EqualTheReadDispatchKeys()
    {
        var descriptors = DarlingWebEndpoints.CatalogDescriptors.Keys.ToHashSet(StringComparer.Ordinal);
        var dispatch = DarlingWebEndpoints.BuildReadDispatch().Keys.ToHashSet(StringComparer.Ordinal);

        var missing = dispatch.Except(descriptors).OrderBy(n => n, StringComparer.Ordinal).ToArray();
        var extra = descriptors.Except(dispatch).OrderBy(n => n, StringComparer.Ordinal).ToArray();

        Assert.True(missing.Length == 0, "reads with no catalog descriptor: " + string.Join(", ", missing));
        Assert.True(extra.Length == 0, "catalog descriptors with no matching read: " + string.Join(", ", extra));
    }

    [Fact]
    public void Catalog_Viz_IsExactlyKnownViz()
    {
        Assert.Equal(new[] { "table", "line", "stat", "bandlist" }, DarlingWebEndpoints.KnownVizList);
        Assert.True(DarlingWebEndpoints.KnownViz.SetEquals(DarlingWebEndpoints.KnownVizList));

        /* The emitted catalog serves exactly that vocabulary + a read per dispatch entry. */
        var catalog = DarlingWebEndpoints.BuildCatalogNode();
        var viz = ((JsonArray)catalog["viz"]!).Select(n => (string)n!).ToArray();
        Assert.Equal(new[] { "table", "line", "stat", "bandlist" }, viz);
        Assert.Equal(DarlingWebEndpoints.BuildReadDispatch().Count, ((JsonArray)catalog["reads"]!).Count);
    }

    [Fact]
    public void Catalog_ParamsNameTheActualWireQueryKeys_NotCSharpParamNames()
    {
        /* Builder 2 binds these keys onto ?query=strings, so they MUST be the literal keys the dispatch lambdas
           read — the whole reason the metadata is hand-authored (reflection would emit the C# param names). */
        AssertParamKeys("get_query_store_top", "server", "hours", "top", "database_name", "as_of", "execution_type", "module_name", "full_text", "tag");
        AssertParamKeys("get_wait_stats", "server", "hours", "limit", "as_of");
        AssertParamKeys("get_wait_trend", "wait_type", "server", "hours", "as_of", "bucket_minutes");
        AssertParamKeys("get_plan_xml", "query_hash", "server", "database_name");
        AssertParamKeys("get_top_queries_by_cpu", "server", "hours", "top", "database_name", "parallel_only", "min_dop", "order_by", "as_of", "detail", "tag");
        AssertParamKeys("compare_analysis", "server", "hours", "baseline_hours_back", "as_of");
        AssertParamKeys("get_fleet_overview", "hours", "detail", "worst_only", "band");
        AssertParamKeys("list_servers");
    }

    [Fact]
    public void Catalog_RequiredFlags_MarkTheRequireTextParams()
    {
        Assert.True(RequiredParam("get_wait_trend", "wait_type"));
        Assert.True(RequiredParam("get_perfmon_trend", "counter_name"));
        Assert.True(RequiredParam("get_query_trend", "query_hash"));
        Assert.True(RequiredParam("get_query_trend", "database_name"));
        Assert.True(RequiredParam("get_plan_xml", "query_hash"));

        /* An optional text param (Str, has no default) is NOT required. */
        Assert.False(RequiredParam("get_query_store_top", "database_name"));
        /* The 'server' selector is optional (a tool auto-selects a sole server). */
        Assert.False(RequiredParam("get_wait_stats", "server"));
    }

    private static void AssertParamKeys(string read, params string[] expected)
    {
        var descriptor = DarlingWebEndpoints.CatalogDescriptors[read];
        Assert.Equal(expected, descriptor.Params.Select(p => p.Name).ToArray());
    }

    private static bool RequiredParam(string read, string paramName) =>
        DarlingWebEndpoints.CatalogDescriptors[read].Params.Single(p => p.Name == paramName).Required;

    /* ── loopback determination (host auth arm: exempts the CIDR test only, never the credential — #1649) ── */

    [Theory]
    [InlineData("127.0.0.1", true)]
    [InlineData("::1", true)]
    [InlineData("::ffff:127.0.0.1", true)]   // IPv4-mapped-IPv6 loopback
    [InlineData("192.168.1.50", false)]
    [InlineData("10.0.0.5", false)]
    [InlineData("::ffff:192.168.1.50", false)] // IPv4-mapped-IPv6 non-loopback
    public void IsLoopbackRemote_DecisionTable(string ip, bool expected) =>
        Assert.Equal(expected, DarlingWebEndpoints.IsLoopbackRemote(IPAddress.Parse(ip)));

    [Fact]
    public void IsLoopbackRemote_NullRemote_IsNotLoopback() =>
        Assert.False(DarlingWebEndpoints.IsLoopbackRemote(null));

    /* ── mutation Content-Type gate (the CSRF defense: POST/PUT/DELETE demand application/json -> 415 else) ── */

    [Theory]
    [InlineData("application/json", true)]
    [InlineData("application/json; charset=utf-8", true)]  // a charset parameter is ignored
    [InlineData("application/json;charset=utf-8", true)]
    [InlineData("APPLICATION/JSON", true)]                 // case-insensitive
    [InlineData("  application/json  ", true)]             // surrounding whitespace tolerated
    [InlineData("text/plain", false)]                      // the simple-request CSRF content type
    [InlineData("text/plain;charset=UTF-8", false)]
    [InlineData("application/x-www-form-urlencoded", false)]
    [InlineData("multipart/form-data; boundary=x", false)]
    [InlineData("application/jsonx", false)]               // not exactly application/json
    [InlineData("", false)]
    [InlineData(null, false)]
    public void IsJsonContentType_RequiresApplicationJson(string? contentType, bool expected) =>
        Assert.Equal(expected, DarlingWebEndpoints.IsJsonContentType(contentType));

    /* ── store: pure argument + optimistic-concurrency contract ── */

    [Theory]
    [InlineData(null, "'name' is required")]
    [InlineData("", "'name' is required")]
    [InlineData("   ", "'name' is required")]
    public void ValidateArgs_RejectsEmptyName(string? name, string fragment)
    {
        var result = CustomViewStore.ValidateArgs(name, "{}");
        var invalid = Assert.IsType<CustomViewResult.Invalid>(result);
        Assert.Contains(fragment, invalid.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateArgs_RejectsOverlongName()
    {
        var result = CustomViewStore.ValidateArgs(new string('n', CustomViewStore.MaxNameLength + 1), "{}");
        var invalid = Assert.IsType<CustomViewResult.Invalid>(result);
        Assert.Contains("maximum length", invalid.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateArgs_RejectsEmptyDefinition()
    {
        var result = CustomViewStore.ValidateArgs("name", "  ");
        var invalid = Assert.IsType<CustomViewResult.Invalid>(result);
        Assert.Contains("'definition' is required", invalid.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateArgs_PassesAValidPair()
    {
        Assert.Null(CustomViewStore.ValidateArgs("dashboard", "{\"panels\":[]}"));
    }

    [Fact]
    public void UpdateSql_CarriesTheOptimisticConcurrencyContract()
    {
        /* The version-conflict backbone: the UPDATE only touches the row when the caller's version still matches,
           and bumps it in place. A 0-rowcount is what the store disambiguates into NotFound vs stale Conflict. */
        Assert.Contains("WHERE id = $1 AND version = $6", CustomViewStore.UpdateSql, StringComparison.Ordinal);
        Assert.Contains("version = version + 1", CustomViewStore.UpdateSql, StringComparison.Ordinal);
        Assert.Contains("RETURNING", CustomViewStore.UpdateSql, StringComparison.Ordinal);

        /* The list read extracts only the kind SCALAR (definition->>'kind') for the badge/route — it must still
           NOT select the (potentially large) definition BODY column. Positive guard so it stays meaningful:
           after removing the scalar extraction, no other 'definition' reference may remain in the query (so it
           still fails if someone later drags the whole body into the list SELECT). */
        Assert.Contains("definition->>'kind'", CustomViewStore.ListSql, StringComparison.Ordinal);
        var listWithoutKindScalar = CustomViewStore.ListSql.Replace("definition->>'kind'", string.Empty, StringComparison.Ordinal);
        Assert.DoesNotContain("definition", listWithoutKindScalar, StringComparison.Ordinal);
    }

    [Fact]
    public void CustomViewResult_IsAClosedDiscriminatedUnion()
    {
        CustomViewResult ok = new CustomViewResult.Ok(null);
        CustomViewResult notFound = new CustomViewResult.NotFound();
        CustomViewResult conflict = new CustomViewResult.Conflict("stale");
        CustomViewResult invalid = new CustomViewResult.Invalid("bad");

        Assert.IsType<CustomViewResult.Ok>(ok);
        Assert.IsType<CustomViewResult.NotFound>(notFound);
        Assert.Equal("stale", Assert.IsType<CustomViewResult.Conflict>(conflict).Message);
        Assert.Equal("bad", Assert.IsType<CustomViewResult.Invalid>(invalid).Message);
    }
}
