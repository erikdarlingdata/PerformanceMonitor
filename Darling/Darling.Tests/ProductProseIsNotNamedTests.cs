/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Remediation;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8320: prose the product writes into an answer the statement filter (#4348) sweeps must not be named by the
/// judge, or the reader gets the withheld marker where the explanation should be. Each test builds the real
/// message through its own entry point and asserts the judge hands back the same instance.
/// </summary>
public sealed class ProductProseIsNotNamedTests
{
    private static readonly JsonSerializerOptions s_json = new() { ReferenceHandler = ReferenceHandler.IgnoreCycles };

    /// <summary>The run note for user databases the monitoring login cannot enter is stored on the collection-log
    /// row and served by get_collection_log, so its Amazon RDS form must read too.</summary>
    [Fact]
    public void TheNoDatabaseAccessSentence_OnRds_IsNotNamed()
    {
        var sentence = NoDatabaseAccessNote.Sentence(new[] { "Sales", "Billing" }, refusingService: "Amazon RDS")!;
        Assert.Same(sentence, SensitiveStatements.Text(sentence));
    }

    /// <summary>The connection test's warning for the same condition travels in the connect result, on Amazon RDS
    /// and elsewhere.</summary>
    [Theory]
    [InlineData(GrantPlatform.SqlServer)]
    [InlineData(GrantPlatform.AwsRds)]
    [InlineData(GrantPlatform.CloudSql)]
    public void TheConnectionTestNoUserWarning_IsNotNamed(GrantPlatform platform)
    {
        var warning = MonitoringGrantScript.DescribeNoUserDatabases(3, "pm", platform)!;
        Assert.Same(warning, SensitiveStatements.Text(warning));
    }

    /// <summary>get_pg_server_config's note on what the database_overrides rows are.</summary>
    [Fact]
    public void TheDatabaseOverridesNote_IsNotNamed()
    {
        var note = DarlingMcpPgServerStateTools.DatabaseOverridesNote;
        Assert.Same(note, SensitiveStatements.Text(note));
    }

    /// <summary>get_pg_logging_audit's scope note for a value that came from a per-role override, built from a row
    /// whose source is 'user' through the audit itself.</summary>
    [Fact]
    public void TheLoggingAuditScopeNote_ForARoleOverride_IsNotNamed()
    {
        var row = JsonSerializer.Deserialize<DarlingPgLoggingAuditReader.PgLoggingSettingRow>(
            """{"Name":"log_min_duration_statement","Setting":"1000","Unit":"ms","Context":"superuser","Source":"user","BootValue":"-1"}""")!;

        using var audit = JsonDocument.Parse(JsonSerializer.Serialize(DarlingPgLoggingAudit.Audit(new[] { row }), s_json));
        var notes = Strings(audit.RootElement, "ScopeNote").ToList();

        Assert.NotEmpty(notes);
        Assert.All(notes, note =>
        {
            Assert.Contains("RESET", note, System.StringComparison.Ordinal);
            Assert.Same(note, SensitiveStatements.Text(note));
        });
    }

    /// <summary>The evict_cached_plan refusal when the remediation login lacks the permission, through the refusal
    /// builder the executor uses: every string in the answer reads.</summary>
    [Fact]
    public void TheEvictPermissionRefusal_IsNotNamed()
    {
        var refusal = SqlServerRemediationExecutor.EvictRefusal("evict_cached_plan", dryRun: true, edition: 3, granted: false, cached: 1,
            statement: PlanEvictStatement.For("0x06"))!;

        using var answer = JsonDocument.Parse(JsonSerializer.Serialize(refusal, s_json));
        var strings = Strings(answer.RootElement, null).ToList();

        Assert.Contains(strings, s => s.Contains("server-state permission", System.StringComparison.Ordinal));
        Assert.All(strings, s => Assert.Same(s, SensitiveStatements.Text(s)));
    }

    /// <summary>The Azure SQL Database kill_session refusal's tail when the login has no user in the session's database.</summary>
    [Fact]
    public void TheAzureKillNoUserHint_IsNotNamed()
    {
        var hint = SqlServerRemediationExecutor.NoUserInDatabaseHint;
        Assert.Same(hint, SensitiveStatements.Text(hint));
    }

    /// <summary>#13371: the Security panel's explanation and fix for every check.</summary>
    [Theory]
    [InlineData("hba_no_password")]
    [InlineData("hba_clear_password")]
    [InlineData("hba_md5")]
    [InlineData("hba_errors")]
    [InlineData("password_encryption")]
    [InlineData("unencrypted_sessions")]
    [InlineData("superuser_logins")]
    [InlineData("server_access_logins")]
    [InlineData("public_schema_create")]
    public void TheSecurityCheckTexts_AreNotNamed(string checkName)
    {
        var fix = PgSecurityCheckText.HowToFix(checkName);
        var meaning = PgSecurityCheckText.WhatItMeans(checkName);
        Assert.False(string.IsNullOrEmpty(fix));
        Assert.NotEqual("", meaning);
        Assert.Same(fix, SensitiveStatements.Text(fix));
        Assert.Same(meaning, SensitiveStatements.Text(meaning));
    }

    /// <summary>#13371: PostgreSQL advice composed from facts or a plan. The setting it names is still in it.</summary>
    [Theory]
    [InlineData(PgTargetFactKeys.JitShare, "jit = off")]
    [InlineData(PgTargetFactKeys.SubscriptionStalled, "SKIP")]
    [InlineData(PgTargetFactKeys.SlotDecodingSpill, "streaming = on")]
    [InlineData(PgTargetFactKeys.PgLogOutOfMemory, "work_mem")]
    [InlineData(PgTargetFactKeys.PgLogTooManyConnections, "rolconnlimit")]
    [InlineData("plan:sort", "work_mem")]
    [InlineData("plan:jit", "jit_above_cost")]
    public void ThePostgresAdvice_IsNotNamed(string source, string setting)
    {
        object advice = source switch
        {
            "plan:sort" => PgPlanRules.Analyze(PgPlanParser.Parse(
                """{"Plan":{"Node Type":"Sort","Plan Rows":100,"Actual Rows":100,"Actual Loops":1,"Actual Total Time":700.0,"Sort Method":"external merge","Sort Space Used":52000,"Sort Space Type":"Disk"}}""")!, 1000).Findings,
            "plan:jit" => PgPlanRules.Analyze(PgPlanParser.Parse(
                """{"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":1},"JIT":{"Functions":40,"Timing":{"Total":495.0}}}""")!, 1000).Findings,
            _ => PgTargetAdvice.Compose(source, new Dictionary<string, Fact>
            {
                [source] = new()
                {
                    Key = source, Value = 4, Source = PgTargetSources.DatabaseSource,
                    Metadata = { ["window_hours"] = 24, ["scoped_events"] = 2, ["server_wide_events"] = 2 },
                },
            })!,
        };

        using var answer = JsonDocument.Parse(JsonSerializer.Serialize(advice, s_json));
        var strings = Strings(answer.RootElement, null).ToList();

        Assert.Contains(strings, s => s.Contains(setting, StringComparison.Ordinal));
        Assert.All(strings, s => Assert.Same(s, SensitiveStatements.Text(s)));
    }

    /// <summary>#13371: grant advice, connect failures and tool notes. The object or setting each one names is still in it.</summary>
    [Theory]
    [InlineData("selectivity", "GRANT SELECT")]
    [InlineData("column_stats warning", "GRANT SELECT")]
    [InlineData("azure grant", "##MS_DefinitionReader##")]
    [InlineData("identity grant", "##MS_DefinitionReader##")]
    [InlineData("service flags", "statement_timeout")]
    [InlineData("decrypt failure", "--encrypt-password")]
    [InlineData("compose secret", "docker compose up -d")]
    public void TheGrantAndSetupMessages_AreNotNamed(string source, string fact)
    {
        var text = source switch
        {
            "selectivity" => ColumnSelectivity.Decide(
                new SelectivityFacts(true, true, true, true, new SelectivityRun(DateTime.UnixEpoch, "no_select"), false, false, 0, null, null), "Sales", null).Note,
            "column_stats warning" => MonitoringGrantScript.DescribeMissingColumnStatsSelect(new[] { "Sales" }, "pm")!,
            "azure grant" => new AzureDatabaseGrantMissingException("Sales", "pm", "pm").Message,
            "identity grant" => IdentityCapacityCollector.SkipReasonText(IdentityCapacityCollector.SkipNoViewDefinition)!,
            "service flags" => DarlingMcpServiceFlagTools.Message(ServiceFlags(15), ServiceFlags(30)),
            "decrypt failure" => DarlingSecrets.DescribeDecryptFailure("the stored password for server 'sql01'"),
            _ => MissingComposeSecret(),
        };

        Assert.Contains(fact, text, StringComparison.Ordinal);
        Assert.Same(text, SensitiveStatements.Text(text));
    }

    private static JsonObject ServiceFlags(int timeoutSeconds) => new()
    {
        ["plan_content_retention_days"] = 7,
        ["compose_statement_timeout_seconds"] = timeoutSeconds,
        ["plan_xml_compression"] = "none",
    };

    private static string MissingComposeSecret()
    {
        using (ComposeCredentialDirectoryGuard.BeginForTest(new StandInUnixModes { EffectiveUserId = 0 }))
        {
            return DarlingSecretSource.CouldNotRead("servers[0].encryptedPassword", "/run/secrets/sql01", new FileNotFoundException("gone"));
        }
    }

    /// <summary>Every string value under <paramref name="element"/>, or only those whose property name is
    /// <paramref name="propertyName"/> when one is given.</summary>
    private static IEnumerable<string> Strings(JsonElement element, string? propertyName)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                foreach (var property in element.EnumerateObject())
                {
                    if (property.Value.ValueKind == JsonValueKind.String
                        && (propertyName is null || property.Name == propertyName))
                    {
                        yield return property.Value.GetString()!;
                    }
                    else
                    {
                        foreach (var s in Strings(property.Value, propertyName)) yield return s;
                    }
                }
                break;
            case JsonValueKind.Array:
                foreach (var item in element.EnumerateArray())
                {
                    foreach (var s in Strings(item, propertyName)) yield return s;
                }
                break;
        }
    }
}
