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
using System.Reflection;
using System.Text.Json.Nodes;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#5097: secrets never reach a bundle. Passwords here are synthetic.</summary>
public sealed class DiagnosticsBundleSecretTests
{
    [Fact]
    public void ConnectionStringInALogLine_HasAnAliasedHost_AndARedactedPassword()
    {
        var a = new BundleAliaser();
        a.AddName(AliasKind.Host, "zeta-07.example.test");
        var text = a.Alias("connect failed Server=zeta-07.example.test;Database=x;User ID=u;Password=hunter2;Timeout=5");
        Assert.DoesNotContain("hunter2", text, StringComparison.Ordinal);
        Assert.DoesNotContain("zeta", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("Password=[redacted]", text, StringComparison.Ordinal);
        Assert.Contains("Timeout=5", text, StringComparison.Ordinal);
    }

    [Fact]
    public void UrlCredential_IsRedacted()
    {
        var text = new BundleAliaser().Alias("dsn postgres://appuser:s3cr3tvalue@db.example.test/main ok");
        Assert.DoesNotContain("s3cr3tvalue", text, StringComparison.Ordinal);
        Assert.DoesNotContain("appuser", text, StringComparison.Ordinal);
    }

    [Fact]
    public void BearerAndTokenAssignments_AreRedacted()
    {
        var text = new BundleAliaser().Alias("Authorization: Bearer abc123def456 and token=zz99yy88 sent");
        Assert.DoesNotContain("abc123def456", text, StringComparison.Ordinal);
        Assert.DoesNotContain("zz99yy88", text, StringComparison.Ordinal);
    }

    [Fact]
    public void SecretKeyAtAnyDepth_HasItsValueRedacted()
    {
        var tree = (JsonObject)new BundleAliaser().AliasTree(JsonNode.Parse("""{"a":{"b":[{"api_key":"k-1234567","note":"fine"}]}}"""))!;
        var item = tree["a"]!["b"]![0]!;
        Assert.Equal("[redacted]", item["api_key"]!.GetValue<string>());
        Assert.Equal("fine", item["note"]!.GetValue<string>());
    }

    [Fact]
    public void KnownSecretValue_IsRemovedFromAnyText_AndTheVerifierBlocksOne_ThatSurvives()
    {
        var a = new BundleAliaser();
        a.AddSecret("Sup3rS3cret!");
        Assert.DoesNotContain("Sup3rS3cret!", a.Alias("the value Sup3rS3cret! leaked"), StringComparison.Ordinal);

        /* A secret written into the tree after aliasing (a stand-in for a path the pass missed) is a leak: no text. */
        var root = new JsonObject { ["sections"] = new JsonObject { ["x"] = new JsonObject { ["msg"] = "Sup3rS3cret!" } } };
        var (leaks, text) = a.Finish(root, DiagnosticsBundle.WriteOptions);
        Assert.Null(text);
        var leak = Assert.Single(leaks);
        Assert.Equal("secret", leak.Class);
        Assert.Equal("x", leak.Section);
        Assert.Equal("msg", leak.Field);
    }

    [Fact]
    public void SecretTextGuard_IsTheOnePolicy_ForSlowReadsAndTheBundle()
    {
        Assert.True(SecretTextGuard.IsSecretKey("Api_Key"));
        Assert.False(SecretTextGuard.IsSecretKey("dedup_key"));
        Assert.True(SecretTextGuard.ValueLooksSecret("password=abc"));
        Assert.True(SecretTextGuard.ValueLooksSecret("see https://u:p@host/"));
        Assert.False(SecretTextGuard.ValueLooksSecret("select 1"));
        Assert.Equal(SlowReadLog.IsSecretKey("webhook_url"), SecretTextGuard.IsSecretKey("webhook_url"));
    }

    [Fact]
    public void ConfigShape_EveryConfigPropertyIsProjectedOrExplicitlyExcluded()
    {
        var known = DiagnosticsBundle.ConfigShapeProjected.Concat(DiagnosticsBundle.ConfigShapeExcluded).ToHashSet(StringComparer.Ordinal);
        var unclassified = new[] { typeof(DarlingConfig), typeof(PostgresConfig), typeof(McpConfig), typeof(WebConfig), typeof(MonitoredServer) }
            .SelectMany(t => t.GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(p => p.CanWrite && p.GetCustomAttribute<System.Text.Json.Serialization.JsonIgnoreAttribute>() is null)
                .Select(p => t.Name + "." + p.Name))
            .Where(n => !known.Contains(n))
            .ToList();
        Assert.True(unclassified.Count == 0, "Classify these in DiagnosticsBundle.ConfigShapeProjected (a scalar that identifies nothing, such as a flag or a number) or ConfigShapeExcluded (anything that holds a name, host, path, URL or secret, with a reason): " + string.Join(", ", unclassified));
    }

    [Theory]
    [InlineData(null, "off")]
    [InlineData("off", "off")]
    [InlineData("shadow", "shadow")]
    [InlineData(" ON ", "on")]
    [InlineData("secret-host.example.test", "off")]
    public void ConfigShape_ProjectsTheProcedureStatsPlanFetchAsItsParsedMode(string? raw, string expected)
    {
        var shape = DiagnosticsBundle.BuildConfigShape(new DarlingConfig { ProcedureStatsDeferredPlanFetch = raw! });
        Assert.Equal(expected, shape["procedure_stats_deferred_plan_fetch"]!.GetValue<string>());
        Assert.DoesNotContain("secret-host", shape.ToJsonString());
    }

    [Fact]
    public void ConfigShape_ProjectsTheDeferredPlanFetchFlag()
    {
        Assert.True(DiagnosticsBundle.BuildConfigShape(new DarlingConfig())["query_stats_deferred_plan_fetch"]!.GetValue<bool>());
        Assert.False(DiagnosticsBundle.BuildConfigShape(new DarlingConfig { QueryStatsDeferredPlanFetch = false })["query_stats_deferred_plan_fetch"]!.GetValue<bool>());
    }

    /// <summary>A loopback-only install keeps its token in the network block, so the block alone does not make the listener
    /// reachable from the network: the bundle reports the bind the host resolves, not whether the block is there.</summary>
    [Fact]
    public void ConfigShape_LoopbackOnlyWithATokenInTheNetworkBlock_ReportsNotExposed()
    {
        var config = new DarlingConfig
        {
            Postgres = new PostgresConfig { Managed = true },
            Mcp = new McpConfig { Enabled = true, Network = new McpNetworkConfig { Token = "placeholder-token-value-1234" } },
            Web = new WebConfig { Enabled = true, Network = new WebNetworkConfig { Token = "placeholder-token-value-1234" } },
        };

        var shape = DiagnosticsBundle.BuildConfigShape(config);

        Assert.False(shape["mcp_network_exposed"]!.GetValue<bool>());
        Assert.False(shape["web_network_exposed"]!.GetValue<bool>());
    }

    [Fact]
    public void ConfigShape_ARealNetworkListen_ReportsExposed()
    {
        var config = new DarlingConfig
        {
            Postgres = new PostgresConfig { Managed = true },
            Mcp = new McpConfig
            {
                Enabled = true,
                Network = new McpNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Token = "placeholder-token-value-1234" },
            },
            Web = new WebConfig
            {
                Enabled = true,
                Network = new WebNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Token = "placeholder-token-value-1234" },
            },
        };

        var shape = DiagnosticsBundle.BuildConfigShape(config);

        Assert.True(shape["mcp_network_exposed"]!.GetValue<bool>());
        Assert.True(shape["web_network_exposed"]!.GetValue<bool>());
    }

    [Fact]
    public void ConfigShape_CarriesNoStringFromTheConfig()
    {
        var config = new DarlingConfig
        {
            Postgres = new PostgresConfig { ConnectionString = "Host=alpha-pg.example.test;Password=hunter2" },
            Servers = { new MonitoredServer { Name = "beta-01", Host = "beta-01.example.test", Username = "betaowner", Password = "pw-1234" } },
        };
        var text = DiagnosticsBundle.BuildConfigShape(config).ToJsonString();
        foreach (var forbidden in new[] { "alpha-pg", "hunter2", "beta-01", "betaowner", "pw-1234", "example.test" })
        {
            Assert.DoesNotContain(forbidden, text, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void SeedFromConfig_AddsTheStorePasswordAsASecret()
    {
        var a = new BundleAliaser();
        DiagnosticsBundle.SeedFromConnectionString(a, "Host=alpha-pg.example.test,gamma-pg;Database=deltadb;Username=betaowner;Password=Qx7!longpass");
        var text = a.Alias("x Qx7!longpass alpha-pg.example.test gamma-pg deltadb betaowner");
        foreach (var forbidden in new[] { "Qx7!longpass", "alpha-pg", "gamma-pg", "deltadb", "betaowner" })
        {
            Assert.DoesNotContain(forbidden, text, StringComparison.OrdinalIgnoreCase);
        }
    }

    private const string RoleArn = "arn:aws:iam::123456789012:role/darling-monitor";
    private const string ExternalId = "ext-7Hq2mZ9vLx";

    /* #5452: the text a collection_log row or a log line may carry about a server's AWS role. */
    private static string RoleText() =>
        $"The AWS role {RoleArn} on this server is not in allowedAwsRoles in darling.json (account 123456789012, external id {ExternalId}).";

    private static void AssertRoleRemoved(string text)
    {
        Assert.DoesNotContain(ExternalId, text, StringComparison.Ordinal);
        Assert.DoesNotContain("123456789012", text, StringComparison.Ordinal);
        Assert.DoesNotContain("darling-monitor", text, StringComparison.Ordinal);
        Assert.Contains("role-", text, StringComparison.Ordinal);
    }

    [Fact]
    public void SeedFromConfig_AServersAwsRoleIsNamedAndItsExternalIdIsASecret()
    {
        var a = new BundleAliaser();
        var config = new DarlingConfig
        {
            Servers = { new MonitoredServer { Name = "alpha-pg-01", Engine = "postgresql", AwsRoleArn = RoleArn, AwsExternalId = ExternalId } },
        };
        DiagnosticsBundle.SeedFromConfig(a, config, storeConnectionString: null);
        AssertRoleRemoved(a.Alias(RoleText()));
    }

    [Fact]
    public void SeedFromConfig_AllowedAwsRolesEntriesAreNamed_AnArnAndAnAccountId()
    {
        var a = new BundleAliaser();
        var config = new DarlingConfig { AllowedAwsRoles = { RoleArn, "210987654321" } };
        DiagnosticsBundle.SeedFromConfig(a, config, storeConnectionString: null);
        var text = a.Alias("allowed " + RoleArn + " and account 210987654321 and 123456789012");
        Assert.DoesNotContain("123456789012", text, StringComparison.Ordinal);
        Assert.DoesNotContain("210987654321", text, StringComparison.Ordinal);
        Assert.DoesNotContain("darling-monitor", text, StringComparison.Ordinal);
    }

    [Fact]
    public void SeedAwsRole_AStoreOnlyServersRoleAndExternalIdAreRemoved_AndTheVerifierBlocksOneThatSurvives()
    {
        /* The store-only path: the registry read hands the same two values to the same seed. */
        var a = new BundleAliaser();
        DiagnosticsBundle.SeedAwsRole(a, RoleArn, ExternalId);
        AssertRoleRemoved(a.Alias(RoleText()));

        var root = new JsonObject { ["sections"] = new JsonObject { ["x"] = new JsonObject { ["msg"] = "id " + ExternalId } } };
        var (leaks, text) = a.Finish(root, DiagnosticsBundle.WriteOptions);
        Assert.Null(text);
        Assert.Equal("secret", Assert.Single(leaks).Class);
    }

    /* A run error names a resource by its short form, or quotes AWS's own words with an ARN that no setting holds. */
    [Theory]
    [InlineData("google", "projects/acme-data-1/instances/ledger-pg", "The project has no Cloud SQL instance named ledger-pg.", "ledger-pg")]
    [InlineData("google", "projects/acme-data-1/locations/us-east4/clusters/ledger-cl/instances/ledger-pr", "ledger-pr of ledger-cl in acme-data-1", "ledger-pr,ledger-cl,acme-data-1")]
    [InlineData("google", "projects/acme.example:data-one/instances/ledger-pg", "data-one of acme.example", "data-one,acme.example")]
    [InlineData("azure", "/subscriptions/00000000-1111-2222-3333-444444444444/resourceGroups/ledger-rg/providers/Microsoft.Sql/servers/ledger-sql", "ledger-sql in ledger-rg", "ledger-sql,ledger-rg")]
    [InlineData("aws", "arn:aws:iam::123456789012:role/team/ledger-reader", "ledger-reader could not be used", "ledger-reader")]
    [InlineData("aws", null, "User: arn:aws:sts::210987654321:assumed-role/ledger-host/i-0abc12 is not authorized to perform: rds:DescribeDBInstances on resource: arn:aws:rds:us-east-1:210987654321:db:ledger-pg-2. Instance ledger-pg-2 was not read.", "210987654321,ledger-host,i-0abc12,ledger-pg-2")]
    public void ACloudResourcesShortNames_AreReplacedInARunError(string cloud, string? resource, string error, string names)
    {
        var server = new MonitoredServer { Name = "alpha-01", Host = "203.0.113.7" };
        switch (cloud)
        {
            case "google": server.GoogleResourceName = resource; break;
            case "azure": server.AzureResourceId = resource; break;
            default: server.AwsRoleArn = resource; break;
        }

        var a = new BundleAliaser();
        DiagnosticsBundle.SeedFromConfig(a, new DarlingConfig { Servers = { server } }, storeConnectionString: null);
        var (text, leaks, _) = DiagnosticsBundle.Assemble(
            new List<BundleSection> { new("collection", new JsonObject { ["last_error"] = error }, false) }, a, new JsonObject());
        Assert.Empty(leaks);
        foreach (var name in names.Split(','))
        {
            Assert.DoesNotContain(name, text, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void AnArnsLogGroupWords_StayReadable()
    {
        var text = new BundleAliaser().Alias("arn:aws:logs:us-east-1:210987654321:log-group:/aws/rds/instance/ledger-pg/agent:* was refused, the agent log of ledger-pg");
        Assert.Contains("the agent log of", text, StringComparison.Ordinal);
        Assert.DoesNotContain("ledger-pg", text, StringComparison.Ordinal);
    }

    [Fact]
    public void AGoogleResourceNameAndEveryProject_AreRemoved_AndTheShapeCarriesOnlyCounts()
    {
        const string name = "projects/file-project-1/instances/orders-pg";
        var config = new DarlingConfig
        {
            Servers = { new MonitoredServer { Name = "alpha-pg-01", Engine = "postgresql", GoogleResourceName = name } },
            GoogleCloud = new GoogleCloudConfig { CredentialFile = "/keys/listed-key.json", AllowedProjects = { "listed-project-2" } },
        };
        var a = new BundleAliaser();
        DiagnosticsBundle.SeedFromConfig(a, config, storeConnectionString: null);
        DiagnosticsBundle.SeedGoogleResourceName(a, "projects/stored-project-3/instances/pg3");
        var text = a.Alias("read " + name + " in file-project-1, listed-project-2 and stored-project-3");
        Assert.DoesNotContain("-project-", text, StringComparison.Ordinal);

        var shape = DiagnosticsBundle.BuildConfigShape(config);
        Assert.True((bool)shape["google_credential_file_set"]!);
        Assert.Equal(1, (int)shape["google_allowed_project_count"]!);
        Assert.Equal(1, (int)shape["google_resource_name_server_count"]!);
        Assert.DoesNotContain("-project-", shape.ToJsonString(), StringComparison.Ordinal);
        Assert.DoesNotContain("listed-key", shape.ToJsonString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("aws_external_id")]
    [InlineData("awsExternalId")]
    [InlineData("ExternalId")]
    public void ExternalIdKeys_AreSecretKeys(string key) => Assert.True(SecretTextGuard.IsSecretKey(key));

    [Fact]
    public void ConfigShape_CarriesNeitherTheRoleNorItsExternalId()
    {
        var config = new DarlingConfig
        {
            Servers = { new MonitoredServer { Name = "alpha-pg-01", Engine = "postgresql", AwsRoleArn = RoleArn, AwsExternalId = ExternalId } },
            AllowedAwsRoles = { RoleArn },
        };
        var text = DiagnosticsBundle.BuildConfigShape(config).ToJsonString();
        Assert.DoesNotContain(ExternalId, text, StringComparison.Ordinal);
        Assert.DoesNotContain("123456789012", text, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("SET PASSWORD = N'abc' GO", "SET PASSWORD = [redacted] GO")]
    [InlineData("grant access_token=abc", "grant access_token=[redacted]")]
    [InlineData("client_secret=abc;x=1", "client_secret=[redacted];x=1")]
    [InlineData("db_password = N'abc', @x = 1", "db_password = [redacted], @x = 1")]
    [InlineData("sent x-api-key: abc", "sent x-api-key: [redacted]")]
    [InlineData("""{"password":"abc"}""", """{"password":[redacted]}""")]
    [InlineData("""{"client_secret": "abc", "n": 1}""", """{"client_secret": [redacted], "n": 1}""")]
    [InlineData("pwd='ab''cd';x=1", "pwd=[redacted];x=1")]
    [InlineData("""Password="ab""cd";x=1""", "Password=[redacted];x=1")]
    [InlineData("""{"password":"ab\"cd","n":1}""", """{"password":[redacted],"n":1}""")]
    [InlineData("""{"token":"ab\\","n":"v"}""", """{"token":[redacted],"n":"v"}""")]
    [InlineData("""body {\"password\":\"abc\",\"n\":1}""", """body {\"password\":[redacted],\"n\":1}""")]
    [InlineData("""body {\"password\":\"ab\\\"cd\",\"n\":1}""", """body {\"password\":[redacted],\"n\":1}""")]
    [InlineData("""body {\"token\":\"ab\\\\\",\"n\":1}""", """body {\"token\":[redacted],\"n\":1}""")]
    [InlineData("""body {\"password\":\"ab\\\"cd""", """body {\"password\":[redacted]""")]
    [InlineData("""{"password":"ab\"cd""", """{"password":[redacted]""")]
    [InlineData("""{"password":"ab\""", """{"password":[redacted]""")]
    [InlineData("open PWD='ab cd", "open PWD=[redacted]")]
    [InlineData("""{"n":1,"password":"ab cd""", """{"n":1,"password":[redacted]""")]
    /* A backslash before the closing quote of a connection string value is part of the value, not an escape. */
    [InlineData("""Password="ab\";token="cd" """, """Password=[redacted];token=[redacted] """)]
    /* The unquoted value of the first key runs into the second key: its quoted value goes too. */
    [InlineData("access_token=x password='abc' end", "access_token=[redacted] end")]
    [InlineData("token=x, pwd=N'abc'", "token=[redacted]")]
    public void SecretPairShapes_LoseTheWholeValue_AndKeepTheKey(string text, string expected) =>
        Assert.Equal(expected, SecretTextGuard.RedactText(text));

    [Theory]
    [InlineData("tokenizer=fast")]
    [InlineData("secretary: Bob")]
    [InlineData("""{"secretary":"Bob","tokenizer":"x"}""")]
    [InlineData("dedup_key=5")]
    [InlineData("api keyboard: x")]
    [InlineData("max_tokens=4096")]
    [InlineData("mytoken=5")]
    [InlineData("the password was wrong for user 'bob'")]
    public void TextWithNoSecretPair_ComesBackUnchanged(string text) => Assert.Equal(text, SecretTextGuard.RedactText(text));

    [Fact]
    public void ThePgBouncerAddressesAndLogin_AreAliased_AndTheShapeHoldsNeitherThemNorTheReference()
    {
        var config = new DarlingConfig
        {
            Servers =
            [
                new MonitoredServer
                {
                    Name = "alpha", Host = "alpha.example.test", Engine = "postgresql",
                    PgBouncer = "pgb-host-12844.example.test:6000", PgBouncerUsername = "pgb_login_12844",
                    PgBouncerEncryptedPassword = "env:PGB_REFERENCE_12844",
                },
            ],
        };
        var aliaser = new BundleAliaser();
        DiagnosticsBundle.SeedFromConfig(aliaser, config, null);

        var text = aliaser.Alias("pgb_login_12844 failed at pgb-host-12844.example.test");
        var shape = DiagnosticsBundle.BuildConfigShape(config).ToJsonString();

        Assert.DoesNotContain("pgb-host-12844", text, StringComparison.Ordinal);
        Assert.DoesNotContain("pgb_login_12844", text, StringComparison.Ordinal);
        Assert.DoesNotContain("12844", shape, StringComparison.Ordinal);
    }
}
