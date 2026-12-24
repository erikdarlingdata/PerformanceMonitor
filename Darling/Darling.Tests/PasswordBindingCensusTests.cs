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
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Keeps the fields a saved password is bound to in step with everything else that names the same set (#5366): the
/// <see cref="ServerConnectionIdentity"/> properties, the bound field list and the connection strings built from a server.
/// Also pins the identity's comparison rule and the byte layout of the associated data.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class PasswordBindingCensusTests
{
    private static readonly ServerConnectionIdentity Base =
        new("example-sql-01", 1433, "sqlserver", "example_db", false, "sql", "example_login", "Mandatory", false, false, "example-replica-01");

    private static string[] IdentityProperties() =>
        typeof(ServerConnectionIdentity).GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Select(p => p.Name).OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private static string Snake(string pascal) =>
        Regex.Replace(pascal, "(?<!^)([A-Z])", "_$1").ToLowerInvariant();

    private static Dictionary<string, ServerConnectionIdentity> OneFieldChanged() => new()
    {
        [nameof(ServerConnectionIdentity.Host)] = Base with { Host = "example-sql-02" },
        [nameof(ServerConnectionIdentity.Port)] = Base with { Port = 1434 },
        [nameof(ServerConnectionIdentity.Engine)] = Base with { Engine = "postgres" },
        [nameof(ServerConnectionIdentity.Database)] = Base with { Database = "other_db" },
        [nameof(ServerConnectionIdentity.ReadOnlyIntent)] = Base with { ReadOnlyIntent = true },
        [nameof(ServerConnectionIdentity.Auth)] = Base with { Auth = "serviceprincipal" },
        [nameof(ServerConnectionIdentity.Username)] = Base with { Username = "other_login" },
        [nameof(ServerConnectionIdentity.EncryptMode)] = Base with { EncryptMode = "Optional" },
        [nameof(ServerConnectionIdentity.TrustServerCertificate)] = Base with { TrustServerCertificate = true },
        [nameof(ServerConnectionIdentity.MultiSubnetFailover)] = Base with { MultiSubnetFailover = true },
        [nameof(ServerConnectionIdentity.QueryStoreReplica)] = Base with { QueryStoreReplica = "other-replica" },
    };

    [Fact]
    public void The_server_binding_names_exactly_the_identity_properties()
    {
        var names = PasswordBinding.ServerFieldNames.OrderBy(n => n, StringComparer.Ordinal).ToArray();

        Assert.Equal(IdentityProperties(), names);
        Assert.Equal(names.Length, PasswordBinding.ForServer(Base).Fields.Count);
        Assert.Equal(IdentityProperties(), OneFieldChanged().Keys.OrderBy(n => n, StringComparer.Ordinal).ToArray());
    }

    [Fact]
    public void Changing_any_identity_property_changes_exactly_the_field_the_binding_names_for_it()
    {
        var baseline = PasswordBinding.ForServer(Base).Fields;

        foreach (var (property, changed) in OneFieldChanged())
        {
            var fields = PasswordBinding.ForServer(changed).Fields;
            var differing = Enumerable.Range(0, fields.Count).Where(i => fields[i] != baseline[i]).ToArray();

            Assert.True(differing.Length == 1, $"{property} changed {differing.Length} bound fields");
            Assert.Equal(property, PasswordBinding.ServerFieldNames[differing[0]]);
        }
    }

    [Fact]
    public void The_stored_column_list_and_the_row_mapping_cover_the_identity_properties()
    {
        var columns = ServerConnectionIdentity.StoredColumns.Split(',', StringSplitOptions.TrimEntries)
            .OrderBy(c => c, StringComparer.Ordinal).ToArray();
        var expected = IdentityProperties().Select(Snake).OrderBy(c => c, StringComparer.Ordinal).ToArray();

        Assert.Equal(expected, columns);
        Assert.Equal(
            IdentityProperties().Length,
            typeof(ServerConnectionIdentity).GetMethod(nameof(ServerConnectionIdentity.FromStoredColumns))!.GetParameters().Length);
    }

    [Fact]
    public void A_raw_row_maps_with_nulls_as_empty_text_and_zero_and_no_trimming_or_case_change()
    {
        var empty = ServerConnectionIdentity.FromStoredColumns(null, null, null, null, false, null, null, null, false, false, null);
        var row = ServerConnectionIdentity.FromStoredColumns(
            " Example-SQL-01 ", 1433, "SqlServer", "Example_Db", true, "SQL", "Example_Login", "Mandatory", true, true, null);

        Assert.Equal(new ServerConnectionIdentity("", 0, "", "", false, "", "", "", false, false, ""), empty);
        Assert.Equal(
            new ServerConnectionIdentity(
                " Example-SQL-01 ", 1433, "SqlServer", "Example_Db", true, "SQL", "Example_Login", "Mandatory", true, true, ""),
            row);
    }

    /// <summary>Each setting of a server, changed alone, for both engines and every authentication kind.</summary>
    private static IEnumerable<(PropertyInfo Property, MonitoredServer Before, MonitoredServer After)> OneSettingChanged()
    {
        foreach (var engine in new[] { "sqlserver", "postgresql" })
        foreach (var auth in new[] { "integrated", "sql", "serviceprincipal", "managedidentity" })
        foreach (var property in typeof(MonitoredServer).GetProperties().Where(p => p.SetMethod is { IsPublic: true }))
        {
            MonitoredServer Make() => new()
            {
                Name = "example", Engine = engine, Auth = auth, Host = "example-sql-01", Username = "example_login",
                RemediationUsername = "example_fix", RemediationEncryptedPassword = "example-blob",
            };
            var after = Make();
            var value = property.GetValue(after);
            var type = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;
            property.SetValue(after, property.Name switch
            {
                nameof(MonitoredServer.Engine) => engine == "sqlserver" ? "postgresql" : "sqlserver",
                nameof(MonitoredServer.Auth) => auth == "sql" ? "integrated" : "sql",
                nameof(MonitoredServer.EncryptMode) => "Optional",
                _ when type == typeof(string) => "other-value",
                _ when type == typeof(bool) => !((bool?)value ?? false),
                _ when type == typeof(int) => ((int?)value ?? 0) + 1433,
                _ when type == typeof(decimal) => ((decimal?)value ?? 0) + 1,
                _ when type.IsEnum => Enum.GetValues(type).Cast<object>().First(other => !other.Equals(value)),
                _ when type == typeof(List<string>) => new List<string> { "other-value" },
                _ => throw new NotSupportedException(
                    $"{property.Name} is a {type.Name}, and this test has no other value for it. Add one, or the setting is never checked."),
            });
            yield return (property, Make(), after);
        }
    }

    /// <summary>The connection string, or null when this shape of server is refused and so connects to nothing.</summary>
    private static string? Connects(Func<string> build)
    {
        try
        {
            return build();
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>A setting that changes where or how a server is connected to must change what its password is bound to,
    /// or an edit of that setting sends the stored password somewhere it was not sealed for (#5366).</summary>
    [Fact]
    public void Every_setting_that_changes_the_connection_string_changes_what_the_password_is_bound_to()
    {
        var changedConnections = 0;
        foreach (var (property, before, after) in OneSettingChanged())
        {
            var one = Connects(() => MonitoredServerConnection.BuildConnectionString(before, "example-password"));
            var two = Connects(() => MonitoredServerConnection.BuildConnectionString(after, "example-password"));
            if (one is null || two is null || one == two)
            {
                continue;
            }

            changedConnections++;
            Assert.True(
                ServerConnectionIdentity.Differ(before.ConnectionIdentity, after.ConnectionIdentity),
                property.Name + " changes the connection but not what the password is bound to");
        }

        Assert.True(changedConnections > 0);
    }

    [Fact]
    public void Every_setting_that_changes_the_remediation_connection_changes_what_its_password_is_bound_to()
    {
        static string[] Bound(MonitoredServer server) =>
            PasswordBinding.ForRemediation(server.ConnectionIdentity, server.RemediationUsername!).Fields
                .Select(f => f ?? "").ToArray();

        var changedConnections = 0;
        foreach (var (property, before, after) in OneSettingChanged())
        {
            var one = Connects(() => MonitoredServerConnection.BuildRemediationConnectionString(before, "example-password"));
            var two = Connects(() => MonitoredServerConnection.BuildRemediationConnectionString(after, "example-password"));
            if (one is null || two is null || one == two)
            {
                continue;
            }

            changedConnections++;
            Assert.False(
                Bound(before).SequenceEqual(Bound(after)),
                property.Name + " changes the remediation connection but not what its password is bound to");
        }

        Assert.True(changedConnections > 0);
    }

    [Fact]
    public void Identity_Differ_compares_each_field_by_its_rule()
    {
        Assert.False(ServerConnectionIdentity.Differ(Base, Base));
        foreach (var (field, changed) in OneFieldChanged())
        {
            Assert.True(ServerConnectionIdentity.Differ(Base, changed), field + " does not make two connections differ");
            Assert.True(ServerConnectionIdentity.Differ(changed, Base), field + " is not symmetric");
        }

        /* Host, username and database are ordinal. */
        Assert.True(ServerConnectionIdentity.Differ(Base, Base with { Host = "EXAMPLE-SQL-01" }));
        Assert.True(ServerConnectionIdentity.Differ(Base, Base with { Host = "example-sql-01 " }));
        Assert.True(ServerConnectionIdentity.Differ(Base, Base with { Username = "EXAMPLE_LOGIN" }));
        Assert.True(ServerConnectionIdentity.Differ(Base, Base with { Database = "EXAMPLE_DB" }));
        Assert.True(ServerConnectionIdentity.Differ(Base, Base with { Database = null }));

        /* Authentication, encrypt mode and engine ignore case. */
        Assert.False(ServerConnectionIdentity.Differ(Base, Base with { Auth = "SQL", EncryptMode = "MANDATORY", Engine = "SQLSERVER" }));
    }

    [Fact]
    public void The_associated_data_is_the_label_key_id_purpose_and_fields_each_with_a_four_byte_length()
    {
        var binding = PasswordBinding.ForSmtp("omega-01", 587, true, null);
        var expected = new List<byte>();
        foreach (var part in new[] { "PerformanceMonitor.Darling.sealed.v1", "0123456789abcdef", "smtp", "omega-01", "587", "1", "" })
        {
            var bytes = Encoding.UTF8.GetBytes(part);
            expected.AddRange(new byte[] { 0, 0, 0, (byte)bytes.Length });
            expected.AddRange(bytes);
        }

        Assert.Equal(expected.ToArray(), binding.EncodeAad("0123456789abcdef"));
        Assert.Equal(
            PasswordBinding.ForSmtp("omega-01", 587, true, "").EncodeAad("0123456789abcdef"),
            binding.EncodeAad("0123456789abcdef"));
        Assert.Equal(SHA256.HashData(binding.EncodeAad("")), binding.LegacyPinHash());
        Assert.NotEqual(binding.EncodeAad("0123456789abcdef"), binding.EncodeAad("fedcba9876543210"));
    }

    [Fact]
    public void Each_purpose_binds_its_fixed_number_of_fields_in_the_documented_text_form()
    {
        var server = PasswordBinding.ForServer(Base with { Auth = "SQL", EncryptMode = "Mandatory", Engine = "SqlServer", ReadOnlyIntent = true, QueryStoreReplica = null });
        var remediation = PasswordBinding.ForRemediation(Base with { Engine = "SqlServer" }, "example_fix");
        var smtp = PasswordBinding.ForSmtp("omega-01", 587, false, "example_mail_user");

        Assert.Equal("server", server.Purpose);
        Assert.Equal(
            new string?[] { "example-sql-01", "1433", "example_db", "1", "sql", "example_login", "mandatory", "0", "0", "sqlserver" },
            server.Fields.ToArray());
        Assert.Equal("remediation", remediation.Purpose);
        Assert.Equal(
            new string?[] { "example-sql-01", "example_db", "mandatory", "0", "0", "example_fix", "sqlserver" },
            remediation.Fields.ToArray());
        Assert.Equal("smtp", smtp.Purpose);
        Assert.Equal(new string?[] { "omega-01", "587", "0", "example_mail_user" }, smtp.Fields.ToArray());
    }

    [Fact]
    public void The_webhook_purpose_binds_slot_row_proxy_and_bound_url_and_names_only_known_slots()
    {
        const string KeyId = "0123456789abcdef";
        var teams = PasswordBinding.ForWebhook("teams", PasswordBinding.WebhookSettingsRow, "http://proxy.example:8080", null);
        var headers = PasswordBinding.ForWebhook("generic_headers", PasswordBinding.WebhookRouteRow(7), "", "sealed:v1:example");

        Assert.Equal("webhook", teams.Purpose);
        Assert.Equal(new string?[] { "teams", "notification", "http://proxy.example:8080", null }, teams.Fields.ToArray());
        Assert.Equal(new string?[] { "generic_headers", "route:7", "", "sealed:v1:example" }, headers.Fields.ToArray());
        Assert.Equal(
            PasswordBinding.ForWebhook("slack", "notification", null, null).EncodeAad(KeyId),
            PasswordBinding.ForWebhook("slack", "notification", "", "").EncodeAad(KeyId));
        Assert.Equal(
            new[] { "teams", "slack", "generic", "pagerduty", "generic_headers", "signing_key", "slack_bot", "slack_app" }, PasswordBinding.WebhookSlots.ToArray());
        Assert.Throws<ArgumentException>(() => PasswordBinding.ForWebhook("smtp", "notification", "", ""));

        /* Every field is part of what the value belongs to. */
        var baseAad = teams.EncodeAad(KeyId);
        Assert.NotEqual(baseAad, PasswordBinding.ForWebhook("slack", "notification", "http://proxy.example:8080", null).EncodeAad(KeyId));
        Assert.NotEqual(baseAad, PasswordBinding.ForWebhook("teams", "route:1", "http://proxy.example:8080", null).EncodeAad(KeyId));
        Assert.NotEqual(baseAad, PasswordBinding.ForWebhook("teams", "notification", "", null).EncodeAad(KeyId));
        Assert.NotEqual(baseAad, PasswordBinding.ForWebhook("teams", "notification", "http://proxy.example:8080", "x").EncodeAad(KeyId));
    }
}
