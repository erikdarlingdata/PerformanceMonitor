/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Principal;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Windows;

namespace PerformanceMonitorLite.Services;

/// <summary>The non-secret fields <c>--add-server</c> takes as flags. There is no password flag: an argument shows in the process list.</summary>
internal sealed record AddServerFlags(
    string? Host = null, string? DisplayName = null, string? Auth = null, string? Username = null, string? Database = null,
    string? EncryptMode = null, bool? TrustServerCertificate = null, bool? ReadOnlyIntent = null, bool? MultiSubnetFailover = null)
{
    internal bool Any => Host is not null || DisplayName is not null || Auth is not null || Username is not null || Database is not null
        || EncryptMode is not null || TrustServerCertificate is not null || ReadOnlyIntent is not null || MultiSubnetFailover is not null;
}

/// <summary>
/// #9237: <c>PerformanceMonitorLite.exe --add-server</c> (also <c>--add-servers</c>) adds monitored servers without the window,
/// like Darling's verb of the same name, for a headless Lite that runs as a user nobody signs in as. It writes the shared servers.json,
/// stores the password in that user's Credential Manager (target <c>PerformanceMonitorLite_</c> plus the server id) and records that
/// user's host confirmation.
///
/// <para>Servers come from a JSON array on standard input (fields as Darling's, #9582) or from flags for one server. A password is only
/// read from standard input, one line when flags name the server: never an argument, never echoed, never logged. There is no password
/// prompt, because Lite is a GUI-subsystem exe and a shell does not wait for one.</para>
///
/// <para>Every entry is checked before anything is written, and each refused entry is reported with its number and host (#9746).
/// Any refused entry exits with code 1 and no change. A server already listed (same address, database and read-only intent) is updated
/// in place, with the new password. A running Lite holds the server list in memory and writes it back, so the verb refuses to run
/// beside one: <c>--stop</c> first.</para>
/// </summary>
internal static class AddServerCommand
{
    internal const int ExitAdded = 0;
    internal const int ExitRefused = 1;

    private const string RunningLiteRefusal =
        "Performance Monitor Lite is running. It keeps the server list in memory and writes it back, so a server added now would be lost. "
        + "Run PerformanceMonitorLite.exe --stop, then --add-server again, then start Lite: it collects from the new server from that start.";

    /// <summary>One server to add, as read from JSON or flags and normalised.</summary>
    /// <remarks>#9582: a null encryption mode or switch is one the run did not give. A new server then takes the default, and a listed one keeps its value.</remarks>
    internal sealed record Entry(
        string Host, string? DisplayName, string AuthenticationType, string? Username, string? Password, string? Database,
        string? EncryptMode = null, bool? TrustServerCertificate = null, bool? ReadOnlyIntent = null, bool? MultiSubnetFailover = null,
        IReadOnlyList<UnreadServerKey>? UnreadKeys = null,
        bool? IsEnabled = null, IReadOnlyList<string>? ExcludedDatabases = null, string? ManagedIdentityClientId = null,
        string? AzureTenantId = null, string? QueryStoreReplica = null, decimal? MonthlyCostUsd = null);

    /// <summary>Every key <see cref="ReadEntries"/> reads from a JSON entry, matched in any letter case. A key the parse starts to read is added here,
    /// or the answer names it as unread (#9780). Darling's port, aws_role_arn, aws_external_id, capture_plans and
    /// alert_delivery_mode_override are not read here, so an entry that carries one is told so.</summary>
    internal static readonly string[] ReadKeys =
    [
        "host", "display_name", "database", "engine", "auth", "username", "password",
        "encrypt_mode", "trust_server_certificate", "read_only_intent", "multi_subnet_failover",
        "is_enabled", "excluded_databases", "managed_identity_client_id", "azure_tenant_id", "query_store_replica", "monthly_cost_usd",
    ];

    private static readonly AddServerEntryKeys s_entryKeys = new(ReadKeys, StringComparer.OrdinalIgnoreCase);

    /// <summary>What the verb needs from the machine, so a test runs it with none of it.</summary>
    internal sealed record Machine(
        Func<ServerManager> ManagerFactory,
        Func<bool> LiteIsRunning,
        Func<ServerConnection, string?, string?, Task<string?>> TestConnection,
        string AccountName,
        string HostRecordFolder,
        bool InsideRunningLite = false);

    /// <summary>One server a run added or updated (#9640), as the run reports it: the MCP <c>add_servers</c> tool answers with these rows.</summary>
    /// <remarks>#9780: <paramref name="UnreadKeys"/> are the keys of the entry the parse did not read, so the answer names them beside the row.</remarks>
    internal sealed record Saved(string DisplayName, string Host, string? Database, bool Updated, IReadOnlyList<UnreadServerKey>? UnreadKeys = null);

    /// <summary>The rows a run saved, with the path of the server list it wrote them to.</summary>
    internal sealed class SaveLog : List<Saved>
    {
        internal string? ServerListPath { get; set; }
    }

    internal static string AuthWord(string value) => value.Trim().ToLowerInvariant() switch
    {
        "windows" or "integrated" => AuthenticationTypes.Windows,
        "sql" or "sqlserver" or "sql server" => AuthenticationTypes.SqlServer,
        "serviceprincipal" or "service principal" => AuthenticationTypes.ServicePrincipal,
        "managedidentity" or "managed identity" => AuthenticationTypes.ManagedIdentity,
        "entradefault" or "entradefaultcredential" => AuthenticationTypes.EntraDefaultCredential,
        _ => string.Empty
    };

    /// <summary>#9582: the encryption word as Darling's <c>encrypt_mode</c> reads it, or empty for an unknown word.</summary>
    internal static string EncryptWord(string value) => value.Trim().ToUpperInvariant() switch
    {
        "OPTIONAL" => "Optional",
        "MANDATORY" => "Mandatory",
        "STRICT" => "Strict",
        _ => string.Empty
    };

    private static bool IsBoolFlag(string name) =>
        name.Equals("--trust-server-certificate", StringComparison.OrdinalIgnoreCase)
        || name.Equals("--read-only-intent", StringComparison.OrdinalIgnoreCase)
        || name.Equals("--multi-subnet-failover", StringComparison.OrdinalIgnoreCase);

    private static bool? TrueOrFalse(string? text) =>
        string.Equals(text?.Trim(), "true", StringComparison.OrdinalIgnoreCase) ? true
        : string.Equals(text?.Trim(), "false", StringComparison.OrdinalIgnoreCase) ? false
        : null;

    /// <summary>
    /// Parses the arguments after the verb: <c>--host</c>, <c>--name</c>, <c>--auth</c>, <c>--username</c> (or <c>--login</c>),
    /// <c>--database</c> and <c>--encrypt-mode</c>, each as <c>--flag value</c> or <c>--flag=value</c>, and the switches
    /// <c>--trust-server-certificate</c>, <c>--read-only-intent</c> and <c>--multi-subnet-failover</c> (#9582), alone (true) or
    /// with <c>true</c> or <c>false</c>. A password flag is refused with the reason, and so is anything else.
    /// </summary>
    internal static bool TryParseArgs(IEnumerable<string> args, out AddServerFlags flags, out string? errorMessage)
    {
        errorMessage = null;
        string? host = null, displayName = null, auth = null, username = null, database = null, encryptMode = null;
        bool? trustCertificate = null, readOnlyIntent = null, multiSubnet = null;
        var rest = args
            .Where(a => !string.Equals(a, LiteStartupPlan.AddServerArg, StringComparison.OrdinalIgnoreCase)
                && !string.Equals(a, LiteStartupPlan.AddServersArg, StringComparison.OrdinalIgnoreCase))
            .ToArray();

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            var name = arg;
            string? value = null;
            var equals = arg.IndexOf('=');
            if (equals > 0)
            {
                name = arg[..equals];
                value = arg[(equals + 1)..];
            }

            if (!name.StartsWith('-'))
            {
                /* The position, never the text: a stray value can be a password typed in the wrong place. */
                errorMessage = $"Unexpected argument {i + 1}. --add-server takes --host, --name, --auth, --username (--login), --database, --encrypt-mode, --trust-server-certificate, --read-only-intent and --multi-subnet-failover.";
                break;
            }

            if (name.Equals("--password", StringComparison.OrdinalIgnoreCase) || name.Equals("--pwd", StringComparison.OrdinalIgnoreCase))
            {
                errorMessage = "There is no password flag: an argument shows in the process list and in shell history. "
                    + "Pipe the password on stdin (one line, with flags) or pipe a JSON array on stdin.";
                break;
            }

            if (!(name.Equals("--host", StringComparison.OrdinalIgnoreCase) || name.Equals("--name", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--auth", StringComparison.OrdinalIgnoreCase) || name.Equals("--username", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--login", StringComparison.OrdinalIgnoreCase) || name.Equals("--database", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--encrypt-mode", StringComparison.OrdinalIgnoreCase) || IsBoolFlag(name)))
            {
                /* The position, never the text: a password typed as an option (-PSecret, -Password:Secret) would be echoed back. */
                errorMessage = $"Unknown option at argument {i + 1}. --add-server takes --host, --name, --auth, --username (--login), --database, --encrypt-mode, --trust-server-certificate, --read-only-intent and --multi-subnet-failover.";
                break;
            }

            if (IsBoolFlag(name))
            {
                /* A switch alone means true. The next argument is its value only when it is true or false. */
                if (value is null && i + 1 < rest.Length && TrueOrFalse(rest[i + 1]) is not null)
                    value = rest[++i];
                var flagValue = value is null ? true : TrueOrFalse(value);
                if (flagValue is null)
                {
                    errorMessage = $"{name} takes true or false, or no value for true.";
                    break;
                }

                switch (name.ToLowerInvariant())
                {
                    case "--trust-server-certificate": trustCertificate = flagValue; break;
                    case "--read-only-intent": readOnlyIntent = flagValue; break;
                    default: multiSubnet = flagValue; break;
                }

                continue;
            }

            if (value is null)
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"{name} needs a value: {name} <value>";
                    break;
                }

                value = rest[++i];
            }

            switch (name.ToLowerInvariant())
            {
                case "--host": host = value; break;
                case "--name": displayName = value; break;
                case "--auth": auth = value; break;
                case "--username":
                case "--login": username = value; break;
                case "--encrypt-mode": encryptMode = value; break;
                default: database = value; break;
            }
        }

        flags = new AddServerFlags(host, displayName, auth, username, database, encryptMode, trustCertificate, readOnlyIntent, multiSubnet);
        return errorMessage is null;
    }

    /// <summary>
    /// The most bytes of a piped password the strict reader holds (#9753): <see cref="CredentialStore.MaxSecretLength"/>
    /// UTF-16 units at three UTF-8 bytes each. A longer one is refused before it is read in full.
    /// </summary>
    internal const int MaxPipedPasswordBytes = CredentialStore.MaxSecretLength * 3;

    /// <summary>Normalises the entries: the JSON array, or the one entry the flags name with its password read from <paramref name="passwordInput"/> as bytes (#9753).</summary>
    internal static (List<Entry>? Entries, string? Problem) ReadEntries(AddServerFlags flags, TextReader input, bool inputRedirected, Stream? passwordInput = null)
    {
        if (flags.Any)
        {
            if (string.IsNullOrWhiteSpace(flags.Host))
                return (null, "--host is required when a server is given as flags: --add-server --host <host> [--name <name>] [--auth windows|sql|serviceprincipal|managedidentity|entradefault] [--username <login>] [--database <db>] [--encrypt-mode optional|mandatory|strict] [--trust-server-certificate [true|false]] [--read-only-intent [true|false]] [--multi-subnet-failover [true|false]]");

            var encrypt = string.IsNullOrWhiteSpace(flags.EncryptMode) ? null : EncryptWord(flags.EncryptMode);
            if (encrypt is { Length: 0 })
                return (null, EncryptRefusal(flags.EncryptMode!));

            var auth = string.IsNullOrWhiteSpace(flags.Auth) ? AuthenticationTypes.Windows : AuthWord(flags.Auth);
            if (auth.Length == 0)
                return (null, AuthRefusal(flags.Auth!));

            string? password = null;
            if (auth is AuthenticationTypes.SqlServer or AuthenticationTypes.ServicePrincipal)
            {
                if (!inputRedirected)
                    return (null, "A password is read from stdin, and stdin is not redirected, so no server was added. "
                        + "There is no password prompt (this program has no console of its own, so a shell and the program would both read the keys). "
                        + "Pipe the password as one line, or pipe a JSON array with a password field.");

                /* #9753: the password is read as bytes with the strict reader Darling's --add-server and --set-login-password use, not through
                   a text reader: a byte order mark, UTF-16 from a Windows pipe, a second line and a non-UTF-8 byte are refused, and the characters
                   saved are the UTF-8 characters sent. */
                password = StrictStdinPassword.Read(
                    passwordInput ?? Stream.Null, MaxPipedPasswordBytes,
                    "The password is longer than can be stored. Nothing was changed.",
                    "The password contains characters that cannot be stored. Nothing was changed.",
                    out var refusal);
                if (refusal is not null)
                    return (null, refusal);

                if (string.IsNullOrEmpty(password))
                    return (null, "No password was read from stdin, so no server was added.");
            }

            return ([new Entry(flags.Host.Trim(), NullIfBlank(flags.DisplayName), auth, NullIfBlank(flags.Username), password, NullIfBlank(flags.Database),
                encrypt, flags.TrustServerCertificate, flags.ReadOnlyIntent, flags.MultiSubnetFailover)], null);
        }

        if (!inputRedirected)
            return (null, "No server was added: stdin is not redirected, so there is no JSON array to read, and no flag names a server. "
                + "There is no prompt (this program has no console of its own, so a shell and the program would both read the keys). "
                + "Pipe a JSON array of servers on stdin, or name one server with --host.");

        string json;
        try
        {
            json = input.ReadToEnd();
        }
        catch (IOException)
        {
            json = string.Empty;
        }

        if (string.IsNullOrWhiteSpace(json))
            return (null, UsageText());

        JsonElement root;
        try
        {
            using var doc = JsonDocument.Parse(json);
            root = doc.RootElement.Clone();
        }
        catch (JsonException ex)
        {
            /* Only the position: the driver's own text quotes the input from the bad token to the end, and that can be a password. */
            return (null, $"The JSON on stdin is not valid at line {(ex.LineNumber ?? 0) + 1}, byte {(ex.BytePositionInLine ?? 0) + 1}. It must be an array of servers.");
        }

        if (root.ValueKind != JsonValueKind.Array)
            return (null, "stdin must be a JSON array of servers, even for one server.");

        var entries = new List<Entry>();
        var number = 0;
        foreach (var item in root.EnumerateArray())
        {
            number++;
            if (item.ValueKind != JsonValueKind.Object)
                return (null, $"Entry {number} is not an object.");

            /* #9780: a key this parse does not read is dropped, so a refusal of the entry names it too (a hostname for host is found here). */
            var unread = s_entryKeys.Unread(item.EnumerateObject().Select(property => property.Name));
            (List<Entry>?, string?) Refused(string reason) =>
                (null, unread.Count == 0 ? reason : $"{reason} Not read, so not applied: {AddServerEntryKeys.Describe(unread)}");

            string? Field(string name)
            {
                foreach (var property in item.EnumerateObject())
                {
                    if (property.Name.Equals(name, StringComparison.OrdinalIgnoreCase) && property.Value.ValueKind == JsonValueKind.String)
                        return property.Value.GetString();
                }

                return null;
            }

            var host = NullIfBlank(Field("host"));
            if (host is null)
                return Refused($"Entry {number}: host is required.");

            var engine = NullIfBlank(Field("engine"));
            if (engine is not null && !engine.Equals("sqlserver", StringComparison.OrdinalIgnoreCase))
                return Refused($"Entry {number}: Lite monitors SQL Server only, so engine '{engine}' is refused.");

            var authText = NullIfBlank(Field("auth"));
            var auth = authText is null ? AuthenticationTypes.Windows : AuthWord(authText);
            if (auth.Length == 0)
                return Refused($"Entry {number}: {AuthRefusal(authText!)}");

            /* #9582: read as Darling's add_servers reads them. A JSON null is not given. An unknown word, or a value that is not a JSON true or false, is refused. */
            string? encrypt = null;
            var encryptKind = ValueKind(item, "encrypt_mode");
            if (encryptKind is not (JsonValueKind.Undefined or JsonValueKind.Null or JsonValueKind.String))
                return Refused($"Entry {number}: encrypt_mode must be \"Optional\", \"Mandatory\" or \"Strict\".");
            if (NullIfBlank(Field("encrypt_mode")) is { } encryptText)
            {
                encrypt = EncryptWord(encryptText);
                if (encrypt.Length == 0)
                    return Refused($"Entry {number}: {EncryptRefusal(encryptText)}");
            }

            var switches = new bool?[4];
            var switchNames = new[] { "trust_server_certificate", "read_only_intent", "multi_subnet_failover", "is_enabled" };
            for (var f = 0; f < switchNames.Length; f++)
            {
                var kind = ValueKind(item, switchNames[f]);
                if (kind is JsonValueKind.Undefined or JsonValueKind.Null)
                    continue;
                if (kind is not (JsonValueKind.True or JsonValueKind.False))
                    return Refused($"Entry {number}: {switchNames[f]} must be true or false.");
                switches[f] = kind == JsonValueKind.True;
            }

            /* #12595: the settings remove_server's undo carries back. A JSON null or a blank is not given, as above. */
            foreach (var textName in new[] { "managed_identity_client_id", "azure_tenant_id", "query_store_replica" })
            {
                if (ValueKind(item, textName) is not (JsonValueKind.Undefined or JsonValueKind.Null or JsonValueKind.String))
                    return Refused($"Entry {number}: {textName} must be text.");
            }

            var managedIdentity = NullIfBlank(Field("managed_identity_client_id"));
            if (managedIdentity is not null && auth != AuthenticationTypes.ManagedIdentity)
                return Refused($"Entry {number}: managed_identity_client_id applies to ManagedIdentity authentication only.");
            var tenant = NullIfBlank(Field("azure_tenant_id"));
            if (tenant is not null && auth != AuthenticationTypes.ServicePrincipal)
                return Refused($"Entry {number}: azure_tenant_id applies to ServicePrincipal authentication only.");

            List<string>? excluded = null;
            decimal? cost = null;
            foreach (var property in item.EnumerateObject())
            {
                if (property.Value.ValueKind == JsonValueKind.Null)
                    continue;

                if (property.Name.Equals("excluded_databases", StringComparison.OrdinalIgnoreCase))
                {
                    if (property.Value.ValueKind != JsonValueKind.Array
                        || property.Value.EnumerateArray().Any(n => n.ValueKind != JsonValueKind.String))
                        return Refused($"Entry {number}: excluded_databases must be an array of database names.");
                    var names = property.Value.EnumerateArray().Select(n => n.GetString()!).ToArray();
                    if (ExcludedDatabaseNames.Refusal(names, "excluded_databases") is { } excludedRefusal)
                        return Refused($"Entry {number}: {excludedRefusal}");
                    excluded = names.Where(n => !string.IsNullOrWhiteSpace(n)).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
                }
                else if (property.Name.Equals("monthly_cost_usd", StringComparison.OrdinalIgnoreCase))
                {
                    if (property.Value.ValueKind != JsonValueKind.Number)
                        return Refused($"Entry {number}: monthly_cost_usd must be a number, zero or more.");
                    var (parsed, costError) = AddServerDialog.ParseMonthlyCostText(property.Value.GetRawText());
                    if (costError is not null)
                        return Refused($"Entry {number}: {costError}");
                    cost = parsed;
                }
            }

            entries.Add(new Entry(host, NullIfBlank(Field("display_name")), auth, NullIfBlank(Field("username")), Field("password"), NullIfBlank(Field("database")),
                encrypt, switches[0], switches[1], switches[2], unread.Count == 0 ? null : unread,
                switches[3], excluded, managedIdentity, tenant, NullIfBlank(Field("query_store_replica")), cost));
        }

        return entries.Count == 0 ? (null, "The array is empty, so no server was added.") : (entries, null);
    }

    private static JsonValueKind ValueKind(JsonElement item, string name)
    {
        foreach (var property in item.EnumerateObject())
        {
            if (property.Name.Equals(name, StringComparison.OrdinalIgnoreCase))
                return property.Value.ValueKind;
        }

        return JsonValueKind.Undefined;
    }

    internal static string EncryptRefusal(string word) =>
        $"encrypt_mode '{word}' is not supported here. Use Optional, Mandatory or Strict.";

    internal static string AuthRefusal(string word) =>
        $"Authentication '{word}' is not supported here. Use windows, sql, serviceprincipal, managedidentity or entradefault. "
        + "Microsoft Entra MFA and device code need someone to sign in, which this verb does not have: add that server in the window.";

    private static string? NullIfBlank(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    /// <summary>#9780: one line per entry that carries a key the parse did not read, for a run that was refused (an added entry's keys ride on its <see cref="Saved"/> row).</summary>
    internal static List<string> UnreadNotes(IEnumerable<Entry> entries)
    {
        var notes = new List<string>();
        var number = 0;
        foreach (var entry in entries)
        {
            number++;
            if (entry.UnreadKeys is { Count: > 0 } unread)
                notes.Add($"Entry {number} ({entry.Host}): not read, so not applied: {AddServerEntryKeys.Describe(unread)}");
        }

        return notes;
    }

    internal static string UsageText() =>
        "Nothing arrived on stdin, so no server was added." + System.Environment.NewLine
        + "--add-server reads a JSON ARRAY of servers from stdin: [{\"host\":\"sql01\",\"auth\":\"sql\",\"username\":\"login\",\"password\":\"...\"}]" + System.Environment.NewLine
        + "or one server from flags: --host <host> [--name <name>] [--auth windows|sql|serviceprincipal|managedidentity|entradefault] [--username <login>] [--database <db>] [--encrypt-mode optional|mandatory|strict] [--trust-server-certificate [true|false]] [--read-only-intent [true|false]] [--multi-subnet-failover [true|false]]," + System.Environment.NewLine
        + "with the password piped on stdin as one line. There is no password flag. Run it as the Windows user that runs Lite: the password is stored for that user.";

    /// <summary>
    /// Runs the verb over <paramref name="env"/>. Exit 0 when every entry was added or updated, 1 when the run was refused (every refusal
    /// on <paramref name="error"/>, nothing changed).
    /// </summary>
    internal static async Task<int> RunAsync(
        IEnumerable<string> args, TextReader input, bool inputRedirected, TextWriter output, TextWriter error, Machine env, Stream? passwordInput = null)
    {
        if (!TryParseArgs(args, out var flags, out var argError))
        {
            error.WriteLine(argError);
            return ExitRefused;
        }

        /* A running Lite holds the server list in memory and writes it back on its own changes (a favorite, a last-connected time,
           a setting), so a server added to the file now would be lost, and it would not be collected until a restart anyway. */
        if (env.LiteIsRunning())
        {
            error.WriteLine(RunningLiteRefusal);
            return ExitRefused;
        }

        var (entries, problem) = ReadEntries(flags, input, inputRedirected, passwordInput);
        if (entries is null)
        {
            if (problem == UsageText())
                output.WriteLine(problem);
            else
                error.WriteLine(problem);
            return ExitRefused;
        }

        var saved = new SaveLog();
        var exit = await SaveEntriesAsync(entries, error, env, saved);
        if (exit != ExitAdded)
        {
            foreach (var note in UnreadNotes(entries))
                error.WriteLine(note);
            return exit;
        }

        foreach (var row in saved)
        {
            output.WriteLine($"{(row.Updated ? "Updated" : "Added")} {row.DisplayName} ({row.Host}).");
            /* #9780: names only, never a value, so a password sent under a wrong key stays out of the output. */
            if (row.UnreadKeys is { Count: > 0 } unread)
                output.WriteLine($"  Not read, so not applied: {AddServerEntryKeys.Describe(unread)}");
        }

        output.WriteLine($"Credentials were stored for the Windows account {env.AccountName}.");
        output.WriteLine($"Server list: {saved.ServerListPath}");
        output.WriteLine($"Host confirmation: {Path.Combine(env.HostRecordFolder, ServerHostBindings.FileName)}");
        output.WriteLine("Start Lite to collect from these servers. A Lite that is already running does not see them until it is stopped and started again.");
        return ExitAdded;
    }

    /// <summary>#9746: the last line of a run that refused entries: how many, and that nothing was added or updated, the entries that passed included.</summary>
    internal static string RefusedSummary(int refused, int total) =>
        total == 1
            ? "The entry was refused, so nothing was added or updated."
            : refused == total
                ? $"All {total} entries were refused, so nothing was added or updated."
                : $"{refused} of {total} entries {(refused == 1 ? "was" : "were")} refused, so nothing was added or updated, not even the {total - refused} that passed their checks. "
                    + $"Fix the refused {(refused == 1 ? "entry" : "entries")} and submit all {total} again.";

    /// <summary>
    /// The check and the save of <paramref name="entries"/>, the part of <see cref="RunAsync"/> after the input is read (#9640: the MCP
    /// <c>add_servers</c> tool runs it over the running Lite's own server manager). Each refused entry is reported on
    /// <paramref name="error"/> (#9746), any refusal ends the run with <see cref="ExitRefused"/> and no change, and the servers
    /// added or updated are appended to <paramref name="saved"/>.
    /// </summary>
    internal static async Task<int> SaveEntriesAsync(List<Entry> entries, TextWriter error, Machine env, SaveLog saved)
    {
        /* The rules that need no server list run first, so a refused entry never even opens (or creates) servers.json. */
        var pending = new List<(Entry Entry, string Label, ServerConnection Candidate)>();
        var seen = new List<ServerConnection>();
        var refused = 0;
        var number = 0;
        foreach (var entry in entries)
        {
            number++;
            var label = $"Entry {number} ({ServerFieldText.Escape(entry.Host)})";
            /* The read-only intent is part of the server's identity, so a run that does not give it names the server without it. */
            var candidate = new ServerConnection { ServerName = entry.Host, DatabaseName = entry.Database, ReadOnlyIntent = entry.ReadOnlyIntent ?? false };
            /* Against every earlier entry, refused or not, so a duplicate of a refused entry is reported in this run and not the next. */
            var listedTwice = seen.Any(p => ServerManager.IsSameServerIgnoringCase(p, candidate));
            seen.Add(candidate);

            /* #9787: the display name, host, database and login hold no control character, the rule every Darling writer applies. */
            if (ServerFieldText.FirstRefusal(entry.DisplayName, entry.Host, entry.Database, entry.Username) is { } fieldRefusal)
            {
                error.WriteLine($"{label}: {fieldRefusal}");
                refused++;
                continue;
            }

            if (ServerManager.HostRefusal(entry.Host, null) is { } hostRefusal)
            {
                error.WriteLine($"{label}: {hostRefusal}");
                refused++;
                continue;
            }

            if (ServerEntryRules.CredentialRefusal(entry.AuthenticationType, entry.Username, entry.Password) is { } credentialRefusal)
            {
                error.WriteLine($"{label}: {credentialRefusal}");
                refused++;
                continue;
            }

            if (entry.AuthenticationType == AuthenticationTypes.SqlServer && string.IsNullOrEmpty(entry.Password))
            {
                error.WriteLine($"{label}: a password is required for SQL Server authentication.");
                refused++;
                continue;
            }

            if (listedTwice)
            {
                error.WriteLine($"{label}: the same server is listed twice.");
                refused++;
                continue;
            }

            pending.Add((entry, label, candidate));
        }

        /* Every entry was refused by a rule that needs no server list: servers.json is still never opened. */
        if (refused > 0 && pending.Count == 0)
        {
            error.WriteLine(RefusedSummary(refused, entries.Count));
            return ExitRefused;
        }

        var manager = env.ManagerFactory();
        saved.ServerListPath = manager.ConfigFilePath;
        var planned = new List<(Entry Entry, ServerConnection Server, bool Exists, ServerConnection? Listed)>();
        foreach (var (entry, label, candidate) in pending)
        {
            var listed = manager.GetAllServers();
            var existing = listed.FirstOrDefault(s => ServerManager.IsSameServer(s, candidate));
            if (existing is null && listed.FirstOrDefault(s => ServerManager.IsSameServerIgnoringCase(s, candidate)) is { } spelledAnotherWay)
            {
                /* The listed entry is the same server in another letter case. The id hashes the spelling, so it would not collide and a
                   second entry for the one server would be added. A case-blind match here would skip the ordinal host check, so it is refused. */
                error.WriteLine($"{label}: the listed entry '{ServerHostChange.Shown(ServerManager.NameForMessage(spelledAnotherWay))}' (host '{ServerHostChange.Shown(spelledAnotherWay.ServerName)}', "
                    + $"database '{ServerHostChange.Shown(spelledAnotherWay.DatabaseName)}') is this server spelled in another letter case, so nothing was changed. "
                    + "Add this server with the host and database spelled as the entry has them.");
                refused++;
                continue;
            }

            if (existing is null && manager.FindServerIdHolder(candidate) is { } holder)
            {
                error.WriteLine($"{label}: {ServerManager.DescribeIdHolder(candidate, holder)}");
                refused++;
                continue;
            }

            /* #12595: the Edit Server window's replica rule, before anything connects. A replica the listed entry already has is kept. */
            if (ServerManager.ReplicaRefusal(entry.QueryStoreReplica, existing is null ? null : existing.QueryStoreReplica ?? "") is { } replicaRefusal)
            {
                error.WriteLine($"{label}: {replicaRefusal}");
                refused++;
                continue;
            }

            if (existing is not null)
            {
                /* The storage name joins the host and the database, so a host such as "tcp:sql01" matches an entry for host "tcp" and
                   database "sql01". It is the same server only when the host and the database each match. */
                if (!string.Equals(existing.ServerName, entry.Host, StringComparison.Ordinal)
                    || !string.Equals(BlankToEmpty(existing.DatabaseName), BlankToEmpty(entry.Database), StringComparison.Ordinal))
                {
                    error.WriteLine($"{label}: the listed entry '{ServerHostChange.Shown(ServerManager.NameForMessage(existing))}' (host '{ServerHostChange.Shown(existing.ServerName)}', "
                        + $"database '{ServerHostChange.Shown(existing.DatabaseName)}') has the same storage name as this server but a different host or database, so nothing was changed. "
                        + "Remove that entry, or add this server with the host and database spelled as the entry has them.");
                    refused++;
                    continue;
                }

                /* Two entries with one Id: an update replaces the first of them, which may not be the one matched here. */
                if (listed.FirstOrDefault(s => !ReferenceEquals(s, existing) && s.Id == existing.Id) is { } sameId)
                {
                    error.WriteLine($"{label}: the listed entries '{ServerHostChange.Shown(ServerManager.NameForMessage(existing))}' and '{ServerHostChange.Shown(ServerManager.NameForMessage(sameId))}' "
                        + "have the same Id, so an update could replace the wrong one and nothing was changed. Remove one of them in the Add Server window or Manage Servers and run this again.");
                    refused++;
                    continue;
                }

                /* A saved password is written only for a server whose Id is a GUID, so the entry would be "updated" with no password stored. */
                if (entry.AuthenticationType is AuthenticationTypes.SqlServer or AuthenticationTypes.ServicePrincipal && !ServerCredentialIds.IsUsable(existing.Id))
                {
                    error.WriteLine($"{label}: the listed entry for this server has an Id that is not a GUID, so Lite stores no password for it and nothing was changed. "
                        + "Remove the entry and add the server again to give it a normal Id.");
                    refused++;
                    continue;
                }

                /* The entry's own settings are in a file any local account can change. The connection test below and the stored password
                   would use them, so one this Windows account has not confirmed is refused here, before anything connects. */
                var unconfirmed = UnconfirmedSettings(existing, manager.HostChangeIfSaved(existing),
                    keepsManagedIdentityClientId: entry.AuthenticationType == AuthenticationTypes.ManagedIdentity && entry.ManagedIdentityClientId is null,
                    replacesEncryption: entry.EncryptMode is not null, replacesCertificate: entry.TrustServerCertificate is not null,
                    replacesReplica: entry.QueryStoreReplica is not null);
                if (unconfirmed.Count > 0)
                {
                    error.WriteLine($"{label}: the listed entry for this server holds {string.Join(", ", unconfirmed)} that this Windows account has not confirmed, so nothing was changed. "
                        + "Confirm the setting in the Add Server window, or remove the entry and add the server again.");
                    refused++;
                    continue;
                }
            }

            /* #9640: inside a running Lite the listed entry is the instance the app itself holds, and the lines below change it before the
               connection test. A refused test would leave those changes in memory, to be saved with the next list write, so the run works on
               a copy and UpdateServer swaps it in once the test has passed. */
            var server = existing is null
                ? new ServerConnection { ServerName = entry.Host, DatabaseName = entry.Database, ReadOnlyIntent = entry.ReadOnlyIntent ?? false }
                : env.InsideRunningLite ? CopyOf(existing) : existing;
            if (existing is null)
                server.DisplayName = entry.DisplayName ?? entry.Host;
            else if (entry.DisplayName is not null)
                server.DisplayName = entry.DisplayName;
            /* #9582: a setting the run gives replaces the listed one, and the host confirmation records it for this account. */
            if (entry.EncryptMode is not null)
                server.EncryptMode = entry.EncryptMode;
            if (entry.TrustServerCertificate is not null)
                server.TrustServerCertificate = entry.TrustServerCertificate.Value;
            if (entry.MultiSubnetFailover is not null)
                server.MultiSubnetFailover = entry.MultiSubnetFailover.Value;
            server.AuthenticationType = entry.AuthenticationType;
            server.CredentialProfileId = null;
            server.AzureClientId = entry.AuthenticationType == AuthenticationTypes.ServicePrincipal ? entry.Username : null;
            if (entry.AuthenticationType != AuthenticationTypes.ManagedIdentity)
                server.ManagedIdentityClientId = null;
            if (entry.ManagedIdentityClientId is not null)
                server.ManagedIdentityClientId = entry.ManagedIdentityClientId;
            if (entry.AzureTenantId is not null)
                server.AzureTenantId = entry.AzureTenantId;
            if (entry.QueryStoreReplica is not null)
                server.QueryStoreReplica = entry.QueryStoreReplica;
            if (entry.IsEnabled is not null)
                server.IsEnabled = entry.IsEnabled.Value;
            if (entry.MonthlyCostUsd is not null)
                server.MonthlyCostUsd = entry.MonthlyCostUsd.Value;
            if (entry.ExcludedDatabases is not null)
                server.ExcludedDatabases = entry.ExcludedDatabases.ToList();

            var failure = await env.TestConnection(server, entry.Username, entry.Password);
            if (failure is not null)
            {
                error.WriteLine($"{label}: could not connect: {failure}");
                refused++;
                continue;
            }

            planned.Add((entry, server, existing is not null, existing));
        }

        /* #9746: every entry was checked and every refusal is above. Nothing is written when any entry was refused, so the entries that passed
           are not added either, and the last line says so. */
        if (refused > 0)
        {
            error.WriteLine(RefusedSummary(refused, entries.Count));
            return ExitRefused;
        }

        /* The tests above take seconds each: a Lite started meanwhile would write the list back over this run. */
        if (env.LiteIsRunning())
        {
            error.WriteLine(RunningLiteRefusal);
            return ExitRefused;
        }

        /* Everything passed: only now is anything written. The manager saves the list and confirms the host before it writes the
           credential, so a refused or failed credential write part way through would leave a partial result: the run undoes it. */
        var undo = WriteUndo.Take(manager, Path.Combine(env.HostRecordFolder, ServerHostBindings.FileName), planned.Select(p => p.Server).ToList());
        var reached = 0;
        foreach (var (entry, server, exists, listed) in planned)
        {
            reached++;
            try
            {
                if (exists)
                {
                    manager.UpdateServer(server, entry.Username, entry.Password);
                    manager.ConfirmHost(server);
                }
                else
                {
                    manager.AddServer(server, entry.Username, entry.Password);
                }
            }
            catch (Exception ex)
            {
                error.WriteLine($"{ManagerLabel(server)}: {ex.Message}");
                UndoWrites(error, env, manager, undo, reached, saved, exists ? null : server, exists ? listed : null);
                return ExitRefused;
            }

            saved.Add(new Saved(server.DisplayName, server.ServerName, server.DatabaseName, exists, entry.UnreadKeys));
        }

        /* The manager reports a failed write of the host record instead of throwing, and the run would then say Added. */
        if (manager.HostRecordSaveProblem is { } recordProblem)
        {
            error.WriteLine(recordProblem);
            UndoWrites(error, env, manager, undo, reached, saved, null, null, everyEntrySaved: true);
            return ExitRefused;
        }

        return ExitAdded;
    }

    /// <summary>
    /// Puts back what a failed run wrote. With no Lite open, the files and credentials go back as they were. Inside a running Lite (#9640)
    /// the server manager writes the list back itself, so restoring the file would make file and list disagree. The failed entry changes
    /// nothing: a new one is removed, an updated one is put back (<paramref name="failedUpdateListed"/>, the listed instance, and its saved
    /// login). Entries saved before it stay saved and the message says which. With <paramref name="everyEntrySaved"/> (only the host
    /// record write failed) no entry failed and the message says every entry stays saved.
    /// </summary>
    private static void UndoWrites(TextWriter error, Machine env, ServerManager manager, WriteUndo undo, int reached, SaveLog saved, ServerConnection? failedNew, ServerConnection? failedUpdateListed, bool everyEntrySaved = false)
    {
        if (!env.InsideRunningLite)
        {
            foreach (var line in undo.Restore(reached))
                error.WriteLine(line);
            return;
        }

        if (failedNew is not null)
        {
            try { manager.DeleteServer(failedNew.Id); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidOperationException) { /* the list was written already; the message below still stands */ }
        }

        if (failedUpdateListed is not null)
        {
            /* UpdateServer swapped the copy in and saved the list before it wrote the login, so the listed server goes back, and the login with it. */
            try { manager.UpdateServerSettings(failedUpdateListed); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidOperationException) { error.WriteLine("The listed entry for this server could not be put back and may still hold the changes of this call."); }
            if (undo.RestoreCredential(reached - 1) is { } credentialProblem)
                error.WriteLine(credentialProblem);
        }

        var names = string.Join(", ", saved.Select(row => $"{row.DisplayName} ({row.Host})"));
        if (everyEntrySaved)
        {
            /* #9640: every entry saved and only the host record write failed, so there is no failed entry to speak of. */
            error.WriteLine($"Every entry stays saved: {names}. The host record could not be written, so the Add Server window asks about their settings the next time. Remove one with remove_server if it is not wanted.");
            return;
        }

        error.WriteLine(saved.Count == 0
            ? "No entry before this one was saved."
            : $"The {saved.Count} entr{(saved.Count == 1 ? "y" : "ies")} before this one stay saved: "
              + string.Join(", ", saved.Select(row => $"{row.DisplayName} ({row.Host})")) + ". Remove one with remove_server if it is not wanted.");
    }

    /// <summary>
    /// The settings a listed entry holds that this Windows account's host record does not confirm, which the Add Server window would ask
    /// about: a Query Store replica, a utility database, a certificate trusted without a check, encryption that is Optional (or weaker
    /// than the confirmed one), and a kept managed identity client id (<paramref name="keepsManagedIdentityClientId"/>).
    /// All count as unconfirmed when the record is not for this host. Empty when <paramref name="change"/> is null. #9582: a run that
    /// gives the encryption mode or certificate trust replaces and confirms it, so <paramref name="replacesEncryption"/> and
    /// <paramref name="replacesCertificate"/> leave that setting out.
    /// </summary>
    internal static List<string> UnconfirmedSettings(
        ServerConnection server, ServerHostChange? change, bool keepsManagedIdentityClientId,
        bool replacesEncryption = false, bool replacesCertificate = false, bool replacesReplica = false)
    {
        var names = new List<string>();
        if (change is null)
            return names;

        /* A record for another host (the entry was renamed, or its Id is shared) confirms nothing about this one. */
        var neverConfirmed = change.HostChanged;
        bool Asked(string setting) => change.Settings.Any(s => s.Name == setting);

        if (!replacesReplica && (change.ReplicaChanged || (neverConfirmed && !string.IsNullOrWhiteSpace(server.QueryStoreReplica))))
            names.Add("a Query Store replica");
        if (!string.IsNullOrWhiteSpace(server.UtilityDatabase) && (neverConfirmed || Asked(ServerHostBindings.UtilityDatabaseSetting)))
            names.Add("a utility database");
        if (!replacesCertificate && server.TrustServerCertificate && (neverConfirmed || Asked(ServerHostBindings.CertificateSetting)))
            names.Add("TrustServerCertificate");
        if (!replacesEncryption && (neverConfirmed ? ServerHostBindings.EncryptRank(server.EncryptMode) == 0 : Asked(ServerHostBindings.EncryptionSetting)))
            names.Add("encryption that is Optional or weaker than the confirmed one");
        if (keepsManagedIdentityClientId && !string.IsNullOrWhiteSpace(server.ManagedIdentityClientId)
            && (neverConfirmed || Asked(ServerHostBindings.ManagedIdentityClientIdSetting)))
            names.Add("a managed identity client id");
        return names;
    }

    /// <summary>
    /// What the run holds before it writes: the server list file and the host record file as bytes (absent is remembered as absent)
    /// and each listed server's saved credential. <see cref="Restore"/> puts them back.
    /// </summary>
    private sealed class WriteUndo
    {
        private readonly CredentialService _credentials;
        private readonly (string Description, string Path, byte[]? Bytes)[] _files;
        private readonly List<(int Index, ServerConnection Server, CredentialReadOutcome Outcome, (string Username, string Password)? Credential)> _saved = [];

        private WriteUndo(CredentialService credentials, (string Description, string Path, byte[]? Bytes)[] files)
        {
            _credentials = credentials;
            _files = files;
        }

        internal static WriteUndo Take(ServerManager manager, string hostRecordPath, List<ServerConnection> servers)
        {
            static byte[]? Bytes(string path) => File.Exists(path) ? File.ReadAllBytes(path) : null;
            var undo = new WriteUndo(manager.CredentialService, [
                ("the server list", manager.ConfigFilePath, Bytes(manager.ConfigFilePath)),
                ("the host confirmation", hostRecordPath, Bytes(hostRecordPath))]);
            for (var i = 0; i < servers.Count; i++)
            {
                if (!ServerCredentialIds.IsUsable(servers[i].Id))
                    continue;
                var outcome = manager.CredentialService.TryReadCredential(servers[i].Id, out var credential, out _);
                undo._saved.Add((i, servers[i], outcome, credential));
            }

            return undo;
        }

        /// <summary>Puts back the saved login of the server at <paramref name="index"/> in the list the undo was taken over. Null when it went back (or there was none to keep), else the problem line.</summary>
        internal string? RestoreCredential(int index)
        {
            foreach (var (_, server, outcome, credential) in _saved.Where(saved => saved.Index == index))
            {
                var name = ManagerLabel(server);
                try
                {
                    var restored = outcome switch
                    {
                        CredentialReadOutcome.Found => _credentials.SaveCredential(server.Id, credential!.Value.Username, credential.Value.Password),
                        CredentialReadOutcome.NotFound => _credentials.TryDeleteCredential(server.Id).Succeeded,
                        _ => false
                    };
                    if (!restored)
                        return $"the saved credential for {name} could not be put back and may hold the password of this run.";
                }
                catch (Exception ex) when (ex is ArgumentException or InvalidOperationException or IOException)
                {
                    return $"the saved credential for {name} could not be put back and may hold the password of this run.";
                }
            }

            return null;
        }

        /// <summary>Puts the files back and the credentials of the first <paramref name="reached"/> servers; returns the lines to print.</summary>
        internal List<string> Restore(int reached)
        {
            var problems = new List<string>();
            foreach (var (description, path, bytes) in _files)
            {
                try
                {
                    if (bytes is null)
                    {
                        if (File.Exists(path))
                            File.Delete(path);
                    }
                    else
                    {
                        File.WriteAllBytes(path, bytes);
                    }
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    problems.Add($"{description} ({path}) could not be put back and may still hold the changes of this run.");
                }
            }

            foreach (var index in _saved.Where(saved => saved.Index < reached).Select(saved => saved.Index).ToList())
            {
                if (RestoreCredential(index) is { } problem)
                    problems.Add(problem);
            }

            return
            [
                problems.Count == 0
                    ? "The server list, the host confirmation and the saved credentials were put back as they were before this run."
                    : "This run could not put everything back: " + string.Join(" ", problems)
            ];
        }
    }

    /// <summary>The storage name reads a blank database as none, so the same-server check does too.</summary>
    /// <summary>A copy of a listed server through the same JSON the list file holds, plus the connection state the app shows that the file does not.</summary>
    private static ServerConnection CopyOf(ServerConnection listed)
    {
        var copy = JsonSerializer.Deserialize<ServerConnection>(JsonSerializer.Serialize(listed))!;
        copy.IsOnline = listed.IsOnline;
        copy.HasCollectorErrors = listed.HasCollectorErrors;
        copy.UnreachableReason = listed.UnreachableReason;
        copy.HostChangeNotice = listed.HostChangeNotice;
        return copy;
    }

    private static string BlankToEmpty(string? value) => string.IsNullOrWhiteSpace(value) ? "" : value;

    private static string ManagerLabel(ServerConnection server) => ServerManager.NameForMessage(server);

    /// <summary>The process run: joins the parent's console, then <see cref="RunAsync"/> over the real machine.</summary>
    internal static int RunProcess(string[] args)
    {
        if (!ParentConsole.TryOpen(out var output, out var error) || output is null)
        {
            return ExitRefused;
        }

        var input = ParentConsole.OpenInput(out var redirected);
        var passwordInput = ParentConsole.OpenInputBytes();
        var hostFolder = Path.Combine(
            System.Environment.GetFolderPath(System.Environment.SpecialFolder.LocalApplicationData), DataRootMigration.DataRootName, "config");
        var env = new Machine(
            /* Made only once an entry has passed the rules that need no list: creating it creates servers.json, and the shared folder. */
            () => new ServerManager(
                App.ResolveSharedConfigDirectory(hostFolder),
                hostBindingsPath: Path.Combine(hostFolder, ServerHostBindings.FileName)),
            () => OtherLiteRunning(),
            (server, username, password) => ServerEntryRules.TestConnectionAsync(server, username, password, CancellationToken.None),
            WindowsIdentity.GetCurrent().Name,
            hostFolder);
        return RunAsync(args, input, redirected, output, error, env, passwordInput).GetAwaiter().GetResult();
    }

    /// <summary>True when another Lite process exists in any session and for any user: the shared servers.json is theirs to rewrite too.</summary>
    private static bool OtherLiteRunning()
    {
        var self = System.Environment.ProcessId;
        foreach (var process in Process.GetProcessesByName("PerformanceMonitorLite"))
        {
            using (process)
            {
                if (process.Id != self)
                    return true;
            }
        }

        return false;
    }
}
