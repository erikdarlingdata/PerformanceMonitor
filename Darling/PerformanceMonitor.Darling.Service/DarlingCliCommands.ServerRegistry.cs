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
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingCliCommands
{
    /// <summary>The non-secret fields <c>--add-server</c> takes as flags (#6476) so one server needs no JSON file.
    /// There is NO password flag: an argument shows in the process list and shell history. A login that has a password is asked for it, hidden.</summary>
    public sealed record AddServerFlags(
        string? Host = null, string? DisplayName = null, string? Auth = null, string? Username = null,
        string? Engine = null, string? Database = null, int? Port = null, bool? TrustServerCertificate = null,
        string? EncryptMode = null, bool? ReadOnlyIntent = null, bool? MultiSubnetFailover = null)
    {
        /// <summary>True when any flag was given, so the verb builds the one entry itself instead of reading JSON from stdin.</summary>
        public bool Any => Host is not null || DisplayName is not null || Auth is not null || Username is not null
            || Engine is not null || Database is not null || Port is not null || TrustServerCertificate is not null
            || EncryptMode is not null || ReadOnlyIntent is not null || MultiSubnetFailover is not null;
    }

    /// <summary>The <c>--auth</c> word <c>--add-server</c> hands on: "integrated" (the word <c>--grant-script</c> takes) is Windows authentication,
    /// so it becomes "windows". Any other word goes on as typed, for the shared server rules to judge.</summary>
    internal static string AddServerAuthWord(string value) =>
        value.Trim().Equals("integrated", StringComparison.OrdinalIgnoreCase) ? "windows" : value;

    /// <summary>Parses the arguments after <c>--add-server</c> (#6476): at most one bare config path or <c>--config &lt;path&gt;</c>,
    /// the server flags as <c>--flag value</c> or <c>--flag=value</c> (#9750, #9893), and the switches <c>--trust-server-certificate</c>,
    /// <c>--read-only-intent</c> and <c>--multi-subnet-failover</c>, each alone for true or with true or false as Lite's add reads them.
    /// A password flag is refused with the reason, and any other '-' argument is refused rather than taken as a path. Pure.</summary>
    public static bool TryParseAddServerArgs(string[] rest, out string? configPath, out AddServerFlags flags, out string? errorMessage)
    {
        configPath = null;
        errorMessage = null;
        string? host = null, displayName = null, auth = null, username = null, engine = null, database = null;
        int? port = null;
        string? encryptMode = null;
        bool? trustCertificate = null, readOnlyIntent = null, multiSubnetFailover = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (!arg.StartsWith('-'))
            {
                if (configPath is not null)
                {
                    errorMessage = $"Unexpected argument '{arg}': --add-server takes one config path.";
                    break;
                }

                configPath = arg;
                continue;
            }

            string name = arg;
            string? value = null;
            var equals = arg.IndexOf('=');
            if (equals > 0)
            {
                name = arg[..equals];
                value = arg[(equals + 1)..];
            }

            if (name.Equals("--password", StringComparison.OrdinalIgnoreCase) || name.Equals("--pwd", StringComparison.OrdinalIgnoreCase))
            {
                errorMessage = "There is no password flag: an argument shows in the process list and in shell history. "
                    + "Leave it out and you are asked for the password with nothing echoed, or pipe a JSON array on stdin.";
                break;
            }

            if (name.Equals("--trust-server-certificate", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--read-only-intent", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--multi-subnet-failover", StringComparison.OrdinalIgnoreCase))
            {
                /* #9893: a switch alone means true, as Lite's add reads it. The next argument is its value only when it is true or false,
                   so "--trust-server-certificate --auth sql" and "--trust-server-certificate sql01" are never swallowed. */
                if (value is null && i + 1 < rest.Length && TrueOrFalseWord(rest[i + 1]) is not null)
                {
                    value = rest[++i];
                }

                var switchValue = value is null ? true : TrueOrFalseWord(value);
                if (switchValue is null)
                {
                    errorMessage = $"{name} takes true or false, or no value for true.";
                    break;
                }

                switch (name.ToLowerInvariant())
                {
                    case "--trust-server-certificate": trustCertificate = switchValue; break;
                    case "--read-only-intent": readOnlyIntent = switchValue; break;
                    default: multiSubnetFailover = switchValue; break;
                }

                continue;
            }

            if (name.Equals("--config", StringComparison.OrdinalIgnoreCase) || name.Equals("--host", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--name", StringComparison.OrdinalIgnoreCase) || name.Equals("--auth", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--username", StringComparison.OrdinalIgnoreCase) || name.Equals("--login", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--engine", StringComparison.OrdinalIgnoreCase) || name.Equals("--database", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--port", StringComparison.OrdinalIgnoreCase) || name.Equals("--encrypt-mode", StringComparison.OrdinalIgnoreCase))
            {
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
                    case "--config": configPath = value; break;
                    case "--host": host = value; break;
                    case "--name": displayName = value; break;
                    case "--auth": auth = AddServerAuthWord(value); break;
                    case "--username":
                    case "--login": username = value; break;
                    case "--engine": engine = value; break;
                    case "--port":
                        /* #9750: the JSON form's range (1 to 65535), refused here with a plain message instead of failing inside the add core.
                           Invariant culture and integer styles only, so "5432.0", "5,432" and " 5432x" are refused, not guessed at. */
                        if (!int.TryParse(value.Trim(), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var parsedPort)
                            || parsedPort is < 1 or > 65535)
                        {
                            errorMessage = "--port needs a whole number from 1 to 65535.";
                        }
                        else
                        {
                            port = parsedPort;
                        }

                        break;
                    case "--encrypt-mode":
                        /* #9893: the word the add core's encrypt_mode reads, in any letter case, refused here with the word that failed. */
                        encryptMode = EncryptModeWord(value);
                        if (encryptMode is null)
                        {
                            errorMessage = $"--encrypt-mode '{value.Trim()}' is not supported. Use optional, mandatory or strict.";
                        }

                        break;
                    default: database = value; break;
                }

                if (errorMessage is not null)
                {
                    break;
                }

                continue;
            }

            errorMessage = $"Unknown option '{name}'. --add-server takes --host, --name, --auth, --username (--login), --engine, --database, --port, --encrypt-mode, --trust-server-certificate, --read-only-intent, --multi-subnet-failover and --config.";
            break;
        }

        flags = new AddServerFlags(host, displayName, auth, username, engine, database, port, trustCertificate, encryptMode, readOnlyIntent, multiSubnetFailover);
        return errorMessage is null;
    }

    /// <summary>The <c>encrypt_mode</c> word the add core reads ("Optional", "Mandatory" or "Strict") for a word given in any letter case, or null for any other word.</summary>
    private static string? EncryptModeWord(string? text) => text?.Trim().ToUpperInvariant() switch
    {
        "OPTIONAL" => "Optional",
        "MANDATORY" => "Mandatory",
        "STRICT" => "Strict",
        _ => null
    };

    private static bool? TrueOrFalseWord(string? text) =>
        string.Equals(text?.Trim(), "true", StringComparison.OrdinalIgnoreCase) ? true
        : string.Equals(text?.Trim(), "false", StringComparison.OrdinalIgnoreCase) ? false
        : null;

    /// <summary>Builds the one-entry JSON array the add core reads from the flags (#6476), asking <paramref name="readPassword"/> for the password of a login that has one.
    /// Returns the JSON or a printable problem. The password goes into the returned text and nowhere else.</summary>
    internal static (string? Json, string? Problem) BuildAddServerJson(AddServerFlags flags, Func<string, string?> readPassword)
    {
        var entry = new System.Text.Json.Nodes.JsonObject { ["host"] = flags.Host!.Trim() };
        if (!string.IsNullOrWhiteSpace(flags.DisplayName))
        {
            entry["display_name"] = flags.DisplayName.Trim();
        }

        if (!string.IsNullOrWhiteSpace(flags.Engine))
        {
            entry["engine"] = flags.Engine.Trim();
        }

        if (!string.IsNullOrWhiteSpace(flags.Database))
        {
            entry["database"] = flags.Database.Trim();
        }

        /* #9750: the entry's port is the JSON form's "port", so the add core range-checks it, refuses it on a SQL Server target
           (#6583) and stores it on a PostgreSQL one exactly as it does for the JSON form. */
        if (flags.Port is { } port)
        {
            entry["port"] = port;
        }

        /* #9893: the JSON form's trust_server_certificate, so the add core reads it exactly as it does there. Left out when the flag was not
           given, which is the entry's own fail-closed default (false). */
        if (flags.TrustServerCertificate is { } trustCertificate)
        {
            entry["trust_server_certificate"] = trustCertificate;
        }

        /* #9893: the JSON form's encrypt_mode, read_only_intent and multi_subnet_failover, left out when not given so the entry keeps
           its own defaults (Mandatory, false, false). */
        if (flags.EncryptMode is not null)
        {
            entry["encrypt_mode"] = flags.EncryptMode;
        }

        if (flags.ReadOnlyIntent is { } readOnlyIntent)
        {
            entry["read_only_intent"] = readOnlyIntent;
        }

        if (flags.MultiSubnetFailover is { } multiSubnetFailover)
        {
            entry["multi_subnet_failover"] = multiSubnetFailover;
        }

        var auth = flags.Auth?.Trim();
        if (!string.IsNullOrEmpty(auth))
        {
            entry["auth"] = auth;
        }

        if (!string.IsNullOrWhiteSpace(flags.Username))
        {
            entry["username"] = flags.Username.Trim();
        }

        var hasPassword = string.Equals(auth, "sql", StringComparison.OrdinalIgnoreCase)
            || string.Equals(auth, "serviceprincipal", StringComparison.OrdinalIgnoreCase);
        if (hasPassword)
        {
            if (string.IsNullOrWhiteSpace(flags.Username))
            {
                return (null, $"--username is required with --auth {auth}.");
            }

            var password = readPassword($"Password for {flags.Username.Trim()}: ");
            if (string.IsNullOrEmpty(password))
            {
                return (null, "No password was entered, so no server was added.");
            }

            /* #9753: a password typed or piped into the flag form is a password, as it is for --set-login-password, so an env: or file:
               reference is refused with that verb's sentence. The JSON form takes a reference as a documented feature. */
            if (DarlingSecretSource.IsReference(password))
            {
                return (null, LoginPasswordIsReferenceText);
            }

            entry["password"] = password;
        }

        return (new System.Text.Json.Nodes.JsonArray(entry).ToJsonString(), null);
    }

    /// <summary>Reads a password at a keyboard without echo (#6476). The prompt goes to <paramref name="output"/>, never the typed text.
    /// A pipe or file is never read here: <see cref="ReadLoginPassword"/> reads one with its strict byte reader and calls this only when stdin is a terminal (#9753).</summary>
    internal static string? ReadPasswordFromConsole(string prompt, TextWriter output)
    {
        output.Write(prompt);
        output.Flush();
        var typed = new System.Text.StringBuilder();
        while (true)
        {
            var key = Console.ReadKey(intercept: true);
            if (key.Key == ConsoleKey.Enter)
            {
                break;
            }

            if (key.Key == ConsoleKey.Backspace)
            {
                if (typed.Length > 0)
                {
                    typed.Length--;
                }

                continue;
            }

            if (!char.IsControl(key.KeyChar))
            {
                typed.Append(key.KeyChar);
            }
        }

        output.WriteLine();
        return typed.ToString();
    }

    /// <summary>What <c>--add-server</c> prints when stdin carries nothing. It goes to STDOUT because a prompt or error on STDERR is invisible in the ISE
    /// and some integrated terminals (#2097), so a verb writing only there reads as hung.</summary>
    public static string AddServerUsageText() => AddServerUsageText(OperatingSystem.IsWindows(), OperatorVerbForm.EntryPointHere());

    /// <summary>The same text for a host and an entry point the caller names (#9751). Windows shows the PowerShell and cmd.exe pipes, and any other host shows one shell pipe that names its own entry point.</summary>
    public static string AddServerUsageText(bool isWindows, string entryPoint) =>
        "Nothing arrived on stdin, so no server was added." + Environment.NewLine +
        Environment.NewLine +
        "--add-server (or --add-servers) reads a JSON ARRAY of servers from stdin — the same shape the" + Environment.NewLine +
        "add_servers MCP tool takes." + Environment.NewLine +
        "The password is read from stdin rather than the command line on purpose: an argument is visible in the" + Environment.NewLine +
        "process list and in shell history." + Environment.NewLine +
        Environment.NewLine +
        (isWindows
            ? "  PowerShell:  Get-Content servers.json | .\\" + OperatorVerbForm.WindowsEntryPoint + " --add-server" + Environment.NewLine +
              "  cmd:         type servers.json | " + OperatorVerbForm.WindowsEntryPoint + " --add-server" + Environment.NewLine
            : "  cat servers.json | " + entryPoint + " --add-server" + Environment.NewLine) +
        Environment.NewLine +
        "For ONE server, no JSON is needed; give the non-secret fields as flags and a SQL login is asked for its password with nothing echoed:" + Environment.NewLine +
        "  " + entryPoint + " --add-server --host sql01 --auth windows      (integrated means the same)" + Environment.NewLine +
        "  " + entryPoint + " --add-server --host sql01 --auth sql --username darling_monitor [--name <display name>] [--database <db>] [--engine postgres] [--port <1-65535>] [--encrypt-mode optional|mandatory|strict] [--trust-server-certificate] [--read-only-intent] [--multi-subnet-failover]" + Environment.NewLine +
        "--port is for a PostgreSQL server on a port other than 5432. A SQL Server target takes its port in the host as host,port." + Environment.NewLine +
        "--trust-server-certificate accepts any certificate the SQL Server presents (a self-signed one included). The connection is still encrypted." + Environment.NewLine +
        "--encrypt-mode is optional, mandatory (the default) or strict. --read-only-intent connects to a readable availability group secondary. --multi-subnet-failover is for an availability group listener across subnets. Each switch alone means true, or takes true or false." + Environment.NewLine +
        "There is no password flag. A Windows-authentication server is tested by the running service, as the account it runs under." + Environment.NewLine +
        Environment.NewLine +
        "servers.json, SQL Server and PostgreSQL:" + Environment.NewLine +
        "  [" + Environment.NewLine +
        "    {\"host\":\"sql01\",\"auth\":\"Windows\"}," + Environment.NewLine +
        "    {\"host\":\"aurora.cluster-abc.us-east-1.rds.amazonaws.com\",\"engine\":\"postgres\"," + Environment.NewLine +
        "     \"auth\":\"SQL\",\"username\":\"darling_monitor\",\"password\":\"...\"}" + Environment.NewLine +
        "  ]";

    /// <summary>Renders the <c>add_servers</c> result JSON as operator lines plus an exit code. PURE, like <see cref="FormatProbeLine"/>.
    /// Exit 0 needs something landed and nothing failed or collided. Pure duplicates exit 0 (re-running a file is idempotent),
    /// a collided server (#4789) exits 1 even beside servers that landed, and nothing landing exits 1.</summary>
    internal static (IReadOnlyList<string> Lines, int ExitCode) FormatAddServerOutcome(string resultJson)
    {
        var lines = new List<string>();
        try
        {
            using var document = JsonDocument.Parse(resultJson);
            var root = document.RootElement;

            /* The whole-payload rejection shape — {status, message} with no per-server results. */
            if (!root.TryGetProperty("results", out var results) || results.ValueKind != JsonValueKind.Array)
            {
                var status = root.TryGetProperty("status", out var s) ? s.GetString() : "error";
                var message = root.TryGetProperty("message", out var m) ? m.GetString() : resultJson;
                lines.Add($"  [{status?.ToUpperInvariant()}] {message}");
                return (lines, 1);
            }

            foreach (var result in results.EnumerateArray())
            {
                var server = result.TryGetProperty("server", out var sv) ? sv.GetString() : null;
                var status = (result.TryGetProperty("status", out var st) ? st.GetString() : null) ?? string.Empty;
                var detail = result.TryGetProperty("detail", out var dt) ? dt.GetString() : null;
                var tag = status switch
                {
                    "added" => "ADDED",
                    "duplicate" => "SKIP",
                    "collides" => "COLLIDES",
                    "not_saved" => "NOT SAVED",
                    "connection_failed" => "FAIL",
                    "invalid" => "INVALID",
                    _ => status.ToUpperInvariant(),
                };
                lines.Add(string.IsNullOrWhiteSpace(detail)
                    ? $"  [{tag}] {server ?? "(unnamed)"}"
                    : $"  [{tag}] {server ?? "(unnamed)"}: {detail}");

                /* #9780: a key the add does not read is dropped, so the entry's line is followed by one line naming each, with the key it
                   does read that the operator most likely meant. Names only; the answer carries no value. */
                if (result.TryGetProperty("ignored_keys", out var ignored) && ignored.ValueKind == JsonValueKind.Array && ignored.GetArrayLength() > 0)
                {
                    var names = ignored.EnumerateArray().Select(k => (
                        Key: k.TryGetProperty("key", out var key) ? key.GetString() ?? string.Empty : string.Empty,
                        DidYouMean: k.TryGetProperty("did_you_mean", out var hint) && hint.ValueKind == JsonValueKind.String ? hint.GetString() : null));
                    lines.Add($"    Not read, so not applied: {AddServerEntryKeys.Describe(names)}");
                }
            }

            /* #12001: a skipped server is not compared with what the entry carries, so a password typed for it was never checked or saved.
               The line says so and names the verbs that change a server or a login's password. The exit code is unchanged. */
            if (results.EnumerateArray().Any(r => r.TryGetProperty("status", out var duplicateStatus) && duplicateStatus.GetString() == "duplicate"))
            {
                lines.Add("    A skipped server was left as it is: nothing was changed and the password given for it was not checked. "
                    + "Use --edit-server to change a monitored server, or --set-login-password to change the password of a login it uses.");
            }

            var added = root.TryGetProperty("added", out var a) ? a.GetInt32() : 0;
            var skipped = root.TryGetProperty("skipped", out var k) ? k.GetInt32() : 0;
            var collided = root.TryGetProperty("collided", out var c) ? c.GetInt32() : 0;
            var failed = root.TryGetProperty("failed", out var f) ? f.GetInt32() : 0;

            /* Collided is its own number (#4789): the four counters sum to the servers requested, and a collided
               server was NOT added — it needs a different identity, not a retry — so folding it into another
               number, or leaving it out, would make the totals line read as a cleaner run than it was. */
            lines.Add(string.Empty);
            lines.Add(string.Format(
                CultureInfo.InvariantCulture,
                "{0} added, {1} already registered, {2} collided, {3} failed.",
                added,
                skipped,
                collided,
                failed));

            if (added > 0)
            {
                /* The registry write bumps config_version through trg_bump_monitored_servers, which the worker
                   polls every sweep — so say the restart is unnecessary rather than leaving them to wonder. */
                lines.Add("The running service picks these up on its next config poll; no restart is needed.");
            }

            return (lines, failed > 0 || collided > 0 || (added == 0 && skipped == 0) ? 1 : 0);
        }
        catch (JsonException)
        {
            /* Not every failure arrives as JSON. Until #3653 Q11, AddServersAsync's catch-all returned
               McpHelpers.FormatError as PLAIN TEXT ("Error during add_servers: ..."), so a genuine store failure
               that happened AFTER the request parsed — a dropped connection mid-batch, a constraint violation —
               landed here. FormatError is now the {status:"error", message} envelope, which the whole-payload
               branch above renders as "[ERROR] Error during add_servers: ..." with the same exit code; this arm
               keeps the plain-text case honest for any non-JSON text that still reaches it. That text IS the
               message the operator needs; wrapping it in "could not parse" buries the one line that explains the
               failure, precisely when the verb is being used as a deployment gate. Only something that looked
               like JSON and was not gets the parse wrapper. */
            var text = resultJson?.Trim() ?? string.Empty;
            lines.Add(text.StartsWith('{') || text.StartsWith('[')
                ? $"  Could not parse the result: {text}"
                : $"  {text}");
            return (lines, 1);
        }
    }

    /// <summary><see cref="BuildAddServerJson"/> with the password read as <c>--set-login-password</c> reads it (#9753): the hidden prompt at a terminal
    /// (<paramref name="inputRedirected"/> false), else the strict byte reader <see cref="ReadLoginPassword"/>, which refuses each bad input with its own sentence
    /// and saves the UTF-8 characters sent. A refusal is the problem, with no JSON. <paramref name="readPassword"/> replaces the reader when given.</summary>
    internal static (string? Json, string? Problem) BuildAddServerJsonFromStdin(
        AddServerFlags flags, Stream stdin, TextWriter output, bool inputRedirected, Func<string, string?>? readPassword = null)
    {
        string? refusal = null;
        var (json, problem) = BuildAddServerJson(
            flags, readPassword ?? (label => ReadLoginPassword(label, stdin, output, inputRedirected, out refusal)));
        return refusal is null ? (json, problem) : (null, refusal);
    }

    /// <summary><c>--add-server</c> (#2256): registers monitored server(s) from a JSON array on stdin through the same core as the MCP <c>add_servers</c> tool
    /// (<see cref="DarlingMcpServerAdminTools.AddServersFromHostCommandLineAsync"/>), sharing validation, dedupe, probe, encryption and identity.
    /// A headless host needs it: <c>server_id</c> is a hash an operator cannot produce by hand, darling.json edits are ignored after the first seed, and the web surface excludes the write tools.</summary>
    public static async Task<int> AddServerAsync(
        string? configPath, TextReader input, TextWriter output, TextWriter error, CancellationToken cancellationToken,
        AddServerFlags? flags = null, Func<string, string?>? readPassword = null,
        DarlingServiceConnectionTest.IServiceConnectionTester? serviceTester = null, Stream? passwordInput = null)
    {
        /* #6476: flags name ONE server instead of a JSON array; stdin is then not read as JSON (a password it carries is read as a line). */
        var fromFlags = flags is { Any: true };
        var json = fromFlags || input is null ? null : await input.ReadToEndAsync(cancellationToken);
        if (!fromFlags && string.IsNullOrWhiteSpace(json))
        {
            output.WriteLine(AddServerUsageText());
            return 1;
        }

        if (fromFlags && string.IsNullOrWhiteSpace(flags!.Host))
        {
            error.WriteLine("--host is required when a server is given as flags: --add-server --host <host> [--name <name>] [--auth windows|integrated|sql|serviceprincipal|managedidentity] [--username <login>] [--engine postgres] [--port <1-65535>] [--encrypt-mode optional|mandatory|strict] [--trust-server-certificate] [--read-only-intent] [--multi-subnet-failover]");
            return 1;
        }

        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return 1;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        /* The managed store credential is DPAPI, so it can only be read on Windows. Bring-your-own needs no
           such guard, which is why this is scoped to the managed store rather than the whole verb — a Linux
           host pointed at its own Postgres can register servers. */
        if (postgres.Managed && !OperatingSystem.IsWindows())
        {
            error.WriteLine("A managed Postgres store keeps its credential in DPAPI, so --add-server needs Windows. "
                + "A bring-your-own store (postgres.connectionString) works on any platform.");
            return 1;
        }

        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            /* The missing-credential message is written where Windows is provable in the condition itself. The
               sibling verbs can write it unconditionally because they carry [SupportedOSPlatform("windows")] on the
               whole method; this one deliberately does not, and a bool is not something the platform analyzer can
               correlate with the OS guard above. */
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to register a server in.");
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — register monitored server(s) (--add-server)");
        output.WriteLine();

        if (fromFlags)
        {
            /* The password is asked for here, after the store is known usable, and only for a login that has one. It is read hidden and goes
               into the request text and nowhere else: never to the output, the error stream or a log. A pipe or a file is read as bytes
               from passwordInput (the process's stdin) with the strict reader --set-login-password uses (#9753). */
            var (built, problem) = BuildAddServerJsonFromStdin(flags!, passwordInput ?? Stream.Null, output, Console.IsInputRedirected, readPassword);
            if (problem is not null)
            {
                error.WriteLine(problem);
                return 1;
            }

            json = built;
        }

        /* #11725: a reference this command stores is the host administrator's own, so the rows it writes are approved on the list the
           service reads, after the write (below), for the server id, host and port each row holds. The list is written as the account the
           service is registered under, as every verb that writes the service's files is (#2371). */
        var storedReferences = SecretReferencesIn(json);
        if (storedReferences.Count > 0 && OperatingSystem.IsWindows())
        {
            HardenForRegisteredServiceAccount(DarlingFileSecurity.RegisteredServiceAccount);
        }

        /* #6476: this process runs as the person at the console. A Windows-authentication server is also tested by the running service,
           as the account it runs under, when the service can be asked; otherwise the test says whose identity it used. */
        var identityNotes = new List<(string Server, string[] Notes)>();
        await using var lazyTester = serviceTester is null && OperatingSystem.IsWindows()
            ? new DarlingServiceConnectionTest.LazyStoreServiceConnectionTester(connectionString)
            : null;
        var tester = serviceTester ?? lazyTester;
        var windowsHost = OperatingSystem.IsWindows();
        var consoleIdentity = DarlingServiceConnectionTest.ConsoleIdentity();

        async Task<ConnectionProbeResult> ProbeAsync(MonitoredServer server, CancellationToken token)
        {
            /* #11725: a password reference here is the one the person at this console typed, so the probe resolves it the way darling.json's
               own references resolve, before any row exists to approve. */
            server.EncryptedPasswordDeclaredByFile |= DarlingSecretSource.IsReference(server.EncryptedPassword);
            var (probe, notes) = await DarlingServiceConnectionTest.TestAsync(
                server, tester, DarlingMcpServerAdminTools.ProbeAsConsoleUserAsync, consoleIdentity, windowsHost, token);
            if (notes.Length > 0)
            {
                identityNotes.Add((server.DisplayName, notes));
            }

            return probe;
        }

        string resultJson;
        string? sealNotice = null;
        string? approvalFailure = null;
        try
        {
            await using var dataSource = PostgresTlsChainPolicy.CreateDataSource(
                DarlingStoreConnection.PinStoreSession(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            /* #5366: a literal password is sealed with the key the service keeps (DarlingCliSealKey: the key file read
               only, else the key the store publishes). Typed at the host's own command line, not a request: a password
               here may be an env:/file: reference, the way the configuration file's is
               (DarlingMcpServerAdminTools.AddServersFromHostCommandLineAsync). */
            var sealKey = await DarlingCliSealKey.ResolveAsync(config, DarlingConfig.ResolveConfigPath(configPath), dataSource, null, cancellationToken);
            var idsBefore = new HashSet<int>();
            if (storedReferences.Count > 0)
            {
                await using var snapshot = await dataSource.OpenConnectionAsync(cancellationToken);
                idsBefore = (await DarlingSecretReferenceAllowList.ReadRegistryAsync(snapshot, cancellationToken)).Select(r => r.ServerId).ToHashSet();
            }

            resultJson = await DarlingMcpServerAdminTools.AddServersFromHostCommandLineAsync(dataSource, json!, sealKey.Ring, ProbeAsync);
            if (storedReferences.Count > 0)
            {
                await using var after = await dataSource.OpenConnectionAsync(cancellationToken);
                var written = (await DarlingSecretReferenceAllowList.ReadRegistryAsync(after, cancellationToken)).Where(r => !idsBefore.Contains(r.ServerId)).ToList();
                approvalFailure = ApproveStoredReferencesOfNewRows(written, storedReferences, config, configPath);
            }

            if (sealKey.Ring is DarlingCliSealKey.PublishedKeyRing { SealedCount: > 0 } && sealKey.Notice is not null)
            {
                sealNotice = sealKey.Notice;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not reach the store: {ex.Message}");
            return 1;
        }

        var (lines, exitCode) = FormatAddServerOutcome(resultJson);
        foreach (var line in lines)
        {
            output.WriteLine(line);
        }

        foreach (var (server, notes) in identityNotes)
        {
            output.WriteLine();
            output.WriteLine($"  Connection test for {server}, which uses Windows authentication:");
            foreach (var note in notes)
            {
                output.WriteLine(note);
            }
        }

        if (sealNotice is not null)
        {
            output.WriteLine();
            output.WriteLine(sealNotice);
        }

        /* #11725: a row was written, and its reference is not on the list the service reads, so the service refuses it until the verb below
           approves it. The reference is never printed. */
        if (approvalFailure is not null)
        {
            output.WriteLine();
            output.WriteLine($"The server was added, but its stored reference was not approved for the service: {approvalFailure}");
            output.WriteLine($"Approve it on this host with: {OperatorVerbForm.InstalledCommandHere(DarlingSecretReferenceAllowList.ApproveVerb)} <the reference> --server {DarlingMcpServerAdminTools.ServerIdNamePrefix}<the server's id>");
            return 1;
        }

        return exitCode;
    }

    /* ───────────────────── --add / --rotate / --remove / --list -alert-source (#5654) ───────────────────── */

    /// <summary>Parses the alert source verbs' arguments strictly (as <see cref="TryParseCollectorToggleArgs"/>): one bare argument, the source name, for the three verbs that need one,
    /// none for <c>--list-alert-sources</c>. <c>--config &lt;path&gt;</c> takes a value and any other '-' argument is refused. Pure.</summary>
    /// <param name="verb">The verb as typed (for the messages).</param>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    /// <param name="takesName">Whether the verb takes a source name.</param>
    public static bool TryParseAlertSourceArgs(
        string verb, string[] rest, bool takesName, out string? sourceName, out string? configPath, out string? errorMessage)
    {
        sourceName = null;
        configPath = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb}{(takesName ? " <name>" : string.Empty)} --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (!takesName)
            {
                errorMessage = $"{verb} takes no name; got '{arg}'.";
                return false;
            }

            if (sourceName is not null)
            {
                errorMessage = $"{verb} takes ONE source name; got '{sourceName}' and '{arg}'.";
                return false;
            }

            sourceName = arg;
        }

        if (takesName && string.IsNullOrWhiteSpace(sourceName))
        {
            errorMessage = $"{verb} needs a source name.";
            return false;
        }

        if (takesName && !ExternalAlertSourceAdmin.IsValidName(sourceName))
        {
            errorMessage = $"'{sourceName}' is not a valid source name: use 2 to 31 characters, a lower-case letter first, then lower-case letters, digits or underscores.";
            return false;
        }

        return true;
    }

    /// <summary><c>--add-alert-source &lt;name&gt;</c>: see <see cref="ExternalAlertSourceAdmin.AddAsync"/>. Prints the connection string once.</summary>
    public static Task<int> AddAlertSourceAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        RunAlertSourceVerbAsync("--add-alert-source", rest, takesName: true, output, error, cancellationToken);

    /// <summary><c>--rotate-alert-source &lt;name&gt;</c>: see <see cref="ExternalAlertSourceAdmin.RotateAsync"/>. Prints the new connection string once.</summary>
    public static Task<int> RotateAlertSourceAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        RunAlertSourceVerbAsync("--rotate-alert-source", rest, takesName: true, output, error, cancellationToken);

    /// <summary><c>--remove-alert-source &lt;name&gt;</c>: see <see cref="ExternalAlertSourceAdmin.RemoveAsync"/>.</summary>
    public static Task<int> RemoveAlertSourceAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        RunAlertSourceVerbAsync("--remove-alert-source", rest, takesName: true, output, error, cancellationToken);

    /// <summary><c>--list-alert-sources</c>: see <see cref="ExternalAlertSourceAdmin.ListAsync"/>.</summary>
    public static Task<int> ListAlertSourcesAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        RunAlertSourceVerbAsync("--list-alert-sources", rest, takesName: false, output, error, cancellationToken);

    /// <summary>The one body behind the four alert source verbs: parse, open the store as its owner (the connection <see cref="ToggleCollectorAsync"/> opens, so a refusal reads the same),
    /// run the verb on one connection and print the outcome. Exit codes are <see cref="CollectorToggleExitCode"/>'s: 1 for a usage, configuration or name problem,
    /// 2 when the store cannot be reached or refuses the change.</summary>
    private static async Task<int> RunAlertSourceVerbAsync(
        string verb, string[] rest, bool takesName, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        if (!TryParseAlertSourceArgs(verb, rest, takesName, out var sourceName, out var configPath, out var parseError))
        {
            error.WriteLine(parseError);
            output.WriteLine($"Usage: {verb}{(takesName ? " <name>" : string.Empty)} [--config <path to darling.json>]");
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* The config already loaded once inside TryCreateCollectorStoreDataSource; read again here for the network block,
           which the add and rotate text describe (whether a source on another machine is admitted). */
        PostgresConfig? postgres = null;
        try
        {
            postgres = DarlingConfig.Load(configPath).Postgres;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            postgres = null;
        }

        await using var dataSource = created;
        try
        {
            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            return await RunAlertSourceVerbAsync(verb, connection, sourceName, dataSource.ConnectionString, output, error, cancellationToken, postgres);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not change the alert sources in the store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }
    }

    /// <summary>The verb on an open owner connection, so a live test drives exactly what the command line does.</summary>
    internal static async Task<int> RunAlertSourceVerbAsync(
        string verb, NpgsqlConnection connection, string? sourceName, string storeConnectionString,
        TextWriter output, TextWriter error, CancellationToken cancellationToken, PostgresConfig? postgres = null,
        Func<NpgsqlConnection, CancellationToken, Task<IReadOnlyList<string>>>? readGroupExtras = null)
    {
        if (IsListAlertSourcesVerb(verb))
        {
            return PrintAlertSourceList(await ExternalAlertSourceAdmin.ListAsync(connection, cancellationToken), output, error);
        }

        var change = await ChangeAlertSourceAsync(verb, connection, sourceName!, cancellationToken, postgres, readGroupExtras);
        return PrintAlertSourceResult(verb, change.Result, sourceName!, storeConnectionString, output, error, postgres, change.GroupExtras, change.LineDropFailure);
    }

    /// <summary>What an add, rotate or remove did, with the two follow-up facts the text about it needs: the roles besides the source logins that
    /// the group admits, and why the live pg_hba line could not be dropped (null when it was or there was none).</summary>
    internal sealed record AlertSourceChange(ExternalAlertSourceAdmin.Result Result, IReadOnlyList<string>? GroupExtras, string? LineDropFailure);

    /// <summary>The change behind <c>--add-alert-source</c>, <c>--rotate-alert-source</c> and <c>--remove-alert-source</c> (#5654), apart from the printing,
    /// so the MCP tools of the same names (#9641) run the same steps and print through <see cref="PrintAlertSourceResult"/>.
    /// The verb is one of the three that change a source.</summary>
    internal static async Task<AlertSourceChange> ChangeAlertSourceAsync(
        string verb, NpgsqlConnection connection, string sourceName, CancellationToken cancellationToken, PostgresConfig? postgres = null,
        Func<NpgsqlConnection, CancellationToken, Task<IReadOnlyList<string>>>? readGroupExtras = null)
    {
        var result = IsAddAlertSourceVerb(verb) ? await ExternalAlertSourceAdmin.AddAsync(connection, sourceName, cancellationToken)
            : IsRotateAlertSourceVerb(verb) ? await ExternalAlertSourceAdmin.RotateAsync(connection, sourceName, cancellationToken)
            : await ExternalAlertSourceAdmin.RemoveAsync(connection, sourceName, cancellationToken);

        /* The roles besides the source logins that a +darling_alert_sources pg_hba line would admit (#5654): what the
           provisioning step could not revoke, read after it ran. The add and rotate text name each one. The verb has
           committed by now, so a failure here is reported after the result (and its one-time password), never in its place. */
        /* #9641: this step and the line drop below run on CancellationToken.None, because the change is already committed and a cancel here must not lose the new password. */
        IReadOnlyList<string>? groupExtras = null;
        if (!IsRemoveAlertSourceVerb(verb)
            && result.Outcome is ExternalAlertSourceAdmin.Outcome.Done or ExternalAlertSourceAdmin.Outcome.NeedsDbaSql)
        {
            try
            {
                groupExtras = await (readGroupExtras ?? DarlingManagedRoles.ReadAlertSourceGroupExtrasAsync)(connection, CancellationToken.None);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var group = DarlingManagedRoles.AlertSourceGroupRoleName;
                var failure = $"The change above is committed, but the read of which other roles are members of {group} failed ({ex.Message}), "
                    + $"so none is named above. Before a +{group} pg_hba line admits the group, list them as the store owner with:"
                    + Environment.NewLine + DarlingManagedRoles.AlertSourceGroupExtrasSql(PgSchemaGenerator.ConfigSchema, registryExists: true).Trim();
                result = result with { FollowUpFailure = result.FollowUpFailure is null ? failure : result.FollowUpFailure + Environment.NewLine + failure };
            }
        }

        /* On the managed store the alert sources line written at the last service start is taken out of pg_hba.conf now,
           and the server reloads it, rather than staying live until the next start. */
        string? lineDropFailure = null;
        if (postgres is { Managed: true } && groupExtras is { Count: > 0 })
        {
            lineDropFailure = await DarlingManagedPostgres.DropAlertSourcePgHbaLineAsync(
                DarlingManagedPostgres.ResolveDataDirectory(postgres), connection, CancellationToken.None);
        }

        return new AlertSourceChange(result, groupExtras, lineDropFailure);
    }

    /// <summary>Prints what an add, rotate or remove did, and returns the exit code. The only place a password is written, and only inside the connection string.</summary>
    internal static int PrintAlertSourceResult(
        string verb, ExternalAlertSourceAdmin.Result result, string sourceName, string storeConnectionString, TextWriter output, TextWriter error,
        PostgresConfig? postgres = null, IReadOnlyList<string>? groupExtras = null, string? lineDropFailure = null)
    {
        switch (result.Outcome)
        {
            case ExternalAlertSourceAdmin.Outcome.InvalidName:
                error.WriteLine($"'{sourceName}' is not a valid source name: use 2 to 31 characters, a lower-case letter first, then lower-case letters, digits or underscores.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.NoTables:
                error.WriteLine("This store has no external alert tables yet. Start the Darling service once so it upgrades the store, then run this again.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.AlreadyRegistered:
                error.WriteLine($"A source named '{sourceName}' already exists. Use --rotate-alert-source {sourceName} for a new password, or --remove-alert-source {sourceName} first.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.LoginExists:
                error.WriteLine($"A database login named '{result.RoleName}' already exists and is not a registered source, so it was left alone. Pick another name, or drop that login first.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.NotRegistered:
                error.WriteLine($"No source named '{sourceName}'. --list-alert-sources shows the sources there are.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.LoginNotManaged:
                error.WriteLine($"The login '{result.RoleName}' is missing or was not made by --add-alert-source, so its password was not changed.");
                return CollectorToggleExitCode.UsageOrConfig;
        }

        output.WriteLine();
        if (IsRemoveAlertSourceVerb(verb))
        {
            output.WriteLine($"Source '{sourceName}' removed. It can no longer send alerts.");
            output.WriteLine(result.LoginDropped
                ? $"  Login '{result.RoleName}' dropped."
                : $"  Login '{result.RoleName}' was not dropped: it is missing, or it was not made by --add-alert-source, or the statements below drop it.");
            output.WriteLine($"  Removed with it: {CountText.Plural(result.RemovedRows, "queued alert row")}, {result.RemovedUndelivered} of them not yet delivered. Alerts it already sent stay in the alert history.");
            if (result.ClosedAlerts > 0)
            {
                output.WriteLine($"  Closed {CountText.Plural(result.ClosedAlerts, "firing alert")} in the alert history. The Darling service sends the resolutions.");
            }

            WriteEndedSessions(result, output);
        }
        else
        {
            var pending = result.Outcome == ExternalAlertSourceAdmin.Outcome.NeedsDbaSql;
            output.WriteLine(IsRotateAlertSourceVerb(verb)
                ? pending
                    ? $"Source '{sourceName}': a new password was generated, and nothing is changed yet. It takes effect, and the old password stops working, only after a database administrator runs the statements below."
                    : $"Source '{sourceName}': new password set. The old password no longer works for a new connection."
                : pending
                    ? $"Source '{sourceName}' is registered, and its login '{result.RoleName}' does not exist yet. A database administrator creates it with the statements below; until then the connection string does not work."
                    : $"Source '{sourceName}' created (login '{result.RoleName}').");
            WriteEndedSessions(result, output);
            output.WriteLine();
            output.WriteLine("Connection string (shown ONCE; Darling keeps no copy, so save it now. If it is lost, --rotate-alert-source makes a new one):");
            output.WriteLine();
            output.WriteLine("  " + ExternalAlertSourceAdmin.BuildSourceConnectionString(storeConnectionString, result.RoleName, result.Password!));
            output.WriteLine();

            /* #5654: a source on another machine always gets a string that verifies the server (SSL Mode=VerifyFull with a root
               certificate), never the local string with only the host changed. */
            var remote = BuildRemoteAlertSourceConnectionString(postgres, result.RoleName, result.Password!);
            output.WriteLine("The string above is for a source on this machine. A source on another machine uses this one (also shown ONCE):");
            output.WriteLine();
            if (remote is null)
            {
                output.WriteLine("  " + ExternalAlertSourceAdmin.BuildRemoteSourceConnectionString(storeConnectionString, result.RoleName, result.Password!));
                output.WriteLine();
                output.WriteLine("It verifies the store's certificate (SSL Mode=VerifyFull). Replace the Root Certificate placeholder with the path, on the source");
                output.WriteLine("machine, of the CA certificate that signed the store server's certificate. Host must be a name or address the store is reached at");
                output.WriteLine("and that the server certificate carries.");
            }
            else
            {
                output.WriteLine("  " + remote.ConnectionString);
                output.WriteLine();
                output.WriteLine($"It verifies the store's certificate (SSL Mode=VerifyFull). Copy {remote.CertificatePath} to the source machine and point");
                output.WriteLine("\"Root Certificate\" at the copy. Host must be a name or address the certificate carries.");
                if (!remote.SourcesListed)
                {
                    output.WriteLine("It works once \"sources\" is listed in the store's network roles (postgres.network.role); until then the store admits no alert source from the network.");
                }
            }

            foreach (var line in BuildAlertSourceNetworkNote(postgres, groupExtras, lineDropFailure))
            {
                output.WriteLine(line);
            }

            output.WriteLine("The source sends an alert with:  SELECT config.submit_external_alert('fire', 'key', 'warning', 'title', 'detail', 'server name', 1);");
        }

        if (result.Outcome == ExternalAlertSourceAdmin.Outcome.NeedsDbaSql)
        {
            output.WriteLine();
            output.WriteLine(result.DbaReason is null
                ? "This store's owner cannot make, change or drop logins (it lacks CREATEROLE)."
                : $"The login step was not completed as this store's owner: {result.DbaReason}");
            output.WriteLine(IsRotateAlertSourceVerb(verb)
                ? "Nothing is applied yet. Have a database administrator run:"
                : "The registry is updated and nothing of the login is applied yet. Have a database administrator run:");
            output.WriteLine();
            output.WriteLine(result.DbaSql);
        }

        if (result.ServerLogSettingsOn is not null)
        {
            /* #5654: the same warning step 0 of tools/provision-roles.sql gives when it may not turn the server log off. */
            output.WriteLine();
            output.WriteLine($"The server log records this store owner's statements ({result.ServerLogSettingsOn}), and this owner may not turn that off for its");
            output.WriteLine("transaction, so the statement that set the login's password verifier was written to the server log.");
        }

        output.WriteLine();

        /* #5654: a step after the commit that did not complete. The change and the password above stand; this says which step
           and what to run, and the exit code stays success because the change itself is in effect. */
        if (result.FollowUpFailure is not null)
        {
            error.WriteLine(result.FollowUpFailure);
        }

        return CollectorToggleExitCode.Success;
    }

    /// <summary>The sessions line of rotate and remove (#5654): how many open sessions of the login were ended, or the statement a database administrator runs when the owner may not end them.</summary>
    private static void WriteEndedSessions(ExternalAlertSourceAdmin.Result result, TextWriter output)
    {
        if (result.SessionsEnded is { } ended)
        {
            output.WriteLine($"  Ended {CountText.Plural(ended, "open session")} of login '{result.RoleName}'.");
        }
        else if (result.EndSessionsSqlForDba is { } sql)
        {
            output.WriteLine($"  This store's owner may not end the open sessions of login '{result.RoleName}', so any it holds stay connected. Have a database administrator run:");
            output.WriteLine("  " + sql);
        }
    }

    /// <summary>A source's connection string for another machine, the certificate file it names, and whether the store's network roles list <c>sources</c> now.</summary>
    internal sealed record RemoteAlertSourceString(string ConnectionString, string CertificatePath, bool SourcesListed);

    /// <summary>The connection string for a source on another machine (#5654), built as the remote viewer's is
    /// (<see cref="BuildViewerConnectionString"/>: the host <see cref="ResolveViewerHost"/> picks, SSL Mode=VerifyFull, the store's own certificate as root) with the source's login and password.
    /// Built for a managed store whether or not <c>postgres.network.role</c> lists <c>sources</c> yet (<see cref="RemoteAlertSourceString.SourcesListed"/>).
    /// Null for a store Darling does not manage, which gets <see cref="ExternalAlertSourceAdmin.BuildRemoteSourceConnectionString"/>. Pure: nothing is written.</summary>
    internal static RemoteAlertSourceString? BuildRemoteAlertSourceConnectionString(PostgresConfig? postgres, string roleName, string password)
    {
        if (postgres is null || !postgres.Managed)
        {
            return null;
        }

        var roles = DarlingNetwork.NormalizeNetworkRoles(postgres.Network?.Role);
        var sourcesListed = roles is not null && roles.Contains(DarlingManagedPostgres.AlertSourcesNetworkToken, StringComparer.Ordinal);
        var certificatePath = ManagedStoreCertificatePath(DarlingManagedPostgres.ResolveDataDirectory(postgres));
        return new RemoteAlertSourceString(
            BuildViewerConnectionString(ResolveViewerHost(postgres.Network?.Listen), postgres.Port, roleName, password, certificatePath),
            certificatePath,
            sourcesListed);
    }

    /// <summary>The add and rotate text's note on a source on another machine (#5654): whether the store admits alert source logins from the network, and if not the change that does. Pure.
    /// Managed store: the <c>sources</c> token in <c>postgres.network.role</c> writes <c>hostssl darling +darling_alert_sources &lt;allowFrom&gt; scram-sha-256</c> into the managed pg_hba block,
    /// and the suggested value keeps every role admitted today. A bring-your-own store's own pg_hba.conf decides, so the note names the line to add.
    /// <paramref name="groupExtras"/> are other roles in the group at any depth (<see cref="DarlingManagedRoles.ReadAlertSourceGroupExtrasAsync"/>), which a <c>+</c> line admits too: each is named,
    /// with a <c>reject</c> line for a bring-your-own store. On the managed store the verb has dropped the alert source line (<see cref="DarlingManagedPostgres.DropAlertSourcePgHbaLineAsync"/>),
    /// or when <paramref name="lineDropFailure"/> is set the note says the line stays live until the service restarts.</summary>
    internal static IReadOnlyList<string> BuildAlertSourceNetworkNote(PostgresConfig? postgres, IReadOnlyList<string>? groupExtras = null, string? lineDropFailure = null)
    {
        var lines = BuildAlertSourceNetworkNoteCore(postgres);
        if (groupExtras is not { Count: > 0 })
        {
            return lines;
        }

        var group = DarlingManagedRoles.AlertSourceGroupRoleName;
        var named = string.Join(", ", groupExtras.Select(role => $"'{role}'"));
        var all = new List<string>(lines)
        {
            $"These roles are members of {group} too, directly or through a source login, and could not be removed (PostgreSQL 16 makes a role that is not a superuser a member of each role it creates): {named}.",
        };
        if (postgres is { Managed: true })
        {
            all.Add(lineDropFailure is null
                ? $"The managed pg_hba block now holds no +{group} line (the verb took it out and reloaded pg_hba.conf if it was there), so no source connects from another machine. A superuser revokes the membership; each service start checks again and writes the line back only when no such role remains."
                : $"The +{group} line could not be taken out of the live pg_hba rules here ({lineDropFailure}). The line written at the last service start stays live, and admits these roles from the allowed range, until the service restarts: restart it now, or have a superuser revoke the membership.");
        }
        else
        {
            all.Add($"A +{group} line admits them too. Put these lines ABOVE it, so they cannot connect from that range:");
            all.AddRange(groupExtras.Select(role => $"  hostssl <database> {QuotePgHbaRole(role)} <range> reject"));
        }

        return all;
    }

    private static string QuotePgHbaRole(string role) => DarlingManagedPostgres.QuotePgHbaName(role);

    private static IReadOnlyList<string> BuildAlertSourceNetworkNoteCore(PostgresConfig? postgres)
    {
        const string token = "sources";
        if (postgres is null)
        {
            return new[] { $"A source on another machine is admitted only when postgres.network.role lists \"{token}\" (see the README's \"Alert sources on another machine\")." };
        }

        if (!postgres.Managed)
        {
            return new[]
            {
                $"This store is your own PostgreSQL, so its pg_hba.conf decides who connects from another machine. This line admits, from one range over TLS, each role that is a member of {DarlingManagedRoles.AlertSourceGroupRoleName} directly or through another role; Darling keeps those members to the registered alert source logins and names any other it cannot remove:",
                $"  hostssl <database> +{DarlingManagedRoles.AlertSourceGroupRoleName} <range> scram-sha-256",
            };
        }

        var network = postgres.Network;
        var roles = DarlingNetwork.NormalizeNetworkRoles(network?.Role);
        var exposed = DarlingNetwork.IsExposedListenAddress(network?.Listen);

        if (roles is not null && roles.Contains(token, StringComparer.Ordinal) && exposed)
        {
            return new[]
            {
                $"postgres.network.role lists \"{token}\", so a source on another machine connects with TLS from {network!.AllowFrom} (postgres.network.allowFrom), to {network.Listen}.",
            };
        }

        var lines = new List<string>();
        if (roles is null)
        {
            lines.Add($"postgres.network.role '{network?.Role}' is not valid, so the store admits no connection from the network.");
            lines.Add($"To admit alert sources from another machine, set \"role\": \"viewer,{token}\" in postgres.network.");
        }
        else if (!roles.Contains(token, StringComparer.Ordinal))
        {
            var suggested = string.Join(",", roles.Append(token));
            lines.Add($"postgres.network.role does not list \"{token}\", so the store admits no alert source login from another machine.");
            lines.Add($"To admit them, set \"role\": \"{suggested}\" in postgres.network (it keeps the roles admitted now).");
        }
        else
        {
            lines.Add($"postgres.network.role lists \"{token}\", but postgres.network.listen is not a network address, so the store is reachable only from this machine.");
        }

        if (!exposed)
        {
            lines.Add("postgres.network.listen and allowFrom must also be set: the store listens on that address and admits only that range.");
        }

        lines.Add("A service restart applies the change. The source then connects with TLS from the postgres.network.allowFrom range.");
        return lines;
    }

    /// <summary>Prints the source table. No secret is in it.</summary>
    internal static int PrintAlertSourceList(IReadOnlyList<ExternalAlertSourceAdmin.SourceRow>? rows, TextWriter output, TextWriter error)
    {
        if (rows is null)
        {
            error.WriteLine("This store has no external alert tables yet. Start the Darling service once so it upgrades the store, then run this again.");
            return CollectorToggleExitCode.UsageOrConfig;
        }

        output.WriteLine();
        if (rows.Count == 0)
        {
            output.WriteLine("No alert sources. --add-alert-source <name> makes one.");
            output.WriteLine();
            return CollectorToggleExitCode.Success;
        }

        var nameWidth = Math.Max("SOURCE".Length, rows.Max(r => r.Name.Length));
        output.WriteLine($"{"SOURCE".PadRight(nameWidth)}  {"STATE",-8}  {"CREATED (UTC)",-16}  {"LAST ALERT SENT (UTC)",-21}  UNDELIVERED");
        foreach (var row in rows)
        {
            output.WriteLine(
                $"{row.Name.PadRight(nameWidth)}  {(row.Enabled ? "enabled" : "disabled"),-8}  "
                + $"{row.CreatedAt.UtcDateTime.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture),-16}  "
                + $"{(row.LastSubmit is { } last ? last.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) : "never"),-21}  {row.Undelivered}");
        }

        output.WriteLine();
        output.WriteLine("The last alert sent and the undelivered count come from the queue rows the store still keeps.");
        output.WriteLine();
        return CollectorToggleExitCode.Success;
    }
}
