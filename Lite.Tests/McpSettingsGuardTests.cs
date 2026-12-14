/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using PerformanceMonitorLite.Mcp;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #2431. <c>McpSettings.Load</c> ended in a bare <c>catch</c> whose fallback is MCP OFF, so the same
/// trailing comma #2425 fixed elsewhere also revoked an endpoint the user deliberately configured — and
/// said nothing, anywhere, about that endpoint specifically.
///
/// <para><b>Off is pinned on purpose, and so is the silence being gone.</b> Two of these tests assert the
/// endpoint stays disabled on an unreadable file. That is not the defect; it is the decision. These two
/// keys are consent and address for a TCP listener, an unreadable file supplies neither, and starting on
/// guesses opens a port nobody asked for at an address no client is aimed at. The defect is that nothing
/// distinguished that from a user who never wanted MCP, which is why every other test here is about the
/// <c>Problem</c> string existing and naming what went wrong.</para>
///
/// <para><b>Absent stays silent.</b> A first run has no settings.json, off is correct, and there is no
/// endpoint to have lost. If that case ever starts producing a Problem, the reporting becomes noise on
/// every clean install and gets ignored exactly when it matters.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class McpSettingsGuardTests
{
    private static string NewTempDir(string tag)
    {
        var dir = Path.Combine(Path.GetTempPath(), $"pmlite_mcp_{tag}_{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static void WriteSettings(string dir, string content) =>
        File.WriteAllText(Path.Combine(dir, "settings.json"), content);

    private static void InTempConfig(string tag, string? content, Action<McpSettings> check)
    {
        var dir = NewTempDir(tag);
        try
        {
            if (content is not null)
            {
                WriteSettings(dir, content);
            }

            check(McpSettings.Load(dir));
        }
        finally
        {
            Directory.Delete(dir, true);
        }
    }

    /// <summary>
    /// The legitimate first run: no file, no endpoint, nothing to say. The control that stops every other
    /// test here from being satisfied by a Load that simply complains about everything.
    /// </summary>
    [Fact]
    public void Load_IsSilentlyOff_WhenThereIsNoFile()
    {
        InTempConfig("absent", null, settings =>
        {
            Assert.False(settings.Enabled);
            Assert.Equal(McpSettings.DefaultPort, settings.Port);
            Assert.Null(settings.Problem);
            Assert.False(settings.DisabledByUnreadableSettings);
        });
    }

    /// <summary>
    /// The other control: an ordinary file still configures the endpoint, and still says nothing. Without
    /// this one, a Load that returned a Problem unconditionally would pass all the reporting tests.
    /// </summary>
    [Fact]
    public void Load_ReadsBothKeys_AndStaysSilent_ForAnOrdinaryFile()
    {
        InTempConfig("ordinary", @"{
  ""alerts_enabled"": true,
  ""mcp_enabled"": true,
  ""mcp_port"": 5199
}", settings =>
        {
            Assert.True(settings.Enabled);
            Assert.Equal(5199, settings.Port);
            Assert.Null(settings.Problem);
        });
    }

    /// <summary>
    /// The reported case. A hand-edited file with one trailing comma — the shape #2418's sample makes
    /// likelier, not rarer — used to return defaults and no signal at all.
    /// </summary>
    [Fact]
    public void Load_SaysWhyTheEndpointIsOff_WhenTheFileIsUnparseable()
    {
        InTempConfig("comma", @"{
  ""mcp_enabled"": true,
  ""mcp_port"": 5199,
}", settings =>
        {
            Assert.True(settings.DisabledByUnreadableSettings);
            Assert.NotNull(settings.Problem);
        });
    }

    /// <summary>
    /// The Problem has to be worth reading, not just non-null. "settings.json is broken" sends someone
    /// through a file they believe is correct; a line and a position is a minute's work, and it is the
    /// reason this reuses #2425's guard rather than growing a second read path with its own message.
    /// </summary>
    [Fact]
    public void Load_NamesTheLineAndPosition_SoTheCommaCanBeFound()
    {
        InTempConfig("position", @"{
  ""mcp_enabled"": true,
  ""mcp_port"": 5199,
}", settings =>
        {
            Assert.NotNull(settings.Problem);
            Assert.Contains("line", settings.Problem, StringComparison.Ordinal);
            Assert.Contains("position", settings.Problem, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// The JSON literal <c>null</c> parses, so it never reached the old catch as a parse failure — the
    /// first TryGetProperty threw on it instead, and landed in the same silent fallback. #2425 routes it to
    /// Unreadable because it is the shape that used to make a save replace the whole document.
    /// </summary>
    [Fact]
    public void Load_SaysWhyTheEndpointIsOff_WhenTheRootIsTheJsonLiteralNull()
    {
        InTempConfig("nullroot", "null", settings =>
        {
            Assert.False(settings.Enabled);
            Assert.True(settings.DisabledByUnreadableSettings);
        });
    }

    /// <summary>
    /// A quoted boolean is the other hand-edit that turns the endpoint off in silence, and the document
    /// parses fine, so the file guard alone does not catch it. The old code reached GetBoolean, threw, and
    /// fell into the same bare catch. Naming the key is the whole value: nothing else in Lite can tell
    /// someone that <c>mcp_enabled</c> in particular is the reason a connection is being refused.
    /// </summary>
    [Fact]
    public void Load_NamesTheKey_WhenMcpEnabledHoldsTheWrongKindOfValue()
    {
        InTempConfig("quotedbool", @"{ ""mcp_enabled"": ""true"" }", settings =>
        {
            Assert.False(settings.Enabled);
            Assert.True(settings.DisabledByUnreadableSettings);
            Assert.Contains("mcp_enabled", settings.Problem!, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// Same for the port, and the case matters more than it looks: the endpoint was explicitly enabled
    /// here, and the only thing wrong is the address. Starting anyway on the 5151 fallback would bind a
    /// port the operator's firewall rule (#2414) does not follow and no client is aimed at, so this stays
    /// off — loudly.
    /// </summary>
    [Fact]
    public void Load_StaysOffAndNamesTheKey_WhenMcpPortHoldsTheWrongKindOfValue()
    {
        InTempConfig("quotedport", @"{ ""mcp_enabled"": true, ""mcp_port"": ""5199"" }", settings =>
        {
            Assert.False(settings.Enabled);
            Assert.True(settings.DisabledByUnreadableSettings);
            Assert.Contains("mcp_port", settings.Problem!, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// The decision, pinned so a later "be helpful and start it anyway" cannot land quietly: a file that
    /// says the endpoint is enabled but cannot be read leaves it OFF. Consent that cannot be parsed is not
    /// consent, and this is the assertion that would go red if someone read the enabled flag out of a
    /// half-parsed document.
    /// </summary>
    [Fact]
    public void Load_FailsClosed_WhenAFileThatEnablesTheEndpointCannotBeParsed()
    {
        InTempConfig("failclosed", @"{
  ""mcp_enabled"": true,
  ""mcp_port"": 5199
  ""alerts_enabled"": true
}", settings =>
        {
            Assert.False(settings.Enabled);
            Assert.True(settings.DisabledByUnreadableSettings);
        });
    }
}

