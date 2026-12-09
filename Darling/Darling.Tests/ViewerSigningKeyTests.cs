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
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5998 part 3, the viewer's key block without a store: what a key is sealed under (the service opens it), what the block says,
/// and which saves it refuses. The key text comes from <see cref="WebhookSigning.NewKey"/> and is never in a state's text.
/// </summary>
public sealed class ViewerSigningKeyTests
{
    private const string Url = "https://receiver.test/hook-not-real";
    private static readonly DateTime Now = new(2026, 10, 16, 12, 0, 0, DateTimeKind.Utc);

    private static string SealedUrl(PasswordPrivateKey key, string row, string proxy = "") =>
        DarlingPasswordKey.FromPrivateKey(key).Seal(Url, PasswordBinding.ForWebhook("generic", row, proxy, null));

    [Fact]
    public void AGeneratedKey_IsSealedUnderTheBindingTheServiceOpensIt_ForTheSettingsRowAndForARoute()
    {
        using var private_ = PasswordPrivateKey.Generate();
        var ring = DarlingPasswordKey.FromPrivateKey(private_);
        var sealer = new ViewerPasswordSealer(private_.PublicKey);

        var settingsUrl = SealedUrl(private_, PasswordBinding.WebhookSettingsRow);
        var (settingsKey, settingsSealed) = ViewerWebhookSigningKeys.MakeKey(
            PasswordBinding.WebhookSettingsRow, new ViewerSigningKeyState("", "", null, settingsUrl, ""), sealer);
        var routeUrl = SealedUrl(private_, PasswordBinding.WebhookRouteRow(7));
        var (routeKey, routeSealed) = ViewerWebhookSigningKeys.MakeKey(
            PasswordBinding.WebhookRouteRow(7), new ViewerSigningKeyState("", "", null, routeUrl, ""), sealer);

        var webhooks = new WebhooksConfig { GenericUrl = settingsUrl, GenericSigning = new WebhookSigningKeys(settingsSealed, "", null) };
        var route = new NotificationRoute(7, "High CPU", "", "", routeUrl, "", "", true)
        {
            GenericSigning = new WebhookSigningKeys(routeSealed, "", null),
        };
        var opened = DarlingWebhookSecrets.Open(webhooks, new[] { route }, ring);

        Assert.Empty(opened.Failures);
        Assert.Equal(settingsKey, opened.Webhooks.GenericSigning!.Key);
        Assert.Equal(routeKey, Assert.Single(opened.Routes).GenericSigning!.Key);
        Assert.StartsWith(WebhookSigning.KeyPrefix, settingsKey, StringComparison.Ordinal);
        Assert.True(ViewerWebhookSealing.IsSaved(settingsSealed));
        Assert.DoesNotContain(settingsKey, settingsSealed, StringComparison.Ordinal);
    }

    [Fact]
    public void AKeyCannotBeMade_ForAUrlThatIsNotSavedAndSealed()
    {
        using var private_ = PasswordPrivateKey.Generate();
        var sealer = new ViewerPasswordSealer(private_.PublicKey);

        var refused = Assert.Throws<ViewerPasswordRefusedException>(
            () => ViewerWebhookSigningKeys.MakeKey(PasswordBinding.WebhookSettingsRow, new ViewerSigningKeyState("", "", null, "", ""), sealer));
        Assert.Equal(ViewerWebhookSigningKeys.SaveUrlFirstText, refused.Message);
        Assert.Throws<ViewerPasswordRefusedException>(
            () => ViewerWebhookSigningKeys.MakeKey(PasswordBinding.WebhookSettingsRow, new ViewerSigningKeyState("", "", null, Url, ""), sealer));
    }

    [Fact]
    public void TheBlockReadsSaved_WhenAKeyIsSealed_AndSaysWhenTheOldKeyStops_AndCarriesNoKeyText()
    {
        using var private_ = PasswordPrivateKey.Generate();
        var sealer = new ViewerPasswordSealer(private_.PublicKey);
        var state = new ViewerSigningKeyState("", "", null, SealedUrl(private_, PasswordBinding.WebhookSettingsRow), "");
        Assert.Equal(ViewerWebhookSigningKeys.NoKeyText, ViewerWebhookSigningKeys.StatusText(state, Now));
        Assert.Equal("Generate key", ViewerWebhookSigningKeys.ActionText(state));

        var (plain, sealedKey) = ViewerWebhookSigningKeys.MakeKey(PasswordBinding.WebhookSettingsRow, state, sealer);
        var (oldPlain, oldSealed) = ViewerWebhookSigningKeys.MakeKey(PasswordBinding.WebhookSettingsRow, state, sealer);
        var saved = state with { Key = sealedKey };
        Assert.StartsWith("Saved.", ViewerWebhookSigningKeys.StatusText(saved, Now), StringComparison.Ordinal);
        Assert.Equal("Rotate key", ViewerWebhookSigningKeys.ActionText(saved));

        var until = Now.AddDays(WebhookSigning.RotationOverlapDays);
        var rotating = saved with { PreviousKey = oldSealed, PreviousUntilUtc = until };
        var rotatingText = ViewerWebhookSigningKeys.StatusText(rotating, Now);
        Assert.Contains("2026-10-23 12:00 UTC", rotatingText, StringComparison.Ordinal);
        Assert.DoesNotContain("also sent", ViewerWebhookSigningKeys.StatusText(rotating, until.AddSeconds(1)), StringComparison.Ordinal);

        foreach (var text in new[] { rotatingText, rotating.ToString(), ViewerWebhookSigningKeys.StatusText(saved, Now) })
        {
            Assert.DoesNotContain(plain, text, StringComparison.Ordinal);
            Assert.DoesNotContain(oldPlain, text, StringComparison.Ordinal);
            Assert.DoesNotContain(sealedKey, text, StringComparison.Ordinal);
            Assert.DoesNotContain(oldSealed, text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ASaveThatChangesTheUrlTextOrTheProxy_IsRefusedWhileAKeyIsStored_AndOtherwiseAllowed()
    {
        var withKey = new ViewerSigningKeyState("seal:v1:a", "", null, "seal:v1:url", "http://proxy.test:8080");
        Assert.Null(ViewerWebhookSigningKeys.SaveRefusal(withKey, "seal:v1:url", "http://proxy.test:8080", checkProxy: true));
        Assert.Equal(ViewerWebhookSigningKeys.RemoveKeyFirstText, ViewerWebhookSigningKeys.SaveRefusal(withKey, "seal:v1:other", "http://proxy.test:8080", true));
        Assert.Equal(ViewerWebhookSigningKeys.RemoveKeyFirstText, ViewerWebhookSigningKeys.SaveRefusal(withKey, "", "http://proxy.test:8080", true));
        Assert.Equal(ViewerWebhookSigningKeys.RemoveKeyFirstText, ViewerWebhookSigningKeys.SaveRefusal(withKey, "seal:v1:url", "", true));

        var noKey = withKey with { Key = "" };
        Assert.Null(ViewerWebhookSigningKeys.SaveRefusal(noKey, "seal:v1:other", "", true));
        Assert.Null(ViewerWebhookSigningKeys.SaveRefusal(null, "seal:v1:other", "", true));

        Assert.Null(ViewerWebhookSigningKeys.RouteKeyRefusal(Array.Empty<int>(), "a", "b"));
        Assert.Null(ViewerWebhookSigningKeys.RouteKeyRefusal(new[] { 4 }, "a", "a"));
        Assert.Contains("4, 9", ViewerWebhookSigningKeys.RouteKeyRefusal(new[] { 9, 4 }, "a", "b")!, StringComparison.Ordinal);
    }
}

//// <summary>
/// #5998 part 3, the web status answer: <c>GET /api/webhook-signing</c> carries whether a key is set (it opened), whether a stored key
/// would not open, whether a rotation is in its window and when it ends, and never a key, sealed or opened. One clock: the same
/// instant is published and asked.
/// </summary>
public sealed class WebhookSigningStatusTests
{
    private static readonly DateTime Now = new(2026, 10, 16, 12, 0, 0, DateTimeKind.Utc);
    private static readonly PasswordPrivateKey RingKey = NewRingKey();
    private const string SettingsUrl = "https://settings.test/hook-not-real";
    private const string RouteUrl = "https://route.test/hook-not-real";

    private static PasswordPrivateKey NewRingKey()
    {
        using var rsa = System.Security.Cryptography.RSA.Create(DarlingPasswordKeyFile.KeyBits);
        return PasswordPrivateKey.FromPkcs8(rsa.ExportPkcs8PrivateKey());
    }

    private static string Seal(IPasswordKeyRing ring, string slot, string row, string value, string? storedUrl) =>
        ring.Seal(value, PasswordBinding.ForWebhook(slot, row, "", storedUrl));

    private static WebhookSigningKeys Keys(IPasswordKeyRing ring, string row, string storedUrl, string key, string? previous, DateTime? until) =>
        new(Seal(ring, PasswordBinding.SigningKeySlot, row, key, storedUrl),
            previous is null ? "" : Seal(ring, PasswordBinding.SigningKeySlot, row, previous, storedUrl), until);

    private static async Task<(int Status, JsonObject Body, string Raw)> GetAsync(CollectorRuntimeState state, DateTime now)
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions());
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        await using var app = builder.Build();
        DarlingWebEndpoints.MapWebhookSigningStatus(app, state, () => now);
        await app.StartAsync(TestContext.Current.CancellationToken);
        using var server = app.GetTestServer();
        var context = await server.SendAsync(request =>
        {
            request.Request.Method = "GET";
            request.Request.Path = "/api/webhook-signing";
            request.Request.Headers.Host = "localhost";
        });
        using var reader = new StreamReader(context.Response.Body, Encoding.UTF8);
        var raw = await reader.ReadToEndAsync(TestContext.Current.CancellationToken);
        return (context.Response.StatusCode, JsonNode.Parse(raw)!.AsObject(), raw);
    }

    [Fact]
    public async Task TheAnswer_CarriesPresenceAndDates_ForTheSettingsRowAndRoutesWithKeys_AndNeverTheKey()
    {
        var ring = DarlingPasswordKey.FromPrivateKey(RingKey);
        var until = Now.AddDays(3);
        var current = WebhookSigning.NewKey();
        var previous = WebhookSigning.NewKey();
        var routeKey = WebhookSigning.NewKey();
        var settingsUrl = Seal(ring, "generic", PasswordBinding.WebhookSettingsRow, SettingsUrl, null);
        var routeRow = PasswordBinding.WebhookRouteRow(4);
        var routeUrl = Seal(ring, "generic", routeRow, RouteUrl, null);
        var state = new CollectorRuntimeState();
        state.SigningStatus.Publish(
            new WebhooksConfig
            {
                GenericUrl = settingsUrl,
                GenericSigning = Keys(ring, PasswordBinding.WebhookSettingsRow, settingsUrl, current, previous, until),
            },
            new[]
            {
                new NotificationRoute(4, "Deadlocks Detected", "", "", routeUrl, "", "", true) { GenericSigning = Keys(ring, routeRow, routeUrl, routeKey, null, null) },
                new NotificationRoute(5, "High CPU", "", "", "u", "", "", true),
            },
            Now, ring);

        var (status, body, raw) = await GetAsync(state, Now);

        Assert.Equal(200, status);
        Assert.Equal("ok", (string?)body["status"]);
        var settings = body["settings"]!.AsObject();
        Assert.True((bool)settings["key_set"]!);
        Assert.False((bool)settings["open_failed"]!);
        Assert.True((bool)settings["rotating"]!);
        Assert.Equal(until, DateTime.Parse((string)settings["rotation_ends_utc"]!, null, System.Globalization.DateTimeStyles.RoundtripKind).ToUniversalTime());
        Assert.Equal(until - WebhookSigning.RotationOverlap, DateTime.Parse((string)settings["last_rotated_utc"]!, null, System.Globalization.DateTimeStyles.RoundtripKind).ToUniversalTime());
        var route = Assert.Single(body["routes"]!.AsArray())!.AsObject();
        Assert.Equal(4, (int)route["route_id"]!);
        Assert.True((bool)route["key_set"]!);
        Assert.False((bool)route["open_failed"]!);
        Assert.False((bool)route["rotating"]!);
        Assert.Null(route["rotation_ends_utc"]);

        foreach (var secret in new[] { current, previous, routeKey })
        {
            Assert.DoesNotContain(secret[WebhookSigning.KeyPrefix.Length..], raw, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("seal:v1", raw, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AKeyThatWillNotOpen_IsNotShownAsSet_AndTheAnswerSaysOpenFailed()
    {
        /* The key was sealed for another ring, as after a lost password key: the channel is off, so the page must not say it is signed. */
        var other = DarlingPasswordKey.FromPrivateKey(NewRingKey());
        var ring = DarlingPasswordKey.FromPrivateKey(RingKey);
        var key = WebhookSigning.NewKey();
        var settingsUrl = Seal(ring, "generic", PasswordBinding.WebhookSettingsRow, SettingsUrl, null);
        var routeRow = PasswordBinding.WebhookRouteRow(6);
        var routeUrl = Seal(ring, "generic", routeRow, RouteUrl, null);
        var state = new CollectorRuntimeState();
        state.SigningStatus.Publish(
            new WebhooksConfig { GenericUrl = settingsUrl, GenericSigning = Keys(other, PasswordBinding.WebhookSettingsRow, settingsUrl, key, null, null) },
            new[] { new NotificationRoute(6, "CPU", "", "", routeUrl, "", "", true) { GenericSigning = Keys(other, routeRow, routeUrl, key, null, null) } },
            Now, ring);

        var (_, body, raw) = await GetAsync(state, Now);

        var settings = body["settings"]!.AsObject();
        Assert.False((bool)settings["key_set"]!);
        Assert.True((bool)settings["open_failed"]!);
        var route = Assert.Single(body["routes"]!.AsArray())!.AsObject();
        Assert.Equal(6, (int)route["route_id"]!);
        Assert.False((bool)route["key_set"]!);
        Assert.True((bool)route["open_failed"]!);
        Assert.DoesNotContain(key[WebhookSigning.KeyPrefix.Length..], raw, StringComparison.Ordinal);
        Assert.DoesNotContain("seal:v1", raw, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AfterTheWindow_NoRotationIsShown_AndAnUnpublishedBoardSaysSo()
    {
        var ring = DarlingPasswordKey.FromPrivateKey(RingKey);
        var until = Now.AddDays(1);
        var settingsUrl = Seal(ring, "generic", PasswordBinding.WebhookSettingsRow, SettingsUrl, null);
        var state = new CollectorRuntimeState();
        var unpublished = await GetAsync(state, Now);
        Assert.Equal("unavailable", (string?)unpublished.Body["status"]);

        state.SigningStatus.Publish(
            new WebhooksConfig
            {
                GenericUrl = settingsUrl,
                GenericSigning = Keys(ring, PasswordBinding.WebhookSettingsRow, settingsUrl, WebhookSigning.NewKey(), WebhookSigning.NewKey(), until),
            },
            Array.Empty<NotificationRoute>(), Now, ring);
        var after = (await GetAsync(state, until.AddSeconds(1))).Body["settings"]!.AsObject();
        Assert.True((bool)after["key_set"]!);
        Assert.False((bool)after["rotating"]!);
        Assert.Null(after["rotation_ends_utc"]);

        state.SigningStatus.Publish(new WebhooksConfig(), Array.Empty<NotificationRoute>(), Now, ring);
        var none = (await GetAsync(state, Now)).Body["settings"]!.AsObject();
        Assert.False((bool)none["key_set"]!);
        Assert.False((bool)none["open_failed"]!);
        Assert.False((bool)none["rotating"]!);
        Assert.Null(none["last_rotated_utc"]);
    }
}
