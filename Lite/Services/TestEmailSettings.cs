/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The SMTP values of one test email, copied from the Settings window's boxes (#13607). Every other channel is off.
/// Not a record: its generated ToString would print the password.
/// </summary>
internal sealed class TestEmailSettings(
    string server, int port, bool useSsl, string username, string? password, string fromAddress, string recipients) : IAlertSettings
{
    private readonly string? _password = password;

    public bool   SmtpEnabled     => true;
    public string SmtpServer      { get; } = server;
    public int    SmtpPort        { get; } = port;
    public bool   SmtpUseSsl      { get; } = useSsl;
    public string SmtpUsername    { get; } = username;
    public string SmtpFromAddress { get; } = fromAddress;
    public string SmtpRecipients  { get; } = recipients;
    public string? GetSmtpPassword() => _password;

    public int    EmailCooldownMinutes => 0;

    public bool   TeamsWebhookEnabled => false;
    public string TeamsWebhookUrl     => "";
    public string TeamsProxyAddress   => "";

    public bool   SlackWebhookEnabled => false;
    public string SlackWebhookUrl     => "";
    public string SlackProxyAddress   => "";

    public bool   GenericWebhookEnabled      => false;
    public string GenericWebhookUrl          => "";
    public string GenericWebhookHeadersJson  => "";
    public string GenericWebhookBodyTemplate => "";
    public string GenericWebhookProxyAddress => "";

    public bool   PagerDutyEnabled      => false;
    public string PagerDutyRoutingKey   => "";
    public bool   PagerDutyUseEuRegion  => false;
    public string PagerDutyProxyAddress => "";

    public double AnalysisNotifySeverity        => 0;
    public int    AnalysisNotifyCooldownMinutes => 0;
    public int    AnalysisPageCap               => 1;
    public string TriageBaseUrl                 => "";
}
