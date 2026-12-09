/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5452: the four texts an operator reads on collection health when a server's AWS role cannot be used. Each says what
/// happened, names the role ARN, says what to change, and never carries the external ID.
/// </summary>
public sealed class AwsRoleMessageTextTests
{
    private const string Role = "arn:aws:iam::123456789012:role/darling-monitor";
    private const string Sentinel = "ext-7Hq2mZ9vLx";

    private static AwsRoleAssumeException Make(AwsRoleAssumeKind kind, string? externalId) => kind switch
    {
        AwsRoleAssumeKind.NotAllowed => AwsRoleAssumeException.ForNotAllowed(new AwsRoleKey(Role, externalId), "us-east-1"),
        AwsRoleAssumeKind.PartitionMismatch => AwsRoleAssumeException.ForPartitionMismatch(new AwsRoleKey(Role, externalId), "cn-north-1", "aws", "aws-cn"),
        AwsRoleAssumeKind.Denied => AwsRoleAssumeException.ForStsFailure(
            new AwsRoleKey(Role, externalId), "us-east-1", FakeSts.Error("AccessDenied", $"denied (ExternalId={externalId})")),
        AwsRoleAssumeKind.RegionDisabled => AwsRoleAssumeException.ForStsFailure(
            new AwsRoleKey(Role, externalId), "af-south-1", FakeSts.Error("RegionDisabledException", $"off (ExternalId={externalId})")),
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    /* What each message must tell the operator to change, as a phrase the text has to hold. */
    public static TheoryData<AwsRoleAssumeKind, string[]> Changes => new()
    {
        { AwsRoleAssumeKind.NotAllowed, ["allowedAwsRoles in darling.json", "restart the service", "clear the role"] },
        { AwsRoleAssumeKind.PartitionMismatch, ["partition", "Set a role from the target's partition", "clear the role", "host name"] },
        { AwsRoleAssumeKind.Denied, ["trust policy", "external ID", "sts:AssumeRole", "does not exist"] },
        { AwsRoleAssumeKind.RegionDisabled, ["Enable that region", "af-south-1", "set a role in a region that is enabled", "host name"] },
    };

    [Theory]
    [MemberData(nameof(Changes))]
    public void EachRoleMessage_SaysWhatHappened_NamesTheRole_AndSaysWhatToChange(AwsRoleAssumeKind kind, string[] phrases)
    {
        var message = Make(kind, Sentinel).Message;

        Assert.Contains(Role, message, StringComparison.Ordinal);
        Assert.Contains("Nothing was read this cycle", message, StringComparison.Ordinal);
        foreach (var phrase in phrases)
        {
            Assert.Contains(phrase, message, StringComparison.Ordinal);
        }

        Assert.DoesNotContain(Sentinel, message, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [MemberData(nameof(Changes))]
    public void EachRoleMessage_IsAnOrdinaryPlainSentence_NotARawSdkDump(AwsRoleAssumeKind kind, string[] phrases)
    {
        _ = phrases;
        var message = Make(kind, Sentinel).Message;

        Assert.DoesNotContain("Amazon.", message, StringComparison.Ordinal);
        Assert.DoesNotContain("Exception", message, StringComparison.Ordinal);
        Assert.False(message.Contains('\n', StringComparison.Ordinal), "one line, as the collection health column shows it");
    }

    [Fact]
    public void TheDeniedMessage_SaysWhetherAnExternalIdWasSent_AndNeverWhichOne()
    {
        var with = Make(AwsRoleAssumeKind.Denied, Sentinel).Message;
        var without = Make(AwsRoleAssumeKind.Denied, null).Message;

        Assert.Contains("(with the external ID set on this server)", with, StringComparison.Ordinal);
        Assert.Contains("(without an external ID)", without, StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, with, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ANoSourceIdentityMessage_NamesTheRoleAndWhatToChange_AndHoldsNoneOfTheSdksOwnText()
    {
        var raw = new InvalidOperationException(@"Profile corp-sso not found in C:\Users\svc\.aws\credentials; IMDS at 169.254.169.254 refused");

        var ex = AwsRoleAssumeException.ForNoSourceIdentity(new AwsRoleKey(Role, Sentinel), "us-east-1", raw);

        Assert.Contains(Role, ex.Message, StringComparison.Ordinal);
        Assert.Contains("Nothing was read this cycle", ex.Message, StringComparison.Ordinal);
        Assert.Contains("restart the service", ex.Message, StringComparison.Ordinal);
        Assert.Contains("SDK exception System.InvalidOperationException", ex.Message, StringComparison.Ordinal);
        foreach (var text in new[] { "corp-sso", @"C:\Users", ".aws", "169.254", "IMDS" })
        {
            Assert.DoesNotContain(text, ex.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(text, ex.ToString(), StringComparison.Ordinal);
        }

        Assert.Contains("corp-sso", ex.SourceDetail, StringComparison.Ordinal);
    }

    [Fact]
    public void ATransientMessage_NamesTheRole_AndHoldsNoneOfTheSdksOwnText()
    {
        var raw = FakeSts.Error("Throttling", @"Rate exceeded for C:\ProgramData\aws\config on host alpha-07");

        var ex = AwsRoleAssumeException.ForStsFailure(new AwsRoleKey(Role, Sentinel), "us-east-1", raw);

        Assert.Equal(AwsRoleAssumeKind.Transient, ex.Kind);
        Assert.Contains(Role, ex.Message, StringComparison.Ordinal);
        Assert.Contains("AWS error code Throttling", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ProgramData", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("alpha-07", ex.Message, StringComparison.Ordinal);
        Assert.Contains("alpha-07", ex.SourceDetail, StringComparison.Ordinal);
    }
}


