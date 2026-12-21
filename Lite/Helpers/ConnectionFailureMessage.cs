/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Helpers;

/// <summary>
/// Composes the body of the "Connection Failed" dialog: the driver's own error, the stage of a Microsoft Entra MFA broker handshake that failed when
/// that is what happened, and where the log with the full exception chain lives (#3196).
/// The log directory is a parameter and not read from <c>App.DataDirectory</c>, so composition is testable without a WPF application object.
/// </summary>
public static class ConnectionFailureMessage
{
    /// <summary>
    /// Builds the detail block that follows "Could not connect to {server}.", including its leading blank line, or an empty string when there is nothing to say.
    /// </summary>
    /// <param name="driverError">The exception message from the connection attempt, or null.</param>
    /// <param name="brokerFailure">
    /// The broker stage from <see cref="EntraBrokerFailure.Classify"/>.
    /// <see cref="EntraBrokerFailureKind.None"/> adds nothing.
    /// </param>
    /// <param name="ambientFailure">
    /// Why the ambient Azure credential chain failed, from <see cref="EntraAmbientCredentialFailure.Classify"/>.
    /// <see cref="EntraAmbientCredentialFailureKind.None"/> adds nothing. Required, not defaulted, so a caller that forgets it fails to compile
    /// instead of showing the opaque chain error this argument translates.
    /// </param>
    /// <param name="logDirectory">
    /// The resolved directory holding the log files, or null/blank to omit the pointer. Omitted rather than guessed, since a wrong path reads as "there are no logs".
    /// </param>
    public static string Compose(
        string? driverError,
        EntraBrokerFailureKind brokerFailure,
        EntraAmbientCredentialFailureKind ambientFailure,
        string? logDirectory)
    {
        var body = new StringBuilder();

        if (!string.IsNullOrWhiteSpace(driverError))
        {
            body.Append("\n\nError: ").Append(driverError);
        }

        /* The explanation goes AFTER the driver's text, not instead of it. The driver's message
           carries the error codes a report needs to be actionable; this only says which side of the
           handshake they came from.

           Both classifiers are consulted, and both can contribute. They describe different modes'
           failures and normally at most one fires - but a broker refusal reaching a
           EntraDefaultCredential connection would mean the credential chain's own broker link had
           become live, which is the one thing that could take this mode's advantage away. Showing
           both rather than choosing between them is how that would be visible at all. */
        var explanation = EntraBrokerFailure.Explain(brokerFailure);
        if (explanation is not null)
        {
            body.Append("\n\n").Append(explanation);
        }

        var ambientExplanation = EntraAmbientCredentialFailure.Explain(ambientFailure);
        if (ambientExplanation is not null)
        {
            body.Append("\n\n").Append(ambientExplanation);
        }

        if (!string.IsNullOrWhiteSpace(logDirectory))
        {
            body.Append("\n\nThe full error, including any inner exceptions, is in the log at:\n")
                .Append(logDirectory);
        }

        return body.ToString();
    }
}
