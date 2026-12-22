/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace PerformanceMonitorLite.Services;

/// <summary>The two values of a device-code sign-in that a user acts on. Not the driver's <c>DeviceCodeResult</c>, which
/// carries the SECRET <c>DeviceCode</c>. No expiry: the tenant's outlasts the driver's three-minute wait.</summary>
/// <param name="UserCode">The short code the user types into the browser.</param>
/// <param name="VerificationUrl">The page to type it into.</param>
public sealed record EntraDeviceCodeChallenge(string UserCode, string VerificationUrl);

/// <summary>How attribution degraded, or <see cref="None"/>. Returned, not just logged, so tests can assert it
/// (<see cref="AppLogger"/> is static with no sink). Not the same as <c>Claim</c>'s <c>unowned</c>.</summary>
internal enum EntraDeviceCodeDegradation
{
    /// <summary>
    /// Attribution did not degrade. Either the challenge took the waiting sign-in's slot, or it had
    /// nothing to take: no sign-in was waiting, or the one waiting already held its own code.
    /// </summary>
    None,

    /// <summary>No acquisition identity reached the callback, so the challenge shows unnamed: the driver refused Lite's
    /// provider at startup, or the execution context did not flow.</summary>
    NoAcquisitionIdentity,

    /// <summary>A challenge for another server arrived while a sign-in waited for its own code. It is shown separately,
    /// and the waiting caller loses its early return.</summary>
    SignInStillAwaitingItsOwnCode,
}

/// <summary>One in-flight device-code sign-in. The driver's callback, the code window and the connection attempt share
/// this identity, see <see cref="EntraDeviceCodeAuth.Begin"/>.</summary>
public sealed class EntraDeviceCodeAttempt : IDisposable
{
    private readonly CancellationTokenSource _cancellation = new();
    private EntraDeviceCodeChallenge? _challenge;
    private int _finished;

    /// <summary>Pass to <c>SqlConnection.OpenAsync</c>: cancelling frees the caller and the UI thread. It does NOT stop the
    /// driver's poll, since SqlClient gives MSAL its own token, so a later browser sign-in still caches a token.</summary>
    public CancellationToken Token => _cancellation.Token;

    /// <summary>
    /// The code and URL once the tenant has issued them, or <c>null</c> before that (the first second or so) or
    /// permanently when the attempt failed before reaching the tenant.
    /// </summary>
    public EntraDeviceCodeChallenge? Challenge => Volatile.Read(ref _challenge);

    /// <summary>The server being signed in to, or <c>null</c>. It comes from the acquisition that produced the code (see
    /// <c>Claim</c>), so two prompts on screen never name the wrong server.</summary>
    public string? Target { get; internal set; }

    /// <summary>Publishes the challenge once, atomically, since callbacks can race. False if one is already published: do not
    /// assume the new one belongs here. <c>Claim</c> checks the acquisition identity first.</summary>
    internal bool TryPublish(EntraDeviceCodeChallenge challenge) =>
        Interlocked.CompareExchange(ref _challenge, challenge, null) is null;

    /// <summary>
    /// Raised exactly once, when the connection attempt ends for any reason — success, failure or
    /// cancellation. The window showing the code closes on this; nothing else subscribes.
    /// </summary>
    public event Action? Finished;

    /// <summary>Cancels the connection attempt. Safe to call after it has already ended.</summary>
    public void Cancel()
    {
        try
        {
            _cancellation.Cancel();
        }
        catch (ObjectDisposedException)
        {
            /* The attempt already ended and disposed its source. Cancelling a finished attempt is
               what the window's Cancel button does when the connection completed a moment earlier,
               so it is an ordinary race and not a fault. */
        }
    }

    /// <summary>Ends the attempt. Releasing the slot is required: a disposed attempt left in it would take the next challenge
    /// and never close. Released conditionally, so a newer attempt keeps its own slot.</summary>
    public void Dispose()
    {
        EntraDeviceCodeAuth.Release(this);

        if (Interlocked.Exchange(ref _finished, 1) == 0)
        {
            Finished?.Invoke();
        }

        _cancellation.Dispose();
    }
}

/// <summary>The driver's device-code provider, wrapped to record each acquisition's identity: the callback gets only a
/// <c>DeviceCodeResult</c>, which names no connection. An async-local reaches it because MSAL awaits the callback inside
/// the provider's request (<c>Microsoft.Identity.Client</c> 4.84.2). A wrapper because the driver's provider is sealed, and
/// <see cref="IsSupported"/> asks it because <c>SetProvider</c> rejects a provider that says no.</summary>
internal sealed class EntraDeviceCodeProvider : SqlAuthenticationProvider
{
    private readonly ActiveDirectoryAuthenticationProvider _inner;

    /// <summary>Wraps the driver's provider, which must already carry the device-code callback.</summary>
    internal EntraDeviceCodeProvider(ActiveDirectoryAuthenticationProvider inner)
    {
        ArgumentNullException.ThrowIfNull(inner);
        _inner = inner;
    }

    /// <summary>The inner provider's answer, never a literal — see the remarks on this type.</summary>
    public override bool IsSupported(SqlAuthenticationMethod authenticationMethod) =>
        _inner.IsSupported(authenticationMethod);

    /// <inheritdoc/>
    public override void BeforeLoad(SqlAuthenticationMethod authenticationMethod) =>
        _inner.BeforeLoad(authenticationMethod);

    /// <inheritdoc/>
    public override void BeforeUnload(SqlAuthenticationMethod authenticationMethod) =>
        _inner.BeforeUnload(authenticationMethod);

    /// <summary>
    /// Records who this acquisition is for, then runs it. Awaited inside the scope, not returned as the inner task,
    /// because the callback fires partway through the task and the scope must still be open.
    /// </summary>
    public override async Task<SqlAuthenticationToken> AcquireTokenAsync(
        SqlAuthenticationParameters parameters)
    {
        ArgumentNullException.ThrowIfNull(parameters);

        using var acquisition = EntraDeviceCodeAuth.EnterAcquisition(
            EntraDeviceCodeAuth.DescribeTarget(parameters.ServerName, parameters.DatabaseName));

        return await _inner.AcquireTokenAsync(parameters).ConfigureAwait(false);
    }
}

/// <summary>Gives the driver's device-code callback somewhere to show the code in a GUI: its default is
/// <c>Console.WriteLine</c> (<c>Extensions.Azure</c> 7.0.2), invisible in WPF. Registration is process-wide, per
/// authentication method.</summary>
public static class EntraDeviceCodeAuth
{
    /// <summary>The <c>AppLogger</c> source column for this type's lines.</summary>
    internal const string LogSource = "EntraDeviceCode";

    /// <summary>Copy of the driver's three-minute wait (<c>Extensions.Azure</c> 7.0.2, <c>:688</c>), plus slack. It only
    /// bounds how long an unowned prompt window stays open.</summary>
    internal static readonly TimeSpan UnownedPromptLifetime =
        TimeSpan.FromMinutes(3) + TimeSpan.FromSeconds(10);

    private static readonly object Gate = new();
    private static bool _registered;
    private static Action<EntraDeviceCodeAttempt>? _present;

    /* The attempt a waiting caller's challenge publishes into, and whose token that caller's
       prompt cancels. ONE slot, because what it holds is a rendezvous with a caller that is
       awaiting an OpenAsync, and widening it to a map keyed on the acquisition identity
       EntraDeviceCodeProvider records would still collide on the one pair a single slot already
       refuses: two sign-ins to the same server produce the same identity.

       The slot is CLAIMED, not overwritten, and that is a correctness requirement rather than
       tidiness. Three sites call Begin - the Add/Edit dialog's connection test, ServerManager's
       connectivity check, and RemoteCollectorService's collector connections - and the third runs on
       a timer, independent of dialog state. RemoteCollectorService's own interactive-auth semaphore
       serializes collectors against each other and nothing else, so a collection cycle and a user
       pressing Test genuinely can overlap.

       Overwriting the slot in that overlap is the worst available outcome: the EARLIER attempt's
       code is published onto the LATER attempt's window, so the user reads a code for one server and
       types it into a browser, completing a sign-in for a different one, while the connection they
       were watching fails three minutes later for no visible reason. Refusing the second claim
       replaces that with an immediate, named failure. */
    private static EntraDeviceCodeAttempt? s_current;

    /// <summary>Registers the device-code provider, routing the driver's callback to <paramref name="present"/>.</summary>
    /// <param name="present">Shows the code. Runs on the driver's thread (WPF must marshal) and must return promptly: the
    /// driver awaits it before polling for the token.</param>
    /// <returns>True if this call registered the provider, false if already registered.</returns>
    public static bool Register(Action<EntraDeviceCodeAttempt> present)
    {
        ArgumentNullException.ThrowIfNull(present);

        lock (Gate)
        {
            if (_registered)
            {
                return false;
            }

            _present = present;

            var driverProvider = new ActiveDirectoryAuthenticationProvider();
            driverProvider.SetDeviceCodeFlowCallback(OnDeviceCodeIssued);

            /* Wrapped, so every acquisition the driver runs for this method records whose it is
               before the callback it triggers asks - see EntraDeviceCodeProvider. */
            var provider = new EntraDeviceCodeProvider(driverProvider);

            /* Checked, not called and forgotten. SetProvider REFUSES a provider whose IsSupported
               says no for the method (SqlAuthenticationProviderManager.SetProvider,
               Microsoft.Data.SqlClient 7.0.2 and 7.0.3), and a refusal leaves the driver's own
               callback installed - which writes the code to a console a WPF process does not have.
               That is the whole feature dead with nothing on screen and nothing in the log. */
            if (!SqlAuthenticationProvider.SetProvider(
                    SqlAuthenticationMethod.ActiveDirectoryDeviceCodeFlow, provider))
            {
                AppLogger.Error(
                    LogSource,
                    "The driver refused Lite's device-code provider, so no device-code sign-in can "
                        + "display a code. Servers using Azure device-code authentication will fail "
                        + "to connect after the driver's three-minute wait.");
            }

            _registered = true;
            return true;
        }
    }

    /// <summary>An attempt for a <see cref="SqlAuthenticationMethod.ActiveDirectoryDeviceCodeFlow"/> connection, else
    /// <c>null</c>. Keyed off the builder so it cannot disagree with the connection string. ONE in flight at a time:
    /// two sign-ins to one server look identical and could show each other's code. A collection timer also calls this.</summary>
    /// <exception cref="InvalidOperationException">A device-code sign-in is already in flight.</exception>
    public static EntraDeviceCodeAttempt? Begin(SqlConnectionStringBuilder? builder)
    {
        if (builder?.Authentication != SqlAuthenticationMethod.ActiveDirectoryDeviceCodeFlow)
        {
            return null;
        }

        /* The target, so a prompt can name the server it belongs to. Read off the builder rather
           than passed in, for the same reason the mode gate is: the builder is what the connection
           will actually use, so the label cannot disagree with the connection. */
        var attempt = new EntraDeviceCodeAttempt { Target = DescribeTarget(builder) };

        /* CompareExchange, so the claim is atomic and the loser knows it lost. Exchange would hand
           the slot over and leave the previous holder's callback publishing onto this attempt. */
        var holder = Interlocked.CompareExchange(ref s_current, attempt, null);

        if (holder is not null)
        {
            attempt.Dispose();

            AppLogger.Warn(
                LogSource,
                "A device-code sign-in was requested while one was already in flight, and was "
                    + "refused. There is one slot for a sign-in a caller is waiting on, and two "
                    + "sign-ins to the same server describe identically, so the first one's code "
                    + "could be shown on the second one's window.");

            throw new InvalidOperationException(ConcurrentSignInMessage);
        }

        return attempt;
    }

    /// <summary>
    /// What the user is told when a second device-code sign-in is requested while one is in flight. Names the remedy in
    /// their hands: finish the sign-in on screen or close its window.
    /// </summary>
    public const string ConcurrentSignInMessage =
        "A device code sign-in is already in progress. Finish it in your browser, or close the code "
            + "window to cancel it, and then try again. Only one device code sign-in can run at a "
            + "time because two sign-ins to the same server cannot be told apart.";

    /// <summary>Whether an attempt owns the callback's publish slot. Internal for tests: nothing else shows a leaked slot.</summary>
    internal static bool SignInInFlight => Volatile.Read(ref s_current) is not null;

    /* The identity of the token acquisition running on this async flow, or null outside one. Set
       by EntraDeviceCodeProvider, read by the driver's callback; async-local because that is the
       only thing the two share - the callback is handed a DeviceCodeResult and nothing else, and
       it runs inside the acquisition the provider started. */
    private static readonly AsyncLocal<string?> s_acquisitionTarget = new();

    /// <summary>The target of the acquisition on this async flow, or <c>null</c> outside one or if context flow broke.
    /// An unidentified challenge is shown unnamed (see <c>Claim</c>).</summary>
    internal static string? CurrentAcquisitionTarget => s_acquisitionTarget.Value;

    /// <summary>
    /// Marks this async flow as running a token acquisition for <paramref name="target"/> until the
    /// returned scope is disposed.
    /// </summary>
    internal static AcquisitionScope EnterAcquisition(string? target) => new(target);

    /// <summary>
    /// The lifetime of one acquisition's identity. Restores the previous value rather than clearing
    /// it, so a nested acquisition cannot end by declaring its parent's flow to be outside one.
    /// </summary>
    internal readonly struct AcquisitionScope : IDisposable
    {
        private readonly string? _previous;

        internal AcquisitionScope(string? target)
        {
            _previous = s_acquisitionTarget.Value;
            s_acquisitionTarget.Value = target;
        }

        /// <inheritdoc/>
        public void Dispose() => s_acquisitionTarget.Value = _previous;
    }

    /// <summary>
    /// Picks the attempt whose window shows a challenge. It takes the waiting slot only if its acquisition names that
    /// attempt's target AND the slot is empty: an empty slot alone also matches another connection's code. Two
    /// acquisitions for one server cannot be told apart, since <see cref="Begin"/> runs before a connection id exists.
    /// </summary>
    /// <param name="challenge">The code and URL the tenant issued.</param>
    /// <param name="acquiredTarget">The producing acquisition's target, or <c>null</c> if no identity arrived.</param>
    /// <param name="unowned">True if no waiting slot was taken: the prompt's Cancel completes no <c>OpenAsync</c>.</param>
    /// <param name="degradation">How attribution degraded, as handed to <see cref="DescribeDegradation"/>.</param>
    internal static EntraDeviceCodeAttempt Claim(
        EntraDeviceCodeChallenge challenge,
        string? acquiredTarget,
        out bool unowned,
        out EntraDeviceCodeDegradation degradation)
    {
        ArgumentNullException.ThrowIfNull(challenge);

        var owner = Volatile.Read(ref s_current);

        var vouched =
            owner is not null
            && acquiredTarget is not null
            && string.Equals(owner.Target, acquiredTarget, StringComparison.OrdinalIgnoreCase);

        if (vouched && owner!.TryPublish(challenge))
        {
            unowned = false;
            degradation = EntraDeviceCodeDegradation.None;
            return owner;
        }

        unowned = true;

        /* The two ways attribution degrades, classified here rather than by the caller because they
           are facts about the state THIS decision was made on. A caller re-reading the slot
           afterwards would be describing a later instant, and a diagnostic that names the wrong
           instant is worse than none. Neither degradation is visible in the prompt: a prompt that is
           merely unnamed, or merely slow to cancel, looks like a prompt - so the classification is
           RETURNED as well as logged, because a log line is the one diagnostic nothing here can
           assert on. */
        degradation =
            acquiredTarget is null
                ? EntraDeviceCodeDegradation.NoAcquisitionIdentity
                : owner is { Challenge: null }
                    ? EntraDeviceCodeDegradation.SignInStillAwaitingItsOwnCode
                    : EntraDeviceCodeDegradation.None;

        /* The operator's half, selected BY the classification above rather than by asking the state
           again, and built in a function a test can call rather than inline at the branch. Which
           message each degradation gets is asserted; no word of it is. An inline message can be
           swapped with its sibling, and an operator sent to the wrong remedy, with nothing to go
           red - the classification is what the tests read, and it is computed before either
           message exists. Nothing operator-facing is spelled in THIS method, which is pinned too,
           because a copy written here would be a message no test can reach. */
        if (DescribeDegradation(degradation, acquiredTarget, owner?.Target) is { } warning)
        {
            AppLogger.Warn(LogSource, warning);
        }

        /* Named from the acquisition rather than left anonymous: this is the only name anything has
           for this code, and it is the right one. */
        var orphan = new EntraDeviceCodeAttempt { Target = acquiredTarget };
        orphan.TryPublish(challenge);

        /* Bounded, so the window cannot outlive the sign-in it describes: nothing else will dispose
           an attempt nobody owns, and a prompt left on screen after the driver gave up is a code
           that no longer works. */
        _ = Task.Delay(UnownedPromptLifetime).ContinueWith(
            _ => orphan.Dispose(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return orphan;
    }

    /// <summary>The warning for a degraded attribution, or <c>null</c>. A function so tests can assert which message goes
    /// with which case (#3433). The missing-identity message names no server, so none is invented.</summary>
    /// <param name="degradation">Which way attribution degraded, as <see cref="Claim"/> classified it.</param>
    /// <param name="acquiredTarget">The producing acquisition's target, or <c>null</c> if no identity arrived.</param>
    /// <param name="waitingTarget">The target of the sign-in holding the slot, or <c>null</c> if none holds it.</param>
    internal static string? DescribeDegradation(
        EntraDeviceCodeDegradation degradation,
        string? acquiredTarget,
        string? waitingTarget) =>
        degradation switch
        {
            EntraDeviceCodeDegradation.NoAcquisitionIdentity =>
                "A device code arrived with no acquisition identity, so it was shown unnamed. Every "
                    + "acquisition that runs through Lite's own provider records one, so this means "
                    + "either the driver refused that provider at startup or the execution context "
                    + "no longer reaches the callback.",
            EntraDeviceCodeDegradation.SignInStillAwaitingItsOwnCode =>
                $"A device code for {acquiredTarget} arrived while a sign-in to {waitingTarget} was "
                    + "still waiting for its own code, so it was shown as its own prompt. A code "
                    + "takes a waiting sign-in's slot only when the acquisition that produced it "
                    + "names that sign-in's own server.",
            _ => null,
        };

    /// <summary>Gives up the slot, but only if <paramref name="attempt"/> still holds it.</summary>
    internal static void Release(EntraDeviceCodeAttempt attempt) =>
        Interlocked.CompareExchange(ref s_current, null, attempt);

    /// <summary>
    /// How a prompt names the server it is signing in to: the data source, plus the database when one is named. Never
    /// credentials: it reads two non-secret keywords by name rather than rendering the string.
    /// </summary>
    internal static string? DescribeTarget(SqlConnectionStringBuilder builder) =>
        DescribeTarget(builder.DataSource, builder.InitialCatalog);

    /// <summary>The same name from the two values the driver hands a provider. One implementation because the results are
    /// compared: SqlClient passes <c>DataSource</c> and <c>InitialCatalog</c> through unnormalized (7.0.2, 7.0.3).</summary>
    internal static string? DescribeTarget(string? server, string? database)
    {
        if (string.IsNullOrWhiteSpace(server))
        {
            return null;
        }

        return string.IsNullOrWhiteSpace(database) ? server : $"{server} ({database})";
    }

    /// <summary>Clears registration and any in-flight attempt for tests. Production cannot unregister a provider.</summary>
    internal static void ResetForTests()
    {
        lock (Gate)
        {
            _registered = false;
            _present = null;
            Interlocked.Exchange(ref s_current, null);
            s_acquisitionTarget.Value = null;
        }
    }

    /// <summary>The driver's callback. Returns a completed task: anything awaited comes out of the user's three minutes.
    /// A throwing presenter cancels the attempt, because the driver has no catch and nobody would see the code.</summary>
    private static Task OnDeviceCodeIssued(Microsoft.Identity.Client.DeviceCodeResult result)
    {
        /* DeviceCode is deliberately not copied across - see EntraDeviceCodeChallenge. */
        var challenge = new EntraDeviceCodeChallenge(
            result.UserCode ?? string.Empty,
            result.VerificationUrl ?? string.Empty);

        /* Whose acquisition this is, recorded by EntraDeviceCodeProvider one frame above this
           callback. It is the only provenance this process has, and Claim is where it decides
           something: "the slot is empty" is not attribution, because it is equally true of an
           attempt whose own code has just arrived and of an attempt still waiting while some other
           connection's code arrives first.

           Unowned is the normal outcome for the connections Lite opens without wrapping them in
           Begin - a plan fetch, an MCP read, a Query Store backfill, the excluded-databases picker
           - and their codes are still shown, named from their own acquisitions. A code nobody can
           read is a guaranteed failure, and showing it removes that outcome from every present and
           future call site at once rather than one wrapped site at a time. What an unowned prompt
           does not have is the early return: cancelling it closes the window without completing a
           waiting OpenAsync, and there is no waiting OpenAsync behind an unwrapped read. */
        var acquired = CurrentAcquisitionTarget;
        var attempt = Claim(challenge, acquired, out var unowned, out _);

        /* The user code is short, single-use, and useless without the device code the app never
           holds; the URL is public. Logged because "did the tenant issue a code at all" is the first
           question a failure report has to answer, and a screenshot cannot be searched. */
        AppLogger.Info(
            LogSource,
            $"Device code issued for {attempt.Target ?? "a background connection"}: enter "
                + $"{challenge.UserCode} at {challenge.VerificationUrl}. The driver stops waiting "
                + "after three minutes."
                + (unowned
                    ? " This code did not take a waiting sign-in's slot, so closing the prompt hides "
                        + "the code without ending the attempt."
                    : string.Empty));

        try
        {
            _present?.Invoke(attempt);
        }
        catch (Exception ex)
        {
            AppLogger.Error(
                LogSource,
                "Could not show the device code, so the sign-in was cancelled rather than left to "
                    + "expire unseen.",
                ex);
            attempt.Cancel();
        }

        return Task.CompletedTask;
    }
}
