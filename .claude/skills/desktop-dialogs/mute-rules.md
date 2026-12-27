# Mute rules

## What it does

A mute rule stops notifications for matching alerts. The list window opens the edit dialog.

| | Lite | Viewer |
| --- | --- | --- |
| List | `Lite/Windows/ManageMuteRulesWindow.xaml` | `MuteRulesWindow.xaml` |
| Dialog | `Lite/Windows/MuteRuleDialog.xaml` | `MuteRuleEditDialog.xaml` |
| Stored in | DuckDB, `config_mute_rules` | PostgreSQL, `config.config_mute_rules` |

The Viewer files are in `Darling/PerformanceMonitor.Darling.Viewer`.

## How to get there

- Lite: `SettingsButton`, tab "Muting & triage" (`MutingTriageTab`), `ManageMuteRulesButton`.
- Viewer: the same path from `SettingsSidebarButton`, or the "Alert History" tab (`AlertsTab`), then `ManageMuteRulesButton`.
- In the list: `RulesGrid`, `AddRuleButton`, `ToggleButton`. Edit, Delete, Purge Expired and Close have no id. Use those Names.

## How to drive it

1. Press `AddRuleButton`.
2. Fill `ReasonBox` and `DatabasePatternBox`. Other fields: `ServerNameBox`, `MetricCombo`, `QueryTextPatternBox`, `WaitTypePatternBox`, `JobNamePatternBox`, `ClientAppPatternBox`.
3. Pick `ExpirationCombo`. "Custom" shows `ExpirationCustomBox`.
4. The Viewer also has `ExternalSourceBox`, `StartCombo`, `ActionBox` and the repeat fields (`RecurStartBox`, `RecurEndBox`, `RecurZoneBox`).
5. Save is `SaveButton`. Cancel is `CancelButton`.

## What to check

- Save: the dialog closes and `RulesGrid` has a row with your text in Matches and Reason.
- Cancel: the dialog closes and no row has your text.
- Refused, dialog stays open, message in `StatusText`:
  - "Custom" with text that is not a date and time: "Expires After needs a local date and time, for example ...".
  - A custom time in the past: "Expires After is in the past, so pick a later time."
  - A new rule that repeats an enabled, unexpired one: "A mute rule with the same scope, patterns and expiry already exists, so nothing was created." The reason is not compared.
- Viewer, repeat fields filled: an untouched `ExpirationCombo` moves to "Never (permanent)" and moves back when they are cleared. A picked expiry before the next window is refused in `ExpirationRefusal`, under the combo.
- Refused in a message box titled "Mute Rule": a pattern the chosen metric cannot use. The text says "does not apply to the metric". In the Viewer, a bad external source or repeat schedule also shows here.
- No filter at all: a box titled "Mute All Alerts" asks first. Answer No.
- Empty list: `NoRulesMessage` reads "No mute rules yet. Add one, or right-click an alert in Alert History."
- Open again: close the list window, open it, and find the row. Lite fills the list from its rule service in memory, so only an app restart or a store read proves the DuckDB row. The Viewer reads PostgreSQL on each open.
- A read-only Viewer connection hides the buttons and shows `ReadOnlyBanner`.

## Do not press

- Delete and Purge Expired. Both remove rules.
- Save on a rule with no filters. It mutes every alert.

Nothing here connects to a monitored server or sends a message. `DriveMuteRules` in `tools/ui-smoke-wpf/WalkBase.cs` runs the save, cancel, bad expiry and second open steps in both apps.
