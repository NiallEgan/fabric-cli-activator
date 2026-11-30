# Activator Trigger Commands

The `trigger` command group manages individual Activator rules stored in Reflex
item definitions. The source path is the primary address; use `--activator` only
to select a particular Activator when a rule ID is ambiguous.

## Create a KQL Database trigger

`trigger create` takes a SMAPI model: a rule described as a split, a condition
with an occurrence, and an action. The CLI validates the model locally, sends
it to the [Activator remote MCP server](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/mcp-remote-activator),
then reads the persisted rule back. Use `/` between Fabric path segments,
including on Windows.

```powershell
fab trigger create Plant.Workspace/Plant.KQLDatabase -i furnace.json `
  --source-query 'FurnaceReadings | project Timestamp, FurnaceId, TemperatureC' `
  --source-params interval=5m,timeField=Timestamp
```

```text
Created trigger 'Furnace too hot' (ID 6f0c...) on 'Plant.Workspace/Plant.KQLDatabase' - running.
  Activator:  Plant.Workspace/Furnace too hot.Reflex (ID 2b1e...)
  Source:     kqlSource-v1, every 5m, time field Timestamp
  Split:      FurnaceId
  Condition:  NumberValueCondition(op=IsGreaterThan, threshold=90)
  Occurrence: SustainedPeriodOption(period=10m (600000ms))
  Action:     EmailMessage: sentTo ops@contoso.com; subject "Furnace hot"; ...
  State:      Running (verified from persisted definition)
```

The summary lines come from the persisted definition, so they show what
Activator stored, including the raw duration in milliseconds. `--json` returns
the same data as `trigger get` plus `summary`, `model`, `description`, and
`verified: true`. If the definition cannot be read back, the CLI warns and
returns the submitted values with `verified: false`.

## Commands

| Command | Description |
|---|---|
| `fab trigger create <kql-database-path> -i <json>` | Create one rule from a SMAPI model. |
| `fab trigger list <source-path>` | List matching rules in the source workspace. |
| `fab trigger get <source-path> --id <trigger-id>` | Return the rule, source settings, summary, and editable entities. |
| `fab trigger update <source-path> --id <trigger-id>` | Patch existing entities and/or source settings. |
| `fab trigger delete <source-path> --id <trigger-id>` | Delete the rule and its dedicated definition dependencies. |
| `fab trigger start <source-path> --id <trigger-id>` | Start rule evaluation. |
| `fab trigger stop <source-path> --id <trigger-id>` | Stop rule evaluation. |

Management commands accept `--activator <path>` to select an Activator and
repeated `--search-workspace <workspace-path>` options to include additional
workspaces. Without those options, lookup is limited to the source path's
workspace. A trigger ID that matches in multiple Activators is an error; the
CLI does not select the first result or mutate every match.

## Create options

| Option | Description |
|---|---|
| `<path>` | KQL Database item path, for example `Ops.Workspace/Telemetry.KQLDatabase`. |
| `-i`, `--input` | SMAPI model JSON: inline, a file path, or `@file`. Required. |
| `--source-query` | KQL query: inline, a file path, or `@file`. Required. |
| `-P`, `--source-params` | Repeatable `key=value[,key=value]`, a JSON object, or `@file`. Any value can be `@file`. |
| `--activator <path>` | Target Activator; created when absent. Defaults to a new Activator named after the rule. |
| `--stopped` | Stop the rule after creation. The service starts new rules, so the rule can run briefly. |
| `--dry-run` | Run every check and print the summary without writing anything. |
| `--json` | Return structured output. |

`--source-params` keys:

| Key | Description |
|---|---|
| `interval` | Query interval, 60 to 86,400 seconds. Seconds or a duration such as `5m`. Required. |
| `timeField` | Datetime result column for event-time ingestion. Without it, the query runs as written (snapshot mode). |
| `queryParameters` | JSON array overriding the generated time parameters. |
| `ingestionDelay` | Late-arrival delay; requires `timeField`. Seconds or a duration. |

Commas split pairs only before `key=`, so values may contain commas. Unknown
keys fail and list the valid keys. With `timeField`, the CLI supplies a
one-hour UTC window: a query without a declaration gets `startTime` and
`endTime`, and a declared query must declare exactly two datetime parameters in
start, end order. The query must reference both parameters.

## SMAPI models

```json
{
  "name": "Furnace too hot",
  "description": "Alert when a furnace stays above 90 C",
  "stream": { "splitColumn": "FurnaceId", "filters": [] },
  "detection": {
    "condition": {
      "conditionType": "isGreaterThan",
      "arguments": [
        { "name": "Column", "isColumnReference": true, "value": { "type": "string", "value": "TemperatureC" } },
        { "name": "Value", "isColumnReference": false, "value": { "type": "number", "value": 90 } }
      ]
    },
    "occurrence": {
      "occurrenceType": "andStays",
      "arguments": [
        { "name": "Duration", "isColumnReference": false, "value": { "type": "string", "value": "10m" } }
      ]
    }
  },
  "action": {
    "actionType": "email",
    "arguments": [
      { "name": "To", "isColumnReference": false, "value": { "type": "array", "value": ["ops@contoso.com"] } },
      { "name": "Subject", "isColumnReference": false, "value": { "type": "string", "value": "Furnace hot" } },
      { "name": "Headline", "isColumnReference": false, "value": { "type": "string", "value": "Furnace {FurnaceId} is above 90 C" } },
      { "name": "Body", "isColumnReference": false, "value": { "type": "string", "value": "Temperature: {TemperatureC}" } },
      { "name": "MessageLocale", "isColumnReference": false, "value": { "type": "string", "value": "en-us" } }
    ]
  }
}
```

- Top-level keys are `name` (required), `description` (defaults to `name`),
  `stream`, `detection`, and `action`. Other keys fail.
- `stream.splitColumn` evaluates each object separately; use `""` to evaluate
  all events together. `stream.filters` use state functions and require a
  split.
- Function and argument names are case-insensitive. Every listed argument is
  required. Only `Column` arguments set `isColumnReference: true`.
- Durations (`noPresenceOfData`, `andStays`, `everyNthTime`) accept seconds,
  SMAPI's native unit, or `30s`, `10m`, `1h30m`, `1d`. The CLI sends whole
  seconds.
- Action text can insert column values with `{ColumnName}`. When the query ends
  with a `project` list, each name must be a projected column or a column used
  by the model; names are case-sensitive.

| Part | Functions |
|---|---|
| State conditions (also filters) | `numericIsEqualTo`, `numericIsNotEqualTo`, `isGreaterThan`, `isGreaterThanOrEqualTo`, `isLessThan`, `isLessThanOrEqualTo` (Column, Value); `isInsideRange`, `isOutsideRange` (Column, MinValue, MaxValue, MinInclusive, MaxInclusive); `textIsEqualTo`, `textIsNotEqualTo`, `beginsWith`, `contains`, `endsWith`, `doesNotBeginWith`, `doesNotContain`, `doesNotEndWith`, `hasLength*` (Column, Value); `booleanIsEqualTo`, `booleanIsNotEqualTo` (Column, Value) |
| Change conditions (require a split) | `increasesAbove`, `increasesToOrAbove`, `decreasesBelow`, `decreasesToOrBelow` (Column, Value); `entersRange`, `exitsRange` (Column, low, high); `changesFrom`, `changesTo` (Column, Value); `increasesBy`, `decreasesBy`, `changesBy` (Column, IsPercentage, Value); `becomesTrue`, `becomesFalse`, `changes` (Column) |
| Other conditions | `noPresenceOfData` (Duration); `onEveryEvent` (no arguments, only without a split) |
| Occurrence | `everyTime`; `everyNthTime` (N, Duration) and `andStays` (Duration), which require a split and cannot follow `noPresenceOfData` |
| Actions | `email` (To, Subject, Headline, Body, MessageLocale); `teamsMessage` (MessageLocale, RecipientEmail, Message, Headline) |

Validation runs before any service call and each error names the fix, for
example:

```text
condition 'isGreaterThan' has unexpected argument 'Threshold'. Expected arguments: Column, Value.
'increasesAbove' is a change function, which tracks each object's previous value, so it needs stream.splitColumn (the column that identifies each object). Set splitColumn, or use a state function such as isGreaterThan.
action 'email' argument 'Headline' uses {Furnace}, but 'Furnace' isn't referenced by --source-query or the model. Columns available: FurnaceId, TemperatureC, Timestamp. Add it to the query's project list or fix the name.
```

`--dry-run` runs the same checks, resolves the path and Activator without
writing, and prints `Dry run: trigger '<name>' on '<path>' is valid; nothing was
created.` followed by the summary built from the model.

Workspace (Real-Time Hub), Eventstream, and Power BI sources, and pipeline or
Fabric item actions, fail with "not supported by the SMAPI path yet" before any
write. Activator converts SMAPI durations from seconds to milliseconds on the
server; the `Occurrence` line shows the stored value so a unit mismatch is
visible.

## Inspect and update

```powershell
fab trigger list Operations.Workspace
fab trigger get Operations.Workspace --id 11111111-2222-4333-8444-555555555555 --json

fab trigger update Operations.Workspace `
  --id 11111111-2222-4333-8444-555555555555 `
  --input '[{"uniqueIdentifier":"11111111-2222-4333-8444-555555555555","payload":{"description":"Updated description."}}]'

fab trigger update Operations.Workspace `
  --id 11111111-2222-4333-8444-555555555555 `
  --event-type Microsoft.Fabric.ItemUpdateSucceeded

fab trigger start Operations.Workspace --id 11111111-2222-4333-8444-555555555555
fab trigger stop Operations.Workspace --id 11111111-2222-4333-8444-555555555555
fab trigger delete Operations.Workspace --id 11111111-2222-4333-8444-555555555555
```

`get` returns editable downstream entities with object-form
`definition.instance` and resolved SourceEvent IDs.
`update --input` accepts an inline JSON array of
partial entities matched by `uniqueIdentifier`. Within each entity, object
members use JSON Merge Patch semantics: omitted properties are unchanged,
`null` removes an object property, and supplied arrays replace the entire array.
Unknown IDs and attempts to add entities are errors. An update must retain a
valid rule-to-source-event reference.

Real-Time Hub event-setting updates accept repeated `--event-type` and optional
`--event-group-type` values only for workspace-scoped event sources. When event
filters change, the CLI rotates the generated source ID and updates its
SourceReference, as required by the public Activator authoring guidance.

## Lookup, permissions, and definition writes

Listing and management inspect the `ReflexEntities.json` definition part of
accessible Activator (`Reflex`) items. Fabric's `getDefinition` contract
requires definition read and write permissions; an authorization failure is
reported rather than treated as an empty result. `--json` uses the CLI's normal
output envelope.

Definition updates replace the complete item definition. The CLI preserves
other definition parts and unrelated entities while replacing the entity array.
There is no public definition ETag/If-Match guarantee used by this command, so
the CLI does not claim atomic protection from concurrent definition edits.
Deletion keeps the Activator item and protects dependencies still referenced
by another rule. `delete` prompts for confirmation unless `--force` is used.

## Source coverage

This build creates triggers for KQL Database sources only, through the SMAPI
path. `list`, `get`, `update`, `start`, `stop`, and `delete` manage existing
rules for any source whose definition stores the exact source item ID.

For general usage examples, see [Activator Trigger Examples](../examples/trigger_examples.md).
For the public event-consumption definition shape, see [Consume events with Activator REST APIs](https://learn.microsoft.com/en-us/fabric/real-time-hub/consume-events-activator-rest-api)
and [Automate event consumption with REST APIs](https://learn.microsoft.com/en-us/fabric/real-time-hub/automate-event-consumption-rest-api-cicd).
