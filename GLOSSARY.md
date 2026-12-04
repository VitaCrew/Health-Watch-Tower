# Super Planet

Super Planet records personal events and recurring intentions across domains. This glossary defines the shared Timetable language used by healthcare and non-healthcare clients.

## Timetable

**Recurring action**:
A continuing user-defined activity with a goal rule and measurement period, plus an optional local-time schedule. Super Planet stores the definition as a `recurring_action`. The MCP API identifies it by `recurring_action_id`.
_Avoid_: Habit definition, recurring plan

**Occurrence plan**:
A dated, generated instance of a scheduled recurring action. Super Planet creates it idempotently when its date is requested, and it can link to one actual record.
_Avoid_: Recurrence definition, timetable template

**One-off plan**:
A single manually created planned event that is not generated from a recurring action.
_Avoid_: Recurring action

**Actual record**:
A completed or observed event linked to an occurrence plan when it fulfills that planned instance. Unscheduled actions can aggregate actual records without generating occurrence plans.
_Avoid_: Check-in

**Goal cadence**:
The period over which actual activity is measured, currently daily or weekly. It does not by itself specify when an occurrence is scheduled.
_Avoid_: Schedule, recurrence interval
