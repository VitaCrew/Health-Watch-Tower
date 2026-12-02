export const categories = [
  ["all", "Recommended"], ["record", "Record"], ["query", "Query"],
  ["plan", "Plan & track"], ["access", "Connect & control"],
] as const;
export type Category = (typeof categories)[number][0];

export const examples = [
  {
    id: "record", title: "Save a record through AI",
    summary: "Ask an agent to structure and save the data you give it.",
    prompt: "Using my configured reading session type, record a 25-minute session today. Then read it back and confirm what was saved.",
    result: "Saved reading session", columns: ["Record", "Value", "Status"],
    rows: [["Reading session", "25 min", "Saved and read back"]],
    note: "The agent needs write consent to save the session and read consent to retrieve it.",
    guide: "docs/first-record.md",
  },
  {
    id: "query", title: "Compare two weeks of sleep records",
    summary: "See what changed and which dates are missing.",
    prompt: "Compare the last 7 days of my sleep records with the 7 days before that. Tell me if any dates are missing.",
    preview: "Compare two weeks of records", result: "Weekly sleep comparison", detail: "Average per recorded night", highlight: "+22 min", columns: ["Period", "Average", "Recorded"],
    rows: [["Latest 7 days", "7h 24m", "6 of 7 nights"], ["Previous 7 days", "7h 02m", "7 of 7 nights"]],
    note: "One night is missing from the latest period.",
    guide: "example/sleep-review.md",
  },
  {
    id: "plan", title: "Check progress against a goal",
    summary: "See how recorded activity adds up to a weekly target.",
    prompt: "How much focus time have I recorded this week, and how much is left toward my weekly target?",
    result: "Weekly focus goal", columns: ["Recorded", "Target", "Remaining"],
    rows: [["90 min", "150 min", "60 min"]],
    note: "The result uses the configured weekly goal and qualifying focus records.",
    guide: "example/study-timetable.md",
  },
  {
    id: "access", title: "Control what an AI agent can access",
    summary: "See the effect of read and write permissions.",
    prompt: "Show my existing records in the connected domain. If this session cannot write, tell me which permission I need before saving anything.",
    result: "Access for this connection", columns: ["Action", "Result"],
    rows: [["Read records", "Allowed"], ["Save a new record", "Separate write consent required"]],
    note: "Withdrawing read consent blocks subsequent requests that require it.",
    guide: "example/ai-access-and-consent.md",
  },
] as const;
