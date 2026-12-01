export const phases = [
  {
    id: "connect",
    label: "Connect",
    title: "Connect AI agents and data sources.",
    description: "Agents connect over MCP. Apps, devices, and collectors can send data over authenticated HTTP.",
  },
  {
    id: "structure",
    label: "Structure",
    title: "Set the shape of your data.",
    description: "Define the types you want to keep. AI agents can map input to your registered records, events, and time series.",
  },
  {
    id: "store",
    label: "Store",
    title: "Keep records on your own server.",
    description: "Preserve source information where it’s available. Set which agents and sources can access each data domain.",
  },
  {
    id: "reuse",
    label: "Reuse",
    title: "Put stored data to work.",
    description: "Authorized agents can query or update records and use them with plans, goals, and workflows.",
  },
] as const;

export type FlowPhase = (typeof phases)[number]["id"];
