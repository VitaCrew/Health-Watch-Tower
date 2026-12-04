export const walkRule = {
  windowMinutes: 60,
  maxSummaryAge: 10,
  stepLimit: 100,
  minFreeMinutes: 20,
};

export const checkInInputs = [
  { type: 'watch.sample', at: 1025, steps: 4812 },
  { type: 'watch.sample', at: 1040, steps: 4829 },
  { type: 'watch.sample', at: 1055, steps: 4857 },
  { type: 'watch.sample', at: 1070, steps: 4882 },
  { type: 'calendar.free_window', at: 1080, freeUntil: 1110, nextTitle: 'Dinner' },
  { type: 'watch.sample', at: 1085, steps: 4902 },
];

export function initialCheckIn() {
  return { phase: 'waiting', calendar: null, activity: null, followUp: null, delivered: false };
}

export function summarizeActivity(samples) {
  const latest = samples.at(-1);
  if (!latest) return null;
  const start = samples.find((sample) => sample.at === latest.at - walkRule.windowMinutes);
  if (!start || latest.steps < start.steps) return null;
  return { type: 'activity.window_ready', at: latest.at, steps: latest.steps - start.steps };
}

export function applyCheckInSignal(state, signal) {
  if (signal.type === 'workflow.delivered') {
    return state.followUp && !state.delivered ? { ...state, delivered: true } : state;
  }
  if (state.followUp || (signal.type !== 'calendar.free_window' && signal.type !== 'activity.window_ready')) return state;
  const next = signal.type === 'calendar.free_window'
    ? { ...state, calendar: signal, phase: 'free' }
    : { ...state, activity: signal };
  const { calendar, activity } = next;
  if (!calendar || !activity) return next;

  const at = Math.max(calendar.at, activity.at);
  const freeMinutes = calendar.freeUntil - at;
  const isFresh = at - activity.at <= walkRule.maxSummaryAge;
  if (!isFresh || freeMinutes < walkRule.minFreeMinutes || activity.steps >= walkRule.stepLimit) return next;

  return { ...next, phase: 'queued', followUp: { at, freeMinutes, steps: activity.steps, nextTitle: calendar.nextTitle } };
}
