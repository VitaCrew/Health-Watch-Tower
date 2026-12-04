import { applyCheckInSignal, checkInInputs, initialCheckIn, summarizeActivity } from './proactive-flow.js';
import { createRoutes } from './proactive-routes.js';

const demo = document.querySelector('#proactive-demo');
const slots = Object.fromEntries([...demo.querySelectorAll('*')].flatMap((element) =>
  [...element.attributes]
    .filter(({ name }) => name.startsWith('data-demo-') && name !== 'data-demo-state')
    .map(({ name }) => [name.slice('data-demo-'.length), element]),
));
const phases = [...demo.querySelectorAll('[data-demo-state]')];
const reduceMotion = matchMedia('(prefers-reduced-motion: reduce)');
const routes = createRoutes(demo, reduceMotion);
const clock = (minutes) => `${String(Math.floor(minutes / 60)).padStart(2, '0')}:${String(minutes % 60).padStart(2, '0')}`;
let activeRun;
let playedInView = false;
let state = initialCheckIn();
let samples = [];
let sourceCalendar;
let sourceActivity;

function renderSamples() {
  const baseline = samples[0]?.steps ?? 0;
  const bars = samples.map(({ at, steps }) => {
    const change = steps - baseline;
    const bar = document.createElement('span');
    bar.style.setProperty('--sample-height', `${Math.min(100, 15 + change * 0.85)}%`);
    bar.title = `${clock(at)} · ${steps.toLocaleString('en-US')} steps today`;
    return bar;
  });
  slots.samples.replaceChildren(...bars);
}

function render() {
  const { calendar, activity, followUp, delivered, phase } = state;
  const mostRecent = Math.max(calendar?.at ?? 0, activity?.at ?? 0);
  demo.dataset.phase = delivered ? 'delivered' : phase;
  slots.calendar.toggleAttribute('data-ready', Boolean(sourceCalendar));
  slots.watch.toggleAttribute('data-received', samples.length > 0);
  slots.watch.toggleAttribute('data-ready', Boolean(sourceActivity));
  slots['calendar-event'].textContent = sourceCalendar ? `${clock(sourceCalendar.at)} · Meeting block ended` : 'Waiting for the meeting to end';
  slots['next-event'].textContent = sourceCalendar ? `${clock(sourceCalendar.freeUntil)} · ${sourceCalendar.nextTitle}` : '';
  slots['watch-summary'].textContent = sourceActivity ? `${sourceActivity.steps} steps in the last hour` : (samples.length ? 'Collecting step samples…' : 'Waiting for watch samples');
  renderSamples();

  phases.forEach((item) => {
    if (item.dataset.demoState === phase) item.setAttribute('aria-current', 'step');
    else item.removeAttribute('aria-current');
  });
  const received = Number(Boolean(calendar)) + Number(Boolean(activity));
  slots.merge.dataset.arrivals = String(received);
  slots.merged.textContent = `${received} of 2 signals received`;
  slots.free.textContent = calendar ? `${calendar.freeUntil - mostRecent} min` : '—';
  slots.steps.textContent = activity ? `${activity.steps} steps` : '—';
  slots['rule-result'].textContent = followUp ? 'Rule matched · MCP handoff' : (calendar && activity ? 'Rule did not match' : 'Waiting for both signals');
  slots.push.hidden = !delivered;
  slots['notification-time'].textContent = delivered ? 'now' : '';
  if (delivered) slots['notification-time'].dateTime = clock(followUp.at);
  else slots['notification-time'].removeAttribute('datetime');
  slots.message.textContent = delivered ? `You have ${followUp.freeMinutes} minutes before ${followUp.nextTitle.toLowerCase()}. Want to take a 10-minute walk?` : '';
}

function wait(duration, signal) {
  if (reduceMotion.matches) return Promise.resolve(!signal.aborted);
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', abort);
      resolve(true);
    }, duration);
    function abort() {
      clearTimeout(timer);
      resolve(false);
    }
    signal.addEventListener('abort', abort, { once: true });
  });
}

function reset() {
  state = initialCheckIn();
  samples = [];
  sourceCalendar = null;
  sourceActivity = null;
  routes.reset();
  render();
}

async function play() {
  activeRun = new AbortController();
  const { signal } = activeRun;
  reset();
  slots.announcement.textContent = '';

  for (const input of checkInInputs) {
    if (!await wait(320, signal)) return;
    if (input.type === 'watch.sample') {
      samples.push(input);
      sourceActivity = summarizeActivity(samples);
      render();
      if (!sourceActivity) continue;
      if (!await routes.send('activity', 1320, signal)) return;
      state = applyCheckInSignal(state, sourceActivity);
    } else {
      sourceCalendar = input;
      render();
      if (!await routes.send('calendar', 1320, signal)) return;
      state = applyCheckInSignal(state, input);
    }
    render();
  }

  if (state.followUp) {
    if (!await routes.send('merge', 1000, signal)) return;
    if (!await routes.send('notification', 1350, signal)) return;
    state = applyCheckInSignal(state, { type: 'workflow.delivered' });
    render();
  }
  activeRun = null;
  slots.announcement.textContent = state.delivered ? 'Claude sent a walk reminder.' : 'Demo complete.';
}

const autoplay = new IntersectionObserver(([entry]) => {
  if (!entry.isIntersecting) {
    activeRun?.abort();
    activeRun = null;
    playedInView = false;
  } else if (!playedInView && entry.intersectionRatio >= 0.25) {
    playedInView = true;
    play();
  }
}, { threshold: [0, 0.25] });

autoplay.observe(demo.querySelector('.proactive-layout'));
render();
