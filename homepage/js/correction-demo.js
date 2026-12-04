const demo = document.querySelector('[data-correction-stage]');

const stages = ['initial', 'record', 'goal', 'cancelled'];
const cues = [
  { stage: 'record', at: 650 },
  { stage: 'goal', at: 1620 },
  { stage: 'cancelled', at: 2670 },
];
const motion = matchMedia('(prefers-reduced-motion: reduce)');
const states = [...demo.querySelectorAll('[data-correction-from], [data-correction-until]')];
const announcement = demo.querySelector('[role="status"]');
let timers = [];
let playedInView = false;

function render(stage) {
  const index = stages.indexOf(stage);
  demo.dataset.correctionStage = stage;
  for (const element of states) {
    const { correctionFrom, correctionUntil } = element.dataset;
    const start = correctionFrom ? stages.indexOf(correctionFrom) : 0;
    const end = correctionUntil ? stages.indexOf(correctionUntil) : stages.length;
    element.hidden = index < start || index >= end;
  }
  announcement.textContent = stage === 'cancelled'
    ? 'Study record corrected to 45 minutes. Goal met. The worker confirmed cancellation of the follow-up.'
    : '';
}

function clearPlayback() {
  timers.forEach((timer) => clearTimeout(timer));
  timers = [];
}

function play() {
  clearPlayback();
  if (motion.matches) {
    render('cancelled');
    return;
  }
  render('initial');
  timers = cues.map(({ stage, at }) => setTimeout(() => {
    if (motion.matches) {
      clearPlayback();
      render('cancelled');
      return;
    }
    render(stage);
  }, at));
}

const observer = new IntersectionObserver(([entry]) => {
  if (!entry.isIntersecting) {
    clearPlayback();
    playedInView = false;
  } else if (entry.intersectionRatio >= 0.3 && !playedInView) {
    playedInView = true;
    play();
  }
}, { threshold: [0, 0.3] });

if (!motion.matches) render('initial');
observer.observe(demo);
