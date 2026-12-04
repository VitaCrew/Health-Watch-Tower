const usd = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 });
const defaultBudget = 150;

const scenarios = {
  bike: {
    prompt: '“Tell me when a used bike is listed for $150 or less.”',
    waiting: 'Waiting for a sample listing',
    button: 'Send sample listing',
    rule: (budget) => 'Bike price of ' + usd.format(budget) + ' or less',
    matches: (sample, budget) => sample.price <= budget,
    samples: [
      { label: 'Used city bike listed for $135', price: 135, alert: 'A used city bike just listed for $135.' },
      { label: 'Used road bike listed for $210', price: 210, alert: 'A used road bike just listed for $210.' },
    ],
  },
  event: {
    prompt: '“Tell me when sign-ups open for a free event this weekend.”',
    waiting: 'Waiting for a registration update',
    button: 'Open sample registration',
    rule: () => 'Free event this weekend with registration open',
    matches: (sample) => sample.price === 0 && sample.thisWeekend && sample.registrationOpen,
    samples: [
      { label: 'Free pottery workshop opens registration', price: 0, thisWeekend: true, registrationOpen: true, alert: 'Sign-ups just opened for a free pottery workshop this Saturday.' },
      { label: 'Free pottery workshop has a waiting list', price: 0, thisWeekend: true, registrationOpen: false },
    ],
  },
};

const demo = document.querySelector('#alert-demo');
const scenarioButtons = [...demo.querySelectorAll('[data-alert-scenario]')];
const prompt = demo.querySelector('[data-alert-prompt]');
const send = demo.querySelector('[data-alert-send]');
const update = demo.querySelector('[data-alert-update]');
const decision = demo.querySelector('[data-alert-decision]');
const notification = demo.querySelector('.alert-notification');
const result = demo.querySelector('[data-alert-result]');
const detail = demo.querySelector('[data-alert-detail]');
const status = demo.querySelector('[data-alert-status]');

const setup = document.querySelector('#first-alert-form');
const source = setup.elements.source;
const sampleChoice = setup.elements.sample;
const budget = setup.elements.maximum;
const priceField = setup.querySelector('#first-alert-price');
const eventCondition = setup.querySelector('[data-first-alert-condition]');
const testOutput = setup.querySelector('.alert-test-result');
const testResult = setup.querySelector('[data-first-alert-result]');
const testDetail = setup.querySelector('[data-first-alert-detail]');

let selected = 'bike';

function selectScenario(key) {
  selected = key;
  const scenario = scenarios[key];
  for (const button of scenarioButtons) {
    button.setAttribute('aria-pressed', String(button.dataset.alertScenario === key));
  }
  prompt.textContent = scenario.prompt;
  send.textContent = scenario.button;
  update.textContent = scenario.waiting;
  decision.textContent = scenario.rule(defaultBudget);
  result.textContent = 'No alert yet';
  detail.hidden = true;
  notification.removeAttribute('data-delivered');
  status.textContent = '';
}

for (const button of scenarioButtons) {
  button.addEventListener('click', () => selectScenario(button.dataset.alertScenario));
}

send.addEventListener('click', () => {
  const scenario = scenarios[selected];
  const sample = scenario.samples[0];
  const matches = scenario.matches(sample, defaultBudget);
  update.textContent = sample.label;
  decision.textContent = (matches ? 'Matched · ' : 'Did not match · ') + scenario.rule(defaultBudget);
  result.textContent = matches ? 'Sample alert delivered' : 'No alert';
  detail.textContent = matches ? sample.alert : '';
  detail.hidden = !matches;
  notification.toggleAttribute('data-delivered', matches);
  status.textContent = [update.textContent, decision.textContent, result.textContent, detail.textContent].join('. ');
});

function clearTest() {
  testOutput.removeAttribute('data-outcome');
  testResult.textContent = '';
  testDetail.textContent = '';
}

function updateSetup() {
  const isBike = source.value === 'bike';
  priceField.hidden = !isBike;
  budget.disabled = !isBike;
  eventCondition.hidden = isBike;
  sampleChoice.replaceChildren(...scenarios[source.value].samples.map((sample, index) => new Option(sample.label, index)));
  clearTest();
}

source.addEventListener('change', updateSetup);
setup.addEventListener('input', clearTest);
demo.querySelector('[data-alert-configure]').addEventListener('click', () => {
  source.value = selected;
  updateSetup();
});

setup.addEventListener('submit', (event) => {
  event.preventDefault();
  const scenario = scenarios[source.value];
  const sample = scenario.samples[Number(sampleChoice.value)];
  const maximum = budget.valueAsNumber;
  const matches = scenario.matches(sample, maximum);

  testOutput.dataset.outcome = matches ? 'match' : 'other';
  testResult.textContent = matches ? 'Test alert received in this browser' : 'No alert sent';
  testDetail.textContent = matches ? sample.alert : sample.label + ' · Rule: ' + scenario.rule(maximum) + '.';
});

selectScenario(selected);
updateSetup();
