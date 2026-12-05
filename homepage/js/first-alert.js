const usd = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 });

const scenarios = {
  bike: {
    rule: (budget) => 'Bike price of ' + usd.format(budget) + ' or less',
    matches: (sample, budget) => sample.price <= budget,
    samples: [
      { label: 'Used city bike listed for $135', price: 135, alert: 'A used city bike just listed for $135.' },
      { label: 'Used road bike listed for $210', price: 210, alert: 'A used road bike just listed for $210.' },
    ],
  },
  event: {
    rule: () => 'Free event this weekend with registration open',
    matches: (sample) => sample.price === 0 && sample.thisWeekend && sample.registrationOpen,
    samples: [
      { label: 'Free pottery workshop opens registration', price: 0, thisWeekend: true, registrationOpen: true, alert: 'Sign-ups just opened for a free pottery workshop this Saturday.' },
      { label: 'Free pottery workshop has a waiting list', price: 0, thisWeekend: true, registrationOpen: false },
    ],
  },
};

const setup = document.querySelector('#first-alert-form');
const source = setup.elements.source;
const sampleChoice = setup.elements.sample;
const budget = setup.elements.maximum;
const priceField = setup.querySelector('#first-alert-price');
const eventCondition = setup.querySelector('[data-first-alert-condition]');
const testOutput = setup.querySelector('.alert-test-result');
const testResult = setup.querySelector('[data-first-alert-result]');
const testDetail = setup.querySelector('[data-first-alert-detail]');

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

updateSetup();
