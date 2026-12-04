import { lifeConnectionGuide, lifeRoutes, lifeSourceGroups } from './life-sources.js';

const dialog = document.querySelector('#life-setup');
const progress = document.querySelector('#life-progress');
const title = document.querySelector('#life-setup-title');
const description = document.querySelector('#life-description');
const content = document.querySelector('#life-content');
const back = document.querySelector('#life-back');
const next = document.querySelector('#life-next');
const status = document.querySelector('#life-status');
const fallback = document.querySelector('#life-copy-fallback');
const promptField = document.querySelector('#life-prompt');

const picked = new Map();
const customSources = [];
let extraEvents = '';
let step = 0;

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function externalLink(text, href) {
  const link = element('a', text, 'client-guide');
  link.href = href;
  link.target = '_blank';
  link.rel = 'noopener';
  return link;
}

function choice(text, checked, change) {
  const label = element('label', '', 'life-choice');
  const input = element('input');
  input.type = 'checkbox';
  input.checked = checked;
  input.addEventListener('change', () => change(input.checked));
  label.append(input, element('span', text));
  return label;
}

function fieldGroup(name) {
  const group = element('fieldset', '', 'life-group');
  group.append(element('legend', name));
  return group;
}

function updateSourceCount() {
  next.disabled = picked.size === 0;
  status.textContent = `${picked.size} selected`;
}

async function copyText(text) {
  try {
    await navigator.clipboard.writeText(text);
    status.textContent = 'Prompt copied.';
    fallback.hidden = true;
  } catch {
    promptField.value = text;
    fallback.hidden = false;
    promptField.focus();
    promptField.select();
    status.textContent = 'Select and copy the prompt.';
  }
}

function renderSources() {
  const search = element('input');
  search.type = 'search';
  search.placeholder = 'Search apps and devices';
  search.setAttribute('aria-label', 'Search apps and devices');
  const list = element('div', '', 'life-source-groups');

  function updateList() {
    const filter = search.value.trim().toLocaleLowerCase();
    const groups = [...lifeSourceGroups, { title: 'Your other sources', sources: customSources }];
    list.replaceChildren();
    for (const { title: groupName, sources } of groups) {
      const matches = sources.filter((source) => source.name.toLocaleLowerCase().includes(filter));
      if (!matches.length) continue;
      const group = fieldGroup(groupName);
      const choices = element('div', '', 'life-choices');
      for (const source of matches) {
        choices.append(choice(source.name, picked.has(source.name), (checked) => {
          if (checked) picked.set(source.name, { source, events: new Set() });
          else picked.delete(source.name);
          updateSourceCount();
        }));
      }
      group.append(choices);
      list.append(group);
    }
    if (!list.children.length) list.append(element('p', 'No matching sources. You can add one below.'));
  }

  const customForm = element('form', '', 'life-custom');
  const nameField = element('input');
  nameField.placeholder = 'Another app, device, or feed';
  nameField.setAttribute('aria-label', 'Another app, device, or feed');
  nameField.required = true;
  nameField.maxLength = 80;
  const add = element('button', 'Add source', 'btn btn-ghost');
  add.type = 'submit';
  customForm.append(nameField, add);
  customForm.addEventListener('submit', (event) => {
    event.preventDefault();
    const name = nameField.value.trim();
    if (!name) return;
    const knownSources = [...lifeSourceGroups.flatMap(({ sources }) => sources), ...customSources];
    let source = knownSources.find((item) => item.name.toLocaleLowerCase() === name.toLocaleLowerCase());
    if (!source) {
      source = { name, route: 'custom', events: [], instructions: 'Identify an official API, export, or device protocol and confirm which events it exposes before setting up a collector.' };
      customSources.push(source);
    }
    if (!picked.has(source.name)) picked.set(source.name, { source, events: new Set() });
    nameField.value = '';
    search.value = '';
    updateList();
    updateSourceCount();
  });

  const ask = element('button', 'Copy AI interview prompt', 'life-text-button');
  ask.type = 'button';
  ask.addEventListener('click', () => copyText(`Interview me to set up Super Planet, one question at a time. Ask which moments I want my AI to remember, then which apps, devices, and streaming services I use. Research official APIs, exports, and device protocols for those sources. Recommend a first source with the smallest useful data scope. Identify which paths require an external collector or file normalization. Use ${lifeConnectionGuide} for Super Planet. Present the plan before requesting access or writing records.`));

  search.addEventListener('input', updateList);
  content.append(search, list, customForm, ask);
  updateList();
  updateSourceCount();
}

function renderEvents() {
  for (const { source, events } of picked.values()) {
    const group = fieldGroup(source.name);
    const choices = element('div', '', 'life-choices');
    for (const event of source.events) {
      choices.append(choice(event, events.has(event), (checked) => {
        if (checked) events.add(event);
        else events.delete(event);
      }));
    }
    if (source.events.length) group.append(choices);
    else group.append(element('p', 'Use the field below to describe what to research for this source.'));
    content.append(group);
  }
  const extraLabel = element('label', 'Other events you want to capture', 'life-extra');
  const extra = element('textarea');
  extra.placeholder = 'For example, when the front door unlocks';
  extra.maxLength = 300;
  extra.value = extraEvents;
  extra.addEventListener('input', () => { extraEvents = extra.value; });
  extraLabel.append(extra);
  content.append(extraLabel);
}

function selectedSourcesText() {
  return [...picked.values()].map(({ source, events }) => {
    const route = lifeRoutes[source.route];
    return `- ${source.name} (${route.label}): ${[...events].join(', ') || 'Ask me which events to include'}. ${source.instructions} Setup: ${route.url}${source.providerGuide ? ` Provider guide: ${source.providerGuide}` : ''}`;
  }).join('\n');
}

function renderPlan() {
  for (const { source, events } of picked.values()) {
    const route = lifeRoutes[source.route];
    const card = element('article', '', 'life-plan-card');
    const header = element('div', '', 'life-plan-heading');
    header.append(element('h3', source.name), element('span', route.label));
    const chosen = [...events].join(' · ') || 'Confirm the events before connecting.';
    card.append(header, element('p', chosen, 'life-plan-events'), element('p', source.instructions));
    const links = element('div', '', 'life-plan-links');
    links.append(externalLink(route.action, route.url));
    if (source.providerGuide) links.append(externalLink('Provider docs', source.providerGuide));
    card.append(links);
    content.append(card);
  }
  if (extraEvents.trim()) content.append(element('p', `Other events to research: ${extraEvents.trim()}`));
}

const steps = [
  { title: 'What do you use?', description: 'Pick the sources you want to bring in. You can add one that’s missing.', action: 'Continue', render: renderSources },
  { title: 'What should your AI remember?', description: 'Choose the events and measurements that are useful to you.', action: 'See connection plan', render: renderEvents },
  { title: 'Your connection plan', description: 'Use the setup links for each source, or hand this plan to your AI.', action: 'Copy setup prompt', render: renderPlan },
];

function renderStep() {
  const current = steps[step];
  progress.textContent = `Step ${step + 1} of ${steps.length}`;
  title.textContent = current.title;
  description.textContent = current.description;
  next.textContent = current.action;
  next.disabled = false;
  back.hidden = step === 0;
  fallback.hidden = true;
  status.textContent = '';
  content.replaceChildren();
  current.render();
  content.scrollTop = 0;
}

document.querySelector('#start-life-setup').addEventListener('click', () => {
  renderStep();
  dialog.showModal();
  title.focus();
});

back.addEventListener('click', () => {
  step -= 1;
  renderStep();
  title.focus();
});

next.addEventListener('click', () => {
  if (step < steps.length - 1) {
    step += 1;
    renderStep();
    title.focus();
    return;
  }

  const notes = extraEvents.trim() ? `\nOther events to research: ${extraEvents.trim()}` : '';
  copyText(`Help me connect these sources to my Super Planet timeline.\n\n${selectedSourcesText()}${notes}\n\nStart with one source. Ask me which Super Planet deployment and domain to use. For custom sources, verify the official API, export, or protocol and available fields before proposing a route. Use the smallest scopes and ask before granting access or writing records. Normalize the selected fields, keep stable source IDs and event keys, and confirm one saved record through my authorized MCP session. Super Planet authorization guide: ${lifeConnectionGuide}`);
});
