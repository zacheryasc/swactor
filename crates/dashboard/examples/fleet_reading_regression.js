// Evaluate this async expression in a real browser on fuzz_browser_smoke's fleet
// URL. Uses the served UI and live HTTP polls; never substitutes response data.
(async () => {
  const assert = (condition, message) => { if (!condition) throw new Error(message); };
  const waitFor = async (read, message) => {
    const deadline = performance.now() + 15000;
    while (performance.now() < deadline) {
      const value = read();
      if (value) return value;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    throw new Error(message);
  };
  const card = await waitFor(() => document.querySelector('a.node-card[data-node="browser-node"]'), 'Smoke fleet card missing');
  const cardTitle = card.querySelector('[data-node-title]');
  assert(cardTitle.firstChild.textContent.trim() === 'browser-smoke', 'Stream label must be the primary card title');
  assert(cardTitle.title === 'browser-node', 'Card title must expose full identity secondarily');
  card.click();
  const taskButton = await waitFor(() => document.querySelector('[data-task="client"]'), 'Client task entry missing');
  const nodeTitle = document.querySelector('.node-view [data-node-title]');
  assert(nodeTitle.textContent === 'browser-smoke', 'Node title must use the chosen label');
  assert(nodeTitle.title === 'browser-node', 'Node identity missing from title');
  taskButton.click();
  const dossier = await waitFor(() => document.querySelector('[data-task-detail="client"]'), 'Client dossier missing');
  const ancestors = ['.node-view', '.layout', '#dossier-slot', '#roster-filter'].map(selector => [selector, document.querySelector(selector)]);
  const disclosures = [...dossier.querySelectorAll(':scope > details')];
  for (const details of disclosures) details.querySelector('summary').click();
  const summary = dossier.querySelector('[data-key="task-semantics"] > summary');
  summary.focus({preventScroll: true});
  const text = summary.firstChild;
  const selection = window.getSelection();
  selection.setBaseAndExtent(text, 0, text, text.length);
  const selectedText = selection.toString();
  dossier.scrollTop = Math.min(160, dossier.scrollHeight - dossier.clientHeight);
  assert(dossier.scrollTop > 0, 'Use a browser viewport short enough to scroll the open dossier');
  const scrollTop = dossier.scrollTop;
  const sequence = () => Number(dossier.querySelector('[data-sample-seq]').dataset.sampleSeq);
  const firstSeq = sequence();
  const firstCounters = dossier.querySelector('[data-key="task-counters"]').textContent;
  await waitFor(() => sequence() >= firstSeq + 2, 'Detail polling stopped while reading');
  assert(document.querySelector('[data-task-detail="client"]') === dossier, 'Polling replaced the dossier node');
  for (const [selector, element] of ancestors) assert(document.querySelector(selector) === element, `Polling replaced ${selector}`);
  assert(disclosures.every(details => details.isConnected && details.open), 'Polling lost disclosure state');
  assert(document.activeElement === summary, 'Polling lost focus');
  assert(selection.anchorNode === text && selection.toString() === selectedText, 'Polling lost text selection');
  assert(Math.abs(dossier.scrollTop - scrollTop) <= 1, 'Polling changed dossier scroll position');
  assert(dossier.querySelector('[data-key="task-counters"]').textContent !== firstCounters, 'Counters did not update with live samples');
  assert(!dossier.querySelector('pre'), 'Raw JSON returned to the primary task UI');
  // Filtering previously rebuilt the entire node view, not just the roster.
  const filter = document.querySelector('#roster-filter');
  filter.value = 'BrowserProbe';
  filter.dispatchEvent(new Event('input', {bubbles: true}));
  assert(document.querySelector('[data-task-detail="client"]') === dossier, 'Filtering replaced the open dossier');
  assert(disclosures.every(details => details.open), 'Filtering lost disclosure state');
  document.querySelector('#dossier-close').click();
  assert(!document.querySelector('.dossier'), 'Close did not remove the dossier');
  taskButton.click();
  await waitFor(() => document.querySelector('[data-task-detail="client"]'), 'Reopening the dossier did not resume detail polling');
  return {passed: true, samplesObserved: sequence() - firstSeq, checks: ['label-first titles', 'stable DOM', 'live counters', 'scroll', 'selection', 'focus', 'disclosures', 'filter', 'close/reopen']};
})()
