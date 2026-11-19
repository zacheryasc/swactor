(() => {
  const NODE_CONTROL_ID = 'myelin-fleet-control';
  const NODE_STATUS_ID = 'myelin-node-status';
  const BULK_CONTROL_ID = 'myelin-fleet-bulk-control';
  const CONFIRM_ID = 'myelin-confirm-dialog';
  const STYLE_ID = 'myelin-fleet-control-style';
  const selectedNodes = new Set();
  let lastModel = null;
  let syncing = false;
  let invalidated = false;
  let notifications = null;
  let requests = new AbortController();
  let confirming = false;
  const page = document.getElementById('page');
  if (!page) return;

  function installUi() {
    if (document.getElementById(STYLE_ID)) return;
    const style = document.createElement('style');
    style.id = STYLE_ID;
    style.textContent = `
      .myelin-control { display:flex;align-items:center;flex-wrap:wrap;gap:10px;margin:0 0 12px }
      .myelin-control button { border:1px solid var(--cyan);background:transparent;color:var(--cyan);border-radius:var(--r);padding:6px 10px;font:600 12px var(--mono);cursor:pointer }
      .myelin-control button.danger { border-color:var(--bad);color:var(--bad) }
      .myelin-control button:disabled { cursor:not-allowed;opacity:.55 }
      .myelin-control-message { color:var(--muted);font:12px var(--mono) }
      .myelin-bulk-control { width:fit-content;margin:0 0 12px auto;padding:6px 8px;border:1px solid var(--divider);background:transparent;border-radius:var(--r) }
      .node-card[data-bulk-selected="true"] { border-color:var(--bad);background:var(--selected);box-shadow:inset 3px 0 0 var(--bad) }
      .node-card[data-bulk-killable="true"] { user-select:none }
      .myelin-node-status { display:grid;grid-template-columns:max-content minmax(0,1fr);gap:5px 12px;width:min(720px,100%);margin:0 0 12px;padding:10px 12px;border:1px solid var(--divider);border-radius:var(--r);background:var(--ghost);font:12px/1.45 var(--mono) }
      .myelin-node-status dt { color:var(--muted) }
      .myelin-node-status dd { margin:0;min-width:0;overflow-wrap:anywhere;color:var(--text) }
      .myelin-node-status dd[data-error]:not(:empty) { color:var(--bad) }
      .myelin-confirm { width:min(440px,calc(100vw - 32px));padding:0;color:var(--text);background:var(--panel);border:1px solid var(--bad);border-radius:var(--r);box-shadow:0 18px 60px rgba(0,0,0,.55) }
      .myelin-confirm::backdrop { background:rgba(0,6,12,.78) }
      .myelin-confirm form { display:grid;gap:14px;padding:18px }
      .myelin-confirm h2,.myelin-confirm p { margin:0 }
      .myelin-confirm h2 { color:var(--bad) }
      .myelin-confirm-actions { display:flex;justify-content:flex-end;gap:8px }
      .myelin-confirm button { padding:6px 12px;background:transparent;color:var(--text);border:1px solid var(--border);border-radius:var(--r);cursor:pointer;font:600 13px var(--mono) }
      .myelin-confirm button[value="confirm"] { color:var(--danger-ink);background:var(--danger-fill);border-color:var(--danger-border) }
    `;
    document.head.append(style);
  }

  function confirmTermination(title, message, action) {
    if (confirming) return false;
    confirming = true;
    let dialog = document.getElementById(CONFIRM_ID);
    if (!dialog) {
      dialog = document.createElement('dialog');
      dialog.id = CONFIRM_ID;
      dialog.className = 'myelin-confirm';
      dialog.setAttribute('aria-labelledby', 'myelin-confirm-title');
      dialog.setAttribute('aria-describedby', 'myelin-confirm-message');
      dialog.innerHTML = `<form method="dialog">
        <h2 id="myelin-confirm-title"></h2>
        <p id="myelin-confirm-message"></p>
        <div class="myelin-confirm-actions">
          <button value="cancel" autofocus>Cancel</button>
          <button value="confirm"></button>
        </div>
      </form>`;
      document.body.append(dialog);
    }
    dialog.querySelector('#myelin-confirm-title').textContent = title;
    dialog.querySelector('#myelin-confirm-message').textContent = message;
    dialog.querySelector('[value="confirm"]').textContent = action;
    dialog.returnValue = 'cancel';
    return new Promise(resolve => {
      dialog.addEventListener('close', () => {
        const accepted = dialog.returnValue === 'confirm';
        confirming = false;
        resolve(accepted);
      }, { once: true });
      dialog.showModal();
    });
  }

  function killable(node) {
    return node && !['kill_requested', 'stopping', 'stopped', 'orphan'].includes(node.phase);
  }

  function managedNodes(model) {
    return Array.isArray(model?.nodes) ? model.nodes : [];
  }

  function commandId(logicalNodeId) {
    const identity = globalThis.crypto.randomUUID?.()
      || [...globalThis.crypto.getRandomValues(new Uint32Array(4))]
        .map(word => word.toString(16).padStart(8, '0')).join('');
    return `fleet-kill-${logicalNodeId}-${identity}`;
  }

  async function submitKills(logicalNodeIds) {
    return Promise.all(logicalNodeIds.map(async logicalNodeId => {
      try {
        const response = await fetch(`/api/control/nodes/${logicalNodeId}/kill`, {
          method: 'POST',
          signal: requests.signal,
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ command_id: commandId(logicalNodeId) }),
        });
        if (!response.ok) {
          const body = await response.json().catch(() => ({}));
          throw new Error(body.error || `HTTP ${response.status}`);
        }
        return { logicalNodeId, error: null };
      } catch (error) {
        return { logicalNodeId, error: error.message };
      }
    }));
  }

  function resultMessage(results) {
    const failed = results.filter(result => result.error);
    if (!failed.length) return `Termination accepted for ${results.length} node${results.length === 1 ? '' : 's'}`;
    const accepted = results.length - failed.length;
    const failures = failed.map(result => `${result.logicalNodeId}: ${result.error}`).join('; ');
    return `${accepted} accepted; ${failed.length} failed — ${failures}`;
  }

  function syncFleetControl(model) {
    const page = document.getElementById('page');
    const cards = [...page.querySelectorAll('a.node-card[data-node]')];
    if (!cards.length) {
      document.getElementById(BULK_CONTROL_ID)?.remove();
      return;
    }
    const byId = new Map(managedNodes(model).map(node => [node.logical_node_id, node]));
    for (const logicalNodeId of [...selectedNodes]) {
      if (!killable(byId.get(logicalNodeId))) selectedNodes.delete(logicalNodeId);
    }
    for (const card of cards) {
      const logicalNodeId = Number(card.dataset.node);
      const selectable = card.dataset.origin !== 'orchestrator'
        && Number.isSafeInteger(logicalNodeId)
        && killable(byId.get(logicalNodeId));
      card.dataset.bulkKillable = String(selectable);
      card.dataset.bulkSelected = String(selectable && selectedNodes.has(logicalNodeId));
      card.setAttribute('aria-selected', String(selectable && selectedNodes.has(logicalNodeId)));
      card.title = selectable ? 'Open node; Shift+click to select for termination' : '';
    }

    const count = selectedNodes.size;
    let control = document.getElementById(BULK_CONTROL_ID);
    if (!count) {
      control?.remove();
      return;
    }
    if (!control) {
      control = document.createElement('div');
      control.id = BULK_CONTROL_ID;
      control.className = 'myelin-control myelin-bulk-control';
      control.innerHTML = `<span data-selection></span>
        <button type="button" class="danger" data-action="kill-selected">Terminate selected</button>
        <span class="myelin-control-message" data-message role="status"></span>`;
      page.querySelector('.grid').before(control);
      control.querySelector('[data-action="kill-selected"]').onclick = killSelected;
    }
    control.querySelector('[data-selection]').textContent =
      `${count} worker node${count === 1 ? '' : 's'} selected`;
    const button = control.querySelector('[data-action="kill-selected"]');
    button.disabled = false;
    button.textContent = `Terminate ${count} selected`;
  }


  async function killSelected() {
    const control = document.getElementById(BULK_CONTROL_ID);
    const button = control?.querySelector('[data-action="kill-selected"]');
    const message = control?.querySelector('[data-message]');
    const byId = new Map(managedNodes(lastModel).map(node => [node.logical_node_id, node]));
    const ids = [...selectedNodes].filter(logicalNodeId => killable(byId.get(logicalNodeId)));
    if (!ids.length) return;
    const label = ids.join(', ');
    if (!await confirmTermination(
      `Terminate ${ids.length} managed node${ids.length === 1 ? '' : 's'}?`,
      `Terminate managed node${ids.length === 1 ? '' : 's'} ${label}? Vast.ai contracts are destroyed and billing stops.`,
      `Terminate ${ids.length}`,
    )) return;
    button.disabled = true;
    message.textContent = 'Submitting termination requests…';
    const results = await submitKills(ids);
    for (const result of results) {
      if (!result.error) selectedNodes.delete(result.logicalNodeId);
    }
    message.textContent = resultMessage(results);
    syncFleetControl(lastModel);
  }

  function ensureOrchestratorControl(nodeView, model) {
    const heading = nodeView.querySelector('section.panel > h2');
    if (!heading) return;
    let control = document.getElementById(NODE_CONTROL_ID);
    if (!control) {
      control = document.createElement('div');
      control.id = NODE_CONTROL_ID;
      control.className = 'myelin-control';
      control.innerHTML = `<button type="button" class="danger" data-action="shutdown-all">Shutdown all</button>
        <span class="myelin-control-message" data-message role="status"></span>`;
      heading.after(control);
      control.querySelector('[data-action="shutdown-all"]').onclick = shutdownAll;
    }
    const count = managedNodes(model).filter(killable).length;
    const button = control.querySelector('[data-action="shutdown-all"]');
    button.disabled = count === 0;
    button.textContent = count ? `Shutdown all (${count})` : 'No managed nodes to shut down';
  }

  async function shutdownAll() {
    const control = document.getElementById(NODE_CONTROL_ID);
    const button = control?.querySelector('[data-action="shutdown-all"]');
    const message = control?.querySelector('[data-message]');
    const ids = managedNodes(lastModel).filter(killable).map(node => node.logical_node_id);
    if (!ids.length) return;
    if (!await confirmTermination(
      `Shut down all ${ids.length} managed node${ids.length === 1 ? '' : 's'}?`,
      `This terminates managed nodes ${ids.join(', ')}. Vast.ai contracts are destroyed and billing stops.`,
      'Shutdown all',
    )) return;
    button.disabled = true;
    message.textContent = 'Submitting termination requests…';
    const results = await submitKills(ids);
    message.textContent = resultMessage(results);
  }





  function syncManagedNodeControl(nodeView, model, logicalNodeId) {
    const node = managedNodes(model).find(candidate => candidate.logical_node_id === logicalNodeId);
    if (!node) return;

    const heading = nodeView.querySelector('section.panel > h2');
    if (!heading) return;
    let control = document.getElementById(NODE_CONTROL_ID);
    if (!control) {
      control = document.createElement('div');
      control.id = NODE_CONTROL_ID;
      control.className = 'myelin-control';
      control.innerHTML = `<button type="button" class="danger" data-action="kill">Kill</button>
        <span class="myelin-control-message" data-message role="status"></span>`;
      heading.after(control);
    }

    const killButton = control.querySelector('[data-action="kill"]');
    const message = control.querySelector('[data-message]');
    const terminal = node.phase === 'stopped' || node.phase === 'orphan';
    const pending = node.phase === 'kill_requested' || node.phase === 'stopping';
    killButton.hidden = terminal;
    killButton.disabled = pending;
    killButton.textContent = pending ? 'Kill requested' : 'Kill';
    message.textContent = `managed node ${logicalNodeId}: ${node.phase}`;
    let status = document.getElementById(NODE_STATUS_ID);
    if (!status) {
      status = document.createElement('dl');
      status.id = NODE_STATUS_ID;
      status.className = 'myelin-node-status';
      status.innerHTML = `<dt>Phase</dt><dd data-phase></dd>
        <dt>Offer</dt><dd data-offer></dd>
        <dt>Provider ref</dt><dd data-provider-ref></dd>
        <dt>Error</dt><dd data-error></dd>`;
      control.after(status);
    }
    status.querySelector('[data-phase]').textContent = node.phase || 'unknown';
    status.querySelector('[data-offer]').textContent = node.selected_offer_id ?? '—';
    status.querySelector('[data-provider-ref]').textContent = node.provider_ref || 'not created';
    status.querySelector('[data-error]').textContent = node.last_error || '';

    killButton.onclick = async () => {
      if (!await confirmTermination(
        'Terminate managed node?',
        `Terminate managed node ${logicalNodeId}? Vast.ai contracts are destroyed and billing stops.`,
        'Terminate node',
      )) return;
      killButton.disabled = true;
      message.textContent = 'Submitting kill…';
      const [result] = await submitKills([logicalNodeId]);
      message.textContent = result.error ? result.error : 'Kill accepted';
      if (result.error) killButton.disabled = false;
    };
  }

  function renderControl() {
    if (!lastModel) return;
    const nodeView = document.querySelector('.node-view[data-node]');
    if (!nodeView) {
      syncFleetControl(lastModel);
      return;
    }
    if (nodeView.dataset.origin === 'orchestrator') {
      ensureOrchestratorControl(nodeView, lastModel);
      return;
    }
    const rawNodeId = nodeView.dataset.node || '';
    if (/^\d+$/.test(rawNodeId)) syncManagedNodeControl(nodeView, lastModel, Number(rawNodeId));
  }

  function connectionError(error) {
    for (const message of page.querySelectorAll('.myelin-control [data-message]')) {
      message.textContent = error;
    }
  }

  async function syncControl() {
    invalidated = true;
    if (syncing || requests.signal.aborted) return;
    syncing = true;
    invalidated = false;
    const signal = requests.signal;
    try {
      const response = await fetch('/api/control/fleet', { cache: 'no-store', signal });
      if (!response.ok) throw new Error(`Fleet status unavailable: HTTP ${response.status}`);
      const model = (await response.json()).FleetStatus;
      if (signal.aborted) return;
      lastModel = model;
      window.dispatchEvent(new CustomEvent('dashboard-hardware-source', {
        detail: { source: model?.provider?.provisioning_mode === 'mock' ? 'orchestrator' : 'node' },
      }));
      renderControl();
    } catch (error) {
      if (!signal.aborted) connectionError(error.message);
    } finally {
      syncing = false;
      if (invalidated && !requests.signal.aborted) syncControl();
    }
  }

  function subscribe() {
    if (notifications || requests.signal.aborted) return;
    const source = new EventSource('/api/control/notifications');
    notifications = source;
    source.addEventListener('control-change', () => {
      if (notifications === source) syncControl();
    });
    source.onerror = () => {
      // Reconnect only after a concrete browser/user event, never by retry cadence.
      source.close();
      if (notifications !== source) return;
      notifications = null;
      connectionError('Control updates disconnected; focus this page to reconnect.');
    };
  }

  installUi();
  page.addEventListener('click', event => {
    const card = event.target.closest('a.node-card[data-node]');
    if (!card || !page.contains(card) || !event.shiftKey) return;
    const logicalNodeId = Number(card.dataset.node);
    const node = managedNodes(lastModel).find(candidate => candidate.logical_node_id === logicalNodeId);
    const selectable = card.dataset.origin !== 'orchestrator'
      && Number.isSafeInteger(logicalNodeId)
      && killable(node);
    if (!selectable) return;
    event.preventDefault();
    if (selectedNodes.has(logicalNodeId)) selectedNodes.delete(logicalNodeId);
    else selectedNodes.add(logicalNodeId);
    syncFleetControl(lastModel);
  });
  const dashboardObserver = new MutationObserver(mutations => {
    const dashboardChanged = mutations.some(mutation => {
      const element = mutation.target.nodeType === Node.ELEMENT_NODE
        ? mutation.target
        : mutation.target.parentElement;
      return !element?.closest(
        `#${NODE_CONTROL_ID}, #${NODE_STATUS_ID}, #${BULK_CONTROL_ID}`,
      );
    });
    if (dashboardChanged) renderControl();
  });
  function resume() {
    if (requests.signal.aborted) requests = new AbortController();
    dashboardObserver.observe(page, { childList: true, subtree: true });
    subscribe();
  }
  window.addEventListener('pagehide', () => {
    notifications?.close();
    notifications = null;
    requests.abort();
    dashboardObserver.disconnect();
  });
  window.addEventListener('pageshow', resume);
  window.addEventListener('online', subscribe);
  window.addEventListener('focus', subscribe);
  resume();
})();
