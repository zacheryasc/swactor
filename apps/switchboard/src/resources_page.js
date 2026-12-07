import {readExec} from './resources-exec.mjs';

(() => {

  const element = name => document.getElementById(`resources-${name}`);
  const text = (name, value) => { element(name).textContent = value; };
  const authority = '/api/switchboard/authorization';
  const members = '/api/switchboard/machine/members';
  const nodeId = /^[0-9a-f]{64}$/;
  const instanceId = /^[0-9a-f]{32}$/;
  const decimal = /^(0|[1-9][0-9]*)$/;
  const maxBytes = 9223372036854775807n;
  const workspaceSizeError = 'Enter workspace bytes as a whole decimal number of at least 67108864 (64 MiB), in multiples of 4096.';
  const revisionFields = ['epoch', 'state', 'host', 'snapshot_seq'];
  const highWater = new Map();
  let csrf = null, authAvailable = false, authorizing = true;
  let node = null, generation = 0, operation = null, current = null, resolution = null;
  const createKey = 'switchboard.resources.pending-create.v1';
  let pendingCreate = restoreCreate(), createJob = null, offerDirty = false;
  let selectedId = null, instance = null, instanceJob = null, poll = null, execJob = null, instanceStale = false;
  let visit = null, nextVisit = null;

  class HttpError extends Error {
    constructor(response, data) {
      super(data?.detail || `HTTP ${response.status}`);
      this.status = response.status;
      this.code = data?.code;
      this.revision = data?.revision;
    }
  }
  class SnapshotConflict extends Error {}

  function send(path, {method = 'GET', body, headers = {}, signal} = {}) {
    return fetch(path, {
      method, signal, cache: 'no-store', credentials: 'same-origin',
      headers: body === undefined ? headers : {'Content-Type': 'application/json', ...headers},
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  }

  async function decodeReply(response) {
    const data = response.headers.get('Content-Type')?.includes('application/json')
      ? await response.json() : {detail: await response.text()};
    if (!response.ok) throw new HttpError(response, data);
    return data;
  }

  async function request(path, options) {
    return decodeReply(await send(path, options));
  }

  function controls() {
    element('authorize').disabled = authorizing || !authAvailable || !!csrf;
    element('member').disabled = !csrf || element('member').options.length === 1;
    element('verify-fields').disabled = !csrf;
    element('refresh').disabled = element('load').disabled = !csrf || !node || !!operation || !!resolution;
    for (const action of ['reread', 'reload']) {
      element(action).hidden = resolution !== action;
      element(action).disabled = !csrf || !node || !!operation;
    }
    element('offer-fields').disabled = !csrf || !current || !!operation || !!resolution;
    lifecycleControls();
  }

  function showError(name, message = '') {
    text(name, message);
    element(name).hidden = !message;
  }

  function discardResources() {
    current = null;
    element('snapshot').hidden = true;
  }

  function discardSnapshot() {
    discardResources();
    staleInstance();
  }

  function invalidateResourceReads(keep = null) {
    // Retire the job identities before aborting: an older reply must not
    // publish even if it was already buffered. Leave in-flight mutations
    // owned by their handlers; those may already have committed.
    if (operation && operation !== keep && !operation.savingOffer) {
      const job = operation;
      operation = null;
      job.controller.abort();
    }
    discardResources();
  }

  function invalidateMemberReads(keep = null) {
    invalidateResourceReads(keep);
    clearTimeout(poll);
    if (instanceJob && instanceJob !== keep && !instanceJob.terminating) {
      const job = instanceJob;
      instanceJob = null;
      job.controller.abort();
      if (!instance) text('instance-status', 'Instance status unconfirmed. Inspect again.');
    }
    staleInstance();
  }

  // A resource snapshot is the currency check for anything the page wants to
  // act on. Without a current one, a phase read earlier may describe an
  // instance the member has already released, so the row becomes explicitly
  // unconfirmed and its actions stay disabled until a fresh Instance read.
  function staleInstance() {
    if (!instance) return;
    instanceStale = true;
    element('instance-details').hidden = true;
    element('terminate-confirm').checked = false;
    text('instance-status', `Phase: ${phases[instance.phase]} · not confirmed by a current resource snapshot; inspect again`);
    if (!instanceJob) lifecycleControls();
  }

  function expired(error, keep = null) {
    if (error.status !== 401 && !(error.status === 403 && error.message === 'CSRF token required')) return false;
    csrf = null;
    invalidateMemberReads(keep);
    instance = null;
    element('instance-details').hidden = true;
    if (selectedId) text('instance-status', 'Instance status unavailable until you authorize again.');
    text('auth-status', 'Browser session expired or changed. Authorize again.');
    return true;
  }

  async function inventory(token, signal) {
    const select = element('member');
    select.options.length = 1;
    text('inventory-status', 'Loading pinned members…');
    try {
      const {members: rows} = await request(members, {signal});
      if (signal.aborted || csrf !== token) return;
      for (const {node: id, name} of rows) {
        if (!nodeId.test(id) || [...select.options].some(option => option.value === id)) continue;
        select.add(new Option(name ? `${name} — ${id}` : id, id));
      }
      select.value = [...select.options].some(option => option.value === node) ? node : '';
      text('inventory-status', select.options.length > 1 ? '' : 'No pinned members. You can use a verified full node ID.');
    } catch (error) {
      if (signal.aborted || csrf !== token) return;
      if (expired(error)) text('inventory-status', '');
      else text('inventory-status', `Pinned members unavailable: ${error.message}. You can use a verified full node ID.`);
    } finally {
      controls();
    }
  }

  async function authorize(explicit, signal) {
    authorizing = true;
    controls();
    try {
      const data = await request(authority, explicit
        ? {method: 'POST', body: {}, headers: {'X-Switchboard-Authorize': '1'}} : {signal});
      if (signal?.aborted) return;
      authAvailable = explicit || data.available === true;
      csrf = data.authorized ? data.csrf_token : null;
      text('auth-status', csrf ? 'Browser authorized on the local operator dashboard.' : authAvailable
        ? 'Authorize this browser on the local operator dashboard.' : 'Resources requires the local operator dashboard.');
      if (csrf && visit) void inventory(csrf, visit);
    } catch (error) {
      if (!signal?.aborted) text('auth-status', `Browser authorization unavailable: ${error.message}`);
    } finally {
      authorizing = false;
      controls();
    }
  }

  function selectNode(id) {
    if (id === node) return;
    generation++;
    operation?.controller.abort();
    operation = null;
    resolution = null;
    node = id;
    discardSnapshot();
    selectInstance(null);
    text('create-status', '');
    showError('offer-error');
    text('selected-node', node || '');
    element('selection').hidden = !node;
    element('setup').open = false;
    text('status', node ? 'Select Load to read this member’s resources.' : 'Select a pinned member or use a verified full node ID.');
    controls();
  }

  function begin(message, savingOffer = false) {
    const job = {node, generation, savingOffer, controller: new AbortController()};
    operation = job;
    text('status', message);
    controls();
    return job;
  }
  const isCurrent = job => operation === job && generation === job.generation;
  function finish(job) {
    if (!isCurrent(job)) return;
    operation = null;
    controls();
  }
  const path = (job, suffix) => `${members}/${job.node}/${suffix}`;
  async function get(job, suffix) {
    // A multi-page read (including a post-mutation confirmation) can span a
    // visibility change. Pause it, not the mutation; resume only GETs.
    for (;;) {
      job.controller.signal.throwIfAborted();
      if (!visit) {
        await (nextVisit ??= Promise.withResolvers()).promise;
        continue;
      }
      const visible = visit;
      try {
        return await request(path(job, suffix), {signal: AbortSignal.any([job.controller.signal, visible])});
      } catch (error) {
        if (!visible.aborted || job.controller.signal.aborted) throw error;
      }
    }
  }
  const mutate = (job, suffix, method, body) => request(path(job, suffix), {
    method, body, signal: job.controller.signal, headers: {'X-Switchboard-CSRF': csrf},
  });

  function counter(value) {
    if (typeof value !== 'string' || !decimal.test(value)) throw new Error('Invalid decimal value from the member');
    return BigInt(value);
  }
  const storeKey = (id, store) => `${id}.${store}`;

  function observe(summary) {
    const key = storeKey(summary.node, summary.revision.store);
    const previous = highWater.get(key);
    const instanceStatus = summary.offer_revision === undefined;
    const {epoch, state, host, snapshot_seq} = summary.revision;
    const next = {epoch: counter(epoch), state: counter(state), snapshot_seq: counter(snapshot_seq)};
    next.offer = instanceStatus ? previous?.offer ?? 0n : counter(summary.offer_revision);
    next.host = instanceStatus
      ? next.epoch === previous?.epoch ? previous.host : 0n
      : counter(host);
    // State and offer revisions are durable; host and live sequence restart with a new owner epoch.
    if (previous && (next.offer < previous.offer || next.state < previous.state || next.epoch < previous.epoch ||
      (next.epoch === previous.epoch && (next.host < previous.host || next.snapshot_seq < previous.snapshot_seq)))) {
      throw new SnapshotConflict('The member returned an older source revision.');
    }
    highWater.set(key, next);
  }

  function rememberOffer(view, revision) {
    const key = storeKey(view.node, view.revision.store);
    const previous = highWater.get(key);
    const offer = counter(revision);
    if (offer > previous.offer) highWater.set(key, {...previous, offer});
  }

  async function snapshot(job, expectedStore) {
    const summary = await get(job, 'resources');
    if (!isCurrent(job)) return null;
    if (summary.node !== job.node || summary.page?.kind !== 'summary' || !summary.snapshot) {
      throw new SnapshotConflict('The resource summary did not match the selected member.');
    }
    if (expectedStore !== undefined && summary.revision.store !== expectedStore) {
      throw new SnapshotConflict('The member changed stores after saving the offer.');
    }
    observe(summary);
    const pages = {topology: [], offered: [], held: []};
    for (const section of ['topology', 'offered', 'held']) {
      // The server has no topology page until readiness supplies verified capacity.
      if (section === 'topology' && summary.page.capacity === null) continue;
      const query = new URLSearchParams({section, at: summary.snapshot});
      const pagination = section === 'held' ? 'after' : 'offset';
      while (true) {
        const page = await get(job, `resources?${query}`);
        if (!isCurrent(job)) return null;
        if (page.node !== job.node || page.snapshot !== summary.snapshot || page.offer_revision !== summary.offer_revision ||
            page.page?.kind !== section || page.revision.store !== summary.revision.store ||
            revisionFields.some(field => page.revision[field] !== summary.revision[field])) {
          throw new SnapshotConflict('Resource pages did not match the summary snapshot.');
        }
        const {cores, instance, next} = page.page;
        if (section === 'held') {
          if (instance) {
            if (instance.node !== job.node) throw new SnapshotConflict('A held allocation did not match the selected member.');
            pages.held.push(instance);
          }
        } else {
          for (const core of cores) pages[section].push(core);
        }
        if (next === null) break;
        query.set(pagination, next);
      }
    }
    return {...summary, ...pages};
  }

  const unavailable = 'Unavailable';
  const samePool = (a, b) => !!a && !!b && a.uuid === b.uuid && a.inode === b.inode;
  const poolText = pool => pool ? `${pool.uuid} (inode ${pool.inode})` : 'None';
  const coreKey = core => [core.package ?? 'none', core.die ?? 'none', core.core, ...core.siblings].join('-');
  const coreText = core => `Package ${core.package ?? '—'}, die ${core.die ?? '—'}, core ${core.core} · Linux CPUs [${core.siblings.join(', ')}]`;
  const min = (a, b) => a < b ? a : b;
  const bytes = value => `${value} bytes`;
  const phases = {pending: 'Pending', running: 'Running', shutting_down: 'Shutting down', terminated: 'Terminated'};

  function listItem(content, tag = 'li') {
    const item = document.createElement(tag);
    item.textContent = content;
    return item;
  }

  function allocationDetails(row) {
    const info = document.createDocumentFragment();
    info.append(listItem(`Rootfs ${row.rootfs} (generation ${row.rootfs_generation}); RAM ${bytes(row.ram)}; workspace ${bytes(row.workspace)}; PID limit ${row.pid_limit}.`, 'div'),
      listItem(`Workspace pool: ${poolText(row.pool)}`, 'div'));
    const groups = document.createElement('ul');
    for (const core of row.cores) groups.append(listItem(coreText(core)));
    info.append(groups);
    if (row.startup_error) info.append(listItem(`Startup: ${row.startup_error}`, 'div'));
    if (row.cleanup_error) {
      const label = row.phase === 'terminated' ? 'Previous cleanup' : 'Cleanup';
      info.append(listItem(`${label}: ${row.cleanup_error}`, 'div'));
    }
    if (row.exec_busy) info.append(listItem('Exec busy', 'div'));
    if (row.worker_lost) info.append(listItem('Worker lost', 'div'));
    return info;
  }

  function render(view) {
    const {capacity, readiness, recovery, offered_ram, offered_workspace, offered_pool} = view.page;
    const readyLabels = {ready: 'Ready', probing: 'Probing', unready: 'Unready'};
    const recoveryLabels = {fenced: 'Fenced', awaiting_fence: 'Awaiting fence', failed: 'Fence failed'};
    text('readiness', `Readiness: ${readyLabels[readiness.kind]}${readiness.detail ? ` — ${readiness.detail}` : ''}`);
    text('recovery', `Recovery: ${recoveryLabels[recovery.kind]}${recovery.detail ? ` — ${recovery.detail}` : ''}`);
    if (readiness.kind === 'unready' || recovery.kind === 'failed') element('setup').open = true;
    text('host-capacity', capacity ? `Host limits: RAM ${bytes(capacity.ram)}; workspace administrative limit ${bytes(capacity.workspace_limit)}; workspace filesystem ceiling ${bytes(capacity.workspace_ceiling)}; memory page size ${bytes(capacity.page_size)}.` : 'Host limits unavailable.');
    const offerPoolMismatch = !!(capacity && offered_pool && !samePool(capacity.pool, offered_pool));
    const heldPoolMismatch = !!(capacity && view.held.some(row => !samePool(capacity.pool, row.pool)));
    text('pools', `Verified workspace pool: ${capacity ? poolText(capacity.pool) : unavailable}. Offered pool: ${poolText(offered_pool)}.${offerPoolMismatch ? ' The offered pool no longer matches. Clear the offer before creating a new one for the verified pool.' : ''}${heldPoolMismatch ? ' Held allocations belong to a different pool; workspace admission is unavailable.' : ''}`);
    const rootfs = capacity?.rootfs;
    element('rootfs').replaceChildren(...(rootfs?.length ? rootfs : [rootfs ? 'None registered' : unavailable]).map(id => listItem(id)));
    const rootfsInput = element('create-rootfs');
    const selectedRootfs = rootfsInput.value;
    rootfsInput.replaceChildren(...(rootfs ?? []).map(id => new Option(id, id)));
    if (rootfs?.includes(selectedRootfs)) rootfsInput.value = selectedRootfs;

    text('configured-ram', offered_ram);
    text('configured-workspace', offered_workspace);
    const effective = capacity && !offerPoolMismatch;
    text('effective-ram', effective ? min(counter(offered_ram), counter(capacity.ram)) : unavailable);
    text('effective-workspace', effective
      ? min(counter(offered_workspace), min(counter(capacity.workspace_limit), counter(capacity.workspace_ceiling))) : unavailable);
    const heldCpus = new Set();
    let heldRam = 0n, heldWorkspace = 0n;
    const held = document.createDocumentFragment();
    for (const row of view.held) {
      heldRam += counter(row.ram);
      heldWorkspace += counter(row.workspace);
      const entry = listItem('');
      entry.id = `resources-held-${row.id}`;
      entry.append(listItem(`Instance ${row.id} — ${phases[row.phase]}`, 'strong'), allocationDetails(row));
      for (const core of row.cores) for (const cpu of core.siblings) heldCpus.add(cpu);
      const inspect = listItem('Inspect instance', 'button');
      inspect.type = 'button';
      inspect.setAttribute('aria-label', `Inspect instance ${row.id}`);
      inspect.addEventListener('click', () => selectInstance(row.id));
      entry.append(inspect);
      held.append(entry);
    }
    text('held-ram', heldRam);
    text('held-workspace', heldWorkspace);
    element('held').replaceChildren(view.held.length ? held : listItem('No held allocations.'));
    showError('held-notice');

    text('offer-revision', view.offer_revision);
    const {store, epoch, state, host, snapshot_seq} = view.revision;
    text('source', `Store ${store} · Owner epoch ${epoch} · State revision ${state} · Host revision ${host} · Snapshot sequence ${snapshot_seq}`);
    element('ram').value = offered_ram;
    element('workspace').value = offered_workspace;
    text('topology-status', capacity ? (view.topology.length ? '' : 'No physical core groups reported.')
      : 'Current topology unavailable. Saved groups are shown as stored; no new groups can be selected.');
    const offered = new Map(view.offered.map(core => [coreKey(core), core]));
    const choices = new Map(view.topology.map(({identity, eligible}) => [coreKey(identity), {identity, eligible}]));
    for (const [key, identity] of offered) {
      if (!choices.has(key)) choices.set(key, {identity, eligible: null});
    }
    view.checkboxes = [];
    const coreList = document.createDocumentFragment();
    for (const [key, {identity, eligible}] of choices) {
      const checked = offered.has(key);
      const overlap = identity.siblings.filter(cpu => heldCpus.has(cpu));
      const eligibility = eligible === null ? (capacity ? 'Not in current topology' : 'Current topology unavailable')
        : eligible ? 'Eligible' : 'Ineligible';
      const input = document.createElement('input');
      input.type = 'checkbox';
      input.id = `resources-core-${key}`;
      input.checked = checked;
      input.disabled = !checked && !eligible;
      view.checkboxes.push({input, identity});
      const label = document.createElement('label');
      label.htmlFor = input.id;
      label.textContent = `${coreText(identity)} — ${eligibility}${checked ? ' · Offered' : ''}${overlap.length ? ` · Held (overlapping CPUs [${overlap.join(', ')}])` : ''}`;
      const row = document.createElement('li');
      row.append(input, ' ', label);
      coreList.append(row);
    }
    element('cores').replaceChildren(coreList);
    showError('offer-error');
    offerDirty = false;
    current = view;
    element('snapshot').hidden = false;
  }

  async function loadSnapshot(job, note = '', expectedStore) {
    discardSnapshot();
    try {
      const view = await snapshot(job, expectedStore);
      if (!view || !isCurrent(job)) return;
      observe(view);
      render(view);
      reconcileSelectedInstance(view.revision);
      resolution = null;
      text('status', `${note}Resources loaded.`);
    } catch (error) {
      if (!isCurrent(job)) return;
      if (expired(error, job)) {
        text('status', `${note}Resources unavailable until you authorize again.`);
        return;
      }
      invalidateMemberReads(job);
      if (error instanceof SnapshotConflict || error.code === 'conflict') {
        resolution ??= 'reread';
        const detail = error instanceof SnapshotConflict ? error.message : 'The resource snapshot changed during the read.';
        text('status', `${note}${detail} Use ${resolution === 'reload' ? 'Reload offer' : 'Reread resources'}.`);
      } else {
        text('status', `${note}Resources unavailable: ${error.message}`);
      }
    }
  }

  async function readResources(action) {
    if (!csrf || !node || operation || (resolution ? action !== resolution : ['reload', 'reread'].includes(action))) return;
    const refresh = action === 'refresh';
    const job = begin(refresh ? 'Refreshing member readiness…' : 'Loading resources…');
    discardSnapshot();
    try {
      let note = '';
      if (refresh) {
        try {
          const reply = await mutate(job, 'resources', 'POST', {});
          if (reply.node !== job.node || reply.refreshed !== true) throw new Error('Invalid refresh response');
          note = 'Readiness refreshed. ';
        } catch (error) {
          if (!isCurrent(job)) return;
          if (expired(error, job)) {
            text('status', 'Resources unavailable until you authorize again.');
            return;
          }
          invalidateMemberReads(job);
          note = `Refresh not confirmed: ${error.message}. `;
        }
      }
      if (isCurrent(job)) await loadSnapshot(job, note);
    } finally {
      finish(job);
    }
  }

  function offerBody(view) {
    const ram = element('ram').value;
    const workspace = element('workspace').value;
    if ([ram, workspace].some(value => value.length > 19 || !decimal.test(value) || BigInt(value) > maxBytes)) {
      throw new Error('Enter whole decimal bytes from 0 to 9223372036854775807, without spaces or leading zeros.');
    }
    const cores = [];
    const cpus = new Set();
    for (const {input, identity} of view.checkboxes) {
      if (!input.checked) continue;
      for (const cpu of identity.siblings) {
        if (cpus.has(cpu)) throw new Error(`The selected core groups overlap on Linux CPU ${cpu}. Uncheck one group.`);
        cpus.add(cpu);
      }
      cores.push(identity);
    }
    const {capacity, offered_pool} = view.page;
    const nonempty = cores.length || ram !== '0' || workspace !== '0';
    const pool = nonempty ? offered_pool ?? capacity?.pool : null;
    if (nonempty && !pool) throw new Error('A nonempty offer needs a verified workspace pool. Complete setup and refresh readiness.');
    if (nonempty && capacity && !samePool(capacity.pool, pool)) {
      throw new Error('The saved offer refers to a different pool. To change pools, first clear the whole offer.');
    }
    return {expected: view.offer_revision, ram, workspace, pool, cores};
  }

  async function saveOffer() {
    if (!csrf || !current || operation || resolution) return;
    const original = current;
    let body;
    try {
      body = offerBody(original);
    } catch (error) {
      showError('offer-error', error.message);
      return;
    }
    showError('offer-error');
    const job = begin('Saving the whole offer…', true);
    try {
      const reply = await mutate(job, 'offer', 'PUT', body);
      if (!isCurrent(job)) return;
      if (reply.node !== job.node || counter(reply.revision) <= counter(body.expected)) throw new Error('Invalid offer response');
      rememberOffer(original, reply.revision);
      job.savingOffer = false;
      await loadSnapshot(job, `Offer saved at revision ${reply.revision}. `, original.revision.store);
    } catch (error) {
      if (!isCurrent(job)) return;
      if (expired(error, job)) {
        resolution = 'reload';
        text('status', 'Authorize again, then reload the offer before editing.');
      } else if (error.code === 'conflict') {
        if (typeof error.revision === 'string' && decimal.test(error.revision)) rememberOffer(original, error.revision);
        invalidateMemberReads(job);
        resolution = 'reload';
        const revision = typeof error.revision === 'string' && decimal.test(error.revision) ? ` (member revision ${error.revision})` : '';
        text('status', `Offer conflict${revision}. Your changes were not saved. Use Reload offer to read the current offer before editing again.`);
      } else if (error instanceof HttpError && [400, 413, 415, 422, 429].includes(error.status)) {
        text('status', 'Offer not saved.');
        showError('offer-error', error.message);
      } else {
        invalidateMemberReads(job);
        resolution = 'reload';
        text('status', `Offer save not confirmed: ${error.message}. Use Reload offer to check what was saved before editing again.`);
      }
    } finally {
      finish(job);
    }
  }

  function restoreCreate() {
    try {
      const saved = JSON.parse(sessionStorage.getItem(createKey));
      if (saved && nodeId.test(saved.node) && instanceId.test(saved.body?.token)) return saved;
    } catch {
      // A browser without tab storage must not send a Create it cannot retain.
    }
    return null;
  }

  function keepCreate(value) {
    if (value) sessionStorage.setItem(createKey, JSON.stringify(value));
    else sessionStorage.removeItem(createKey);
    pendingCreate = value;
  }

  function teardownAction(row) {
    if (!row || row.phase === 'terminated') return null;
    if (row.phase === 'shutting_down') return row.cleanup_error ? 'Retry cleanup' : null;
    return 'Terminate';
  }

  function lifecycleControls() {
    element('lifecycle').hidden = !csrf || !node;
    const canCreate = csrf && current?.page.readiness.kind === 'ready' && current.page.recovery.kind === 'fenced' &&
      element('create-rootfs').options.length && !operation && !pendingCreate && !createJob;
    element('create-fields').disabled = !canCreate;
    element('create-resolve').hidden = !pendingCreate;
    element('create-resolve').disabled = !csrf || !pendingCreate || pendingCreate.node !== node || !!createJob;
    showError('create-pending', pendingCreate
      ? `Unresolved Create on ${pendingCreate.node} (token ${pendingCreate.body.token}). Select that member and resolve with the original parameters before creating another instance.`
      : '');
    const stale = instanceStale || !!resolution;
    const action = stale ? null : teardownAction(instance);
    element('terminate-controls').hidden = !action;
    element('terminate-confirm').disabled = !action;
    element('terminate').disabled = !action || !csrf || !!instanceJob || !element('terminate-confirm').checked;
    text('terminate', action ?? 'Terminate');
    element('exec-fields').disabled = stale || !csrf || instance?.phase !== 'running' || instance.exec_busy ||
      instance.worker_lost || !!instanceJob || !!execJob;
    element('exec-cancel').hidden = !execJob;
    element('exec-cancel').disabled = !!execJob?.controller.signal.aborted;
  }

  function validWorkspaceSize(value) {
    if (typeof value !== 'string' || value.length > 19 || !decimal.test(value)) return false;
    const bytes = BigInt(value);
    return bytes >= 67108864n && bytes <= maxBytes && bytes % 4096n === 0n;
  }

  function createSizeError(ram, workspace, pageSize = null) {
    const ramBytes = typeof ram === 'string' && ram.length <= 19 && decimal.test(ram) ? BigInt(ram) : 0n;
    if (ramBytes === 0n || ramBytes > maxBytes) {
      return 'Enter positive whole decimal RAM bytes, without spaces or leading zeros.';
    }
    // Every supported Linux page size is a multiple of 4096. A saved request
    // may predate the current host's page size; retire only impossible sizes.
    if (ramBytes % (pageSize ?? 4096n) !== 0n) {
      return pageSize === null
        ? 'Enter RAM bytes aligned to the selected member’s page size.'
        : `Enter RAM bytes in multiples of ${pageSize} (the selected member’s page size).`;
    }
    return validWorkspaceSize(workspace) ? null : workspaceSizeError;
  }

  function createBody() {
    const cores = element('create-cores').value;
    const rootfs = element('create-rootfs').value;
    const ram = element('create-ram').value;
    const workspace = element('create-workspace').value;
    if (!rootfs || !decimal.test(cores) || !Number.isSafeInteger(Number(cores)) || Number(cores) < 1) {
      throw new Error('Select a root filesystem and enter a positive physical core count.');
    }
    const sizeError = createSizeError(ram, workspace, counter(current.page.capacity.page_size));
    if (sizeError) throw new Error(sizeError);
    const token = crypto.randomUUID().replaceAll('-', '');
    return {token, rootfs, cores: Number(cores), ram, workspace};
  }

  async function createInstance(resolving) {
    if (!csrf || !node || createJob) return;
    if (resolving ? pendingCreate?.node !== node : element('create-fields').disabled) return;
    try {
      if (!resolving) {
        keepCreate({node, body: createBody()});
      } else {
        const {ram, workspace} = pendingCreate.body;
        const sizeError = createSizeError(ram, workspace);
        if (sizeError) {
          keepCreate(null);
          text('create-status', `Saved Create could not be admitted. ${sizeError}`);
          lifecycleControls();
          return;
        }
      }
    } catch (error) {
      text('create-status', `Create not sent: ${error.message}`);
      return;
    }
    const entry = pendingCreate;
    const job = {node: entry.node, selectOnSuccess: true, controller: new AbortController()};
    createJob = job;
    text('create-status', resolving ? 'Resolving original Create…' : 'Submitting Create…');
    lifecycleControls();
    try {
      const reply = await mutate(job, 'instances', 'POST', entry.body);
      if (reply.node !== entry.node || reply.token !== entry.body.token || !instanceId.test(reply.id)) {
        throw new Error('The Create response did not match the original request.');
      }
      keepCreate(null);
      text('create-status', `${reply.replay ? 'Original instance found' : 'Create accepted'}: ${reply.id} on ${entry.node}.`);
      if (node === entry.node) {
        // The reply carries no snapshot revision. Even a replay can confirm
        // an admission that the current resource view predates.
        invalidateResourceReads();
        if (!operation && !resolution) text('status', 'Resource snapshot is unconfirmed. Load resources to inspect held allocations.');
        if (job.selectOnSuccess) selectInstance(reply.id);
      }
    } catch (error) {
      const knownRejection = ['invalid', 'conflict', 'unready', 'insufficient'];
      const beforeSubmission = ['deadline', 'too_large', 'content_type', 'busy', 'unsupported', 'forbidden', 'unauthorized', 'member_unauthorized'];
      const notSubmitted = beforeSubmission.includes(error.code);
      // A rejected Resolve says nothing about an earlier submission still in flight.
      const rejected = !resolving && (knownRejection.includes(error.code) || notSubmitted);
      const sessionExpired = expired(error);
      if (rejected) {
        keepCreate(null);
        text('create-status', `Create rejected: ${error.message}`);
        // Unready contradicts the readiness used to enable Create. A
        // pre-submission rejection does not confirm the snapshot either.
        // Withdraw the member data and actions without clearing the offer draft.
        if (node === entry.node && (error.code === 'unready' || notSubmitted)) {
          invalidateMemberReads();
          text('status', 'Member state is unconfirmed; load resources before offering or creating.');
        }
      } else {
        text('create-status', `Create outcome not confirmed: ${error.message}. ${sessionExpired ? 'Authorize again, then resolve' : 'Resolve'} using the original token.`);
        if (node === entry.node) {
          invalidateMemberReads();
          if (!operation) text('status', 'Resource snapshot is unconfirmed. Load resources to inspect held allocations.');
        }
      }
    } finally {
      createJob = null;
      controls();
    }
  }

  function selectInstance(id) {
    // New selection intent supersedes Create's automatic selection, even
    // when inspecting the same ID again or returning to the same member.
    if (createJob) createJob.selectOnSuccess = false;
    if (id && id === selectedId) {
      void readInstance();
      return;
    }
    clearTimeout(poll);
    instanceJob?.controller.abort();
    execJob?.controller.abort();
    instanceJob = execJob = instance = null;
    instanceStale = false;
    selectedId = id;
    element('instance-input').value = id ?? '';
    element('instance').hidden = !id;
    element('instance-details').hidden = true;
    element('terminate-confirm').checked = false;
    element('exec-result').hidden = true;
    element('exec-argv').value = '';
    text('instance-id', id ?? '');
    showError('instance-error');
    if (id) void readInstance();
    else lifecycleControls();
  }

  function reconcileSelectedInstance(revision) {
    if (!selectedId) return;
    const previous = instance?.revision;
    // Resource paging was checked against the same high-water mark as
    // Describe Instance. A different source can invalidate details, but a
    // held row (or its disappearance) cannot authorize Exec or prove release.
    if (previous && previous.store === revision.store && previous.epoch === revision.epoch &&
        previous.state === revision.state && previous.snapshot_seq === revision.snapshot_seq) {
      // The fresh snapshot carries the same high-water mark as the detail read,
      // so the row is confirmed again and its actions may return.
      if (instanceStale) {
        instanceStale = false;
        element('instance-details').hidden = false;
        showPhase(instance);
        if (!instanceJob) lifecycleControls();
      }
      return;
    }
    instance = null;
    instanceStale = false;
    element('instance-details').hidden = true;
    element('terminate-confirm').checked = false;
    if (instanceJob) lifecycleControls();
    else void readInstance();
  }

  function showPhase(row) {
    text('instance-status', `Phase: ${phases[row.phase]}${row.exec_busy ? ' · Exec busy' : ''}`);
  }

  function syncHeld(row) {
    if (!current) return;
    const held = current.held.find(entry => entry.id === row.id);
    if (row.phase === 'terminated' ? !held : held?.phase === row.phase) return;
    if (!operation && !resolution && !offerDirty) void readResources('load');
    else showError('held-notice', 'The held list is from the resource snapshot. Load resources to update it.');
  }

  async function describeInstance(job) {
    const row = await get(job, `instances/${job.id}`);
    if (instanceJob !== job) return null;
    if (row.node !== job.node || row.id !== job.id || !Object.hasOwn(phases, row.phase) ||
        (current && row.revision.store !== current.revision.store)) {
      throw new SnapshotConflict('The response did not match the selected instance and store.');
    }
    observe(row);
    // Confirmation is for the action shown before the read, not a different
    // action discovered after another tab starts or fails teardown.
    if (teardownAction(instance) !== teardownAction(row)) element('terminate-confirm').checked = false;
    instance = row;
    instanceStale = false;
    showPhase(row);
    element('instance-details').replaceChildren(
      listItem(row.phase === 'terminated' ? 'Recorded allocation (released)' : 'Held allocation', 'strong'),
      allocationDetails(row),
    );
    element('instance-details').hidden = false;
    // A fresh instance read can supersede the aggregate without making
    // its own details stale. Let the operator Load the aggregate explicitly.
    if (current && (row.revision.epoch !== current.revision.epoch ||
        row.revision.snapshot_seq !== current.revision.snapshot_seq ||
        row.revision.state !== current.revision.state)) {
      discardResources();
      text('status', 'Resources changed since this view; load them again before trusting the held list.');
    }
    syncHeld(row);
    return row;
  }

  async function readInstance(terminate = false) {
    if (!visit || !csrf || !node || !selectedId || instanceJob) return;
    clearTimeout(poll);
    const job = {node, id: selectedId, terminating: terminate, controller: new AbortController()};
    instanceJob = job;
    text('instance-status', terminate ? 'Requesting teardown…' : 'Reading instance status…');
    lifecycleControls();
    let row;
    try {
      if (terminate) {
        showError('instance-error');
        element('terminate-confirm').checked = false;
        try {
          const reply = await mutate(job, `instances/${job.id}/terminate`, 'POST', {});
          if (instanceJob !== job) return;
          if (reply.node !== job.node || reply.id !== job.id) throw new Error('The reply did not match the selected instance.');
          text('instance-status', 'Teardown acknowledged; checking instance status…');
        } catch (error) {
          if (instanceJob !== job) return;
          if (expired(error)) return;
          showError('instance-error', `Teardown not confirmed: ${error.message}`);
        }
      }
      job.terminating = false;
      if (!visit) return;
      row = await describeInstance(job);
    } catch (error) {
      if (instanceJob !== job) return;
      if (!expired(error, job)) {
        invalidateMemberReads(job);
        instance = null;
        element('instance-details').hidden = true;
        text('instance-status', `Instance status unavailable: ${error.message}. Inspect again.`);
        text('status', 'Resources could not be confirmed; load them again before offering or creating.');
      }
    } finally {
      if (instanceJob === job) {
        instanceJob = null;
        controls();
        if (visit && row && (row.phase === 'pending' || (row.phase === 'shutting_down' && !row.cleanup_error) || row.exec_busy)) {
          poll = setTimeout(() => void readInstance(), 750);
        }
      }
    }
  }

  const outputNames = ['stdout', 'stderr'];
  const previewLimit = 65536;
  const byteText = Array.from({length: 256}, (_, b) => b === 92 ? '\\\\' :
    b >= 32 && b <= 126 ? String.fromCharCode(b) : `\\x${b.toString(16).padStart(2, '0')}`);

  async function runCommand() {
    if (element('exec-fields').disabled) return;
    element('exec-result').hidden = false;
    const output = outputNames.map(name => {
      const target = document.createTextNode('');
      element(name).replaceChildren(target);
      text(`${name}-count`, '0 bytes');
      return {name, target, shown: 0, total: 0n};
    });
    let argv;
    try {
      const input = element('exec-argv').value;
      if (input.length > 16384) throw new Error('Arguments exceed the request size limit.');
      argv = JSON.parse(input);
      if (!Array.isArray(argv) || !argv.length || argv.some(arg => typeof arg !== 'string' || arg.includes('\0')) ||
          !argv[0].startsWith('/')) {
        throw new Error('Use a JSON array of strings starting with an absolute guest executable.');
      }
    } catch (error) {
      text('exec-status', `Command not sent: ${error.message}`);
      return;
    }
    const job = {node, id: selectedId, controller: new AbortController()};
    execJob = job;
    lifecycleControls();
    text('exec-status', 'Command submitted; waiting for output or result…');
    try {
      const response = await send(path(job, `instances/${job.id}/exec`), {
        method: 'POST', body: {argv}, signal: job.controller.signal, headers: {'X-Switchboard-CSRF': csrf},
      });
      if (!response.ok) await decodeReply(response);
      const terminal = await readExec(response, (tag, chunk) => {
        if (execJob !== job) return;
        const stream = output[tag - 1];
        const count = Math.min(chunk.length, previewLimit - stream.shown);
        let preview = '';
        for (let i = 0; i < count; i++) preview += byteText[chunk[i]];
        if (count) stream.target.appendData(preview);
        stream.shown += count;
        stream.total += BigInt(chunk.length);
        text(`${stream.name}-count`, `${stream.total} bytes${stream.total > BigInt(stream.shown) ? ` (${stream.shown} shown)` : ''}`);
      });
      if (execJob === job) text('exec-status', terminal);
    } catch (error) {
      if (execJob !== job) return;
      expired(error);
      const result = job.controller.signal.aborted ? 'Command disconnected; outcome not confirmed.' :
        error.code === 'busy' ? `Exec busy: ${error.message}` :
        ['invalid', 'conflict', 'not_found', 'deadline', 'too_large', 'content_type', 'unsupported', 'forbidden',
          'unauthorized', 'member_unauthorized'].includes(error.code) ? `Exec rejected: ${error.message}` :
        `Exec incomplete; outcome not confirmed: ${error.message}`;
      text('exec-status', result);
    } finally {
      if (execJob === job) {
        execJob = null;
        void readInstance();
        controls();
      }
    }
  }

  element('authorize').addEventListener('click', () => void authorize(true));
  element('member').addEventListener('change', event => {
    showError('verify-error');
    selectNode(event.target.value || null);
  });
  element('node-id').addEventListener('input', () => {
    element('node-verified').checked = false;
    showError('verify-error');
  });
  element('verify').addEventListener('submit', event => {
    event.preventDefault();
    if (!csrf) return;
    const id = element('node-id').value;
    if (!nodeId.test(id) || !element('node-verified').checked) {
      showError('verify-error', 'Enter the full 64-digit lowercase hexadecimal node ID and confirm you verified it.');
      return;
    }
    element('member').value = [...element('member').options].some(option => option.value === id) ? id : '';
    showError('verify-error');
    selectNode(id);
  });
  for (const action of ['load', 'refresh', 'reread', 'reload']) {
    element(action).addEventListener('click', () => void readResources(action));
  }
  element('offer-form').addEventListener('submit', event => {
    event.preventDefault();
    void saveOffer();
  });
  element('offer-form').addEventListener('input', () => { offerDirty = true; });
  element('create-form').addEventListener('submit', event => {
    event.preventDefault();
    void createInstance(false);
  });
  element('create-resolve').addEventListener('click', () => void createInstance(true));
  element('instance-form').addEventListener('submit', event => {
    event.preventDefault();
    if (csrf && node) selectInstance(element('instance-input').value);
  });
  element('terminate-confirm').addEventListener('change', lifecycleControls);
  element('terminate').addEventListener('click', () => {
    if (!element('terminate').disabled) void readInstance(true);
  });
  element('exec-form').addEventListener('submit', event => {
    event.preventDefault();
    void runCommand();
  });
  element('exec-cancel').addEventListener('click', () => {
    execJob?.controller.abort();
    lifecycleControls();
  });
  window.dashboardWhileVisible(signal => {
    visit = signal;
    nextVisit?.resolve();
    nextVisit = null;
    void authorize(false, signal);
    if (selectedId) void readInstance();
    signal.addEventListener('abort', () => {
      visit = null;
      clearTimeout(poll);
      // Leave explicit mutations and command output owned by their handlers.
      if (instanceJob && !instanceJob.terminating) {
        instanceJob.controller.abort();
        instanceJob = null;
        controls();
      }
    }, {once: true});
  });
})();
