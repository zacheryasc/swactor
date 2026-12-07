// These snapshots already have their own visibility-bound watcher; they must
// not extend the audience past the moment the tab closes.
window.dashboardSnapshot = (url, signal) => fetch(url, {
  signal, cache: 'no-store', headers: {'X-Dashboard-Watched': '1'},
});

// Each visible visit (including restoration from the back-forward cache) gets
// a fresh signal. Hiding or leaving cancels all work for that visit.
window.dashboardWhileVisible = start => {
  let visit;
  const stop = () => {
    visit?.abort();
    visit = null;
  };
  const update = () => {
    if (document.hidden) stop();
    else if (!visit) {
      visit = new AbortController();
      start(visit.signal);
    }
  };
  document.addEventListener('visibilitychange', update);
  window.addEventListener('pagehide', stop);
  window.addEventListener('pageshow', update);
  update();
};

// The explorer already owns a raw frame subscription. Other pages only need
// a quiet connection, not every frame on every channel.
if (location.pathname !== '/view/telemetry/live') {
  window.dashboardWhileVisible(signal => {
    const audience = new EventSource('/api/watch');
    signal.addEventListener('abort', () => audience.close(), {once: true});
  });
}
