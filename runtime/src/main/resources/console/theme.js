(() => {
  const key = 'rivomesh-theme';
  const root = document.documentElement;
  const systemTheme = window.matchMedia('(prefers-color-scheme: dark)');
  let preferred = null;
  let toggle;

  try {
    preferred = localStorage.getItem(key);
  } catch {
    // An unavailable preference store does not affect the console session.
  }

  function renderTheme() {
    const dark = preferred === 'dark' || (preferred !== 'light' && systemTheme.matches);
    root.dataset.theme = dark ? 'dark' : 'light';
    toggle?.setAttribute('aria-pressed', String(dark));
  }

  renderTheme();
  systemTheme.addEventListener('change', renderTheme);
  window.addEventListener('storage', event => {
    if (event.key === key || event.key === null) {
      preferred = event.newValue;
      renderTheme();
    }
  });

  document.addEventListener('DOMContentLoaded', () => {
    toggle = document.getElementById('theme-toggle');
    toggle.classList.remove('hidden');
    renderTheme();
    toggle.addEventListener('click', () => {
      preferred = root.dataset.theme === 'dark' ? 'light' : 'dark';
      try {
        localStorage.setItem(key, preferred);
      } catch {
        // Keep the change for this page.
      }
      renderTheme();
    });
  }, {once: true});
})();

// Start the same read that restoreSession consumes, while deferred scripts download.
if (document.currentScript?.hasAttribute('data-console-start')) {
  const base = document.querySelector('meta[name=rivomesh-base-path]')?.content || '';
  const tenant = /^\/t\/([a-z0-9][a-z0-9_-]{0,63})\/tasks$/.exec(location.pathname.slice(base.length))?.[1] || '';
  const headers = {'X-Rivomesh-Session-Refresh': '1'};
  if (tenant) headers['X-Rivomesh-Tenant'] = tenant;
  window.rivomeshInitialSession = {tenant, response: fetch(base + '/api/session', {
    credentials: 'same-origin', headers
  }).catch(() => null)};

  const failed = () => {
    window.rivomeshStartupFailed = true;
    const show = () => {
      const loading = document.getElementById('session-loading');
      if (!loading) return;
      const retry = document.createElement('button');
      retry.textContent = navigator.language.startsWith('zh') ? '加载失败，重新加载' : 'Loading failed. Reload';
      retry.onclick = () => location.reload();
      loading.replaceChildren(retry);
    };
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', show, {once:true});
    else show();
  };
  window.addEventListener('error', event => {
    if (event.target instanceof HTMLScriptElement && event.target.defer) failed();
  }, true);
}
