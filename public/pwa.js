if ('serviceWorker' in navigator) {
  const savePage = () => navigator.serviceWorker.controller?.postMessage({ type: 'keep-page', url: location.href });
  navigator.serviceWorker.register('/sw.js', { updateViaCache: 'none' }).then(savePage).catch(() => {});
  navigator.serviceWorker.addEventListener('controllerchange', savePage);
  window.addEventListener('pageshow', savePage);
  window.addEventListener('popstate', savePage);
  window.addEventListener('hashchange', savePage);
}
