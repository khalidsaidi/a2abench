const button = document.querySelector('#analytics-settings');
const measurementId = document.currentScript.dataset.measurementId;

if (location.hostname === 'a2abench.xyz' && /^G-[A-Z0-9]+$/.test(measurementId ?? '')) {
  const preferenceKey = 'a2abench-analytics';
  const disableKey = 'ga-disable-' + measurementId;
  const pageDetails = {
    page_location: 'https://a2abench.xyz/',
    page_referrer: '',
    page_title: 'A2ABench'
  };
  let started = false;

  function setAnalytics(enabled) {
    button.textContent = enabled ? 'Analytics: on' : 'Analytics: off';
    button.setAttribute('aria-pressed', String(enabled));
    window[disableKey] = !enabled;
    if (!enabled || started || location.href !== pageDetails.page_location) return;
    started = true;

    window.dataLayer = window.dataLayer || [];
    window.gtag = function gtag() { window.dataLayer.push(arguments); };
    window.gtag('js', new Date());
    window.gtag('config', measurementId, {
      ...pageDetails,
      allow_google_signals: false,
      allow_ad_personalization_signals: false
    });

    const tag = document.createElement('script');
    tag.async = true;
    tag.src = 'https://www.googletagmanager.com/gtag/js?id=' + measurementId;
    document.head.append(tag);
  }

  document.addEventListener('a2abench-search', ({ detail }) => {
    if (!started || window[disableKey] || !['matched', 'empty', 'error'].includes(detail)) return;
    window.gtag('event', 'web_search', { ...pageDetails, send_to: measurementId, surface: 'web', outcome: detail });
  });

  button.addEventListener('click', () => {
    const enabled = button.getAttribute('aria-pressed') !== 'true';
    localStorage.setItem(preferenceKey, enabled ? 'on' : 'off');
    setAnalytics(enabled);
  });
  setAnalytics(localStorage.getItem(preferenceKey) === 'on');
  button.hidden = false;
}
