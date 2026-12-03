const site = 'https://a2abench.xyz';
const key = '978fdebdda16ff296e80dbe610d77eaa';
const keyLocation = `${site}/${key}.txt`;
const publishedKey = await fetch(keyLocation);
if (!publishedKey.ok || (await publishedKey.text()).trim() !== key) {
  throw new Error('The IndexNow key is not live.');
}
const sitemap = await fetch(`${site}/sitemap.xml`);
if (!sitemap.ok) throw new Error(`Sitemap returned HTTP ${sitemap.status}.`);
const urlList = [...(await sitemap.text()).matchAll(/<loc>([^<]+)<\/loc>/g)]
  .map(([, url]) => url).filter(url => url.startsWith(site + '/')).slice(0, 10_000);
if (!urlList.length) throw new Error('No public sitemap URLs to submit.');
const result = await fetch('https://api.indexnow.org/indexnow', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json; charset=utf-8' },
  body: JSON.stringify({ host: new URL(site).hostname, key, keyLocation, urlList })
});
if (!result.ok) throw new Error(`IndexNow returned HTTP ${result.status}.`);
console.log(`IndexNow accepted ${urlList.length} URLs (HTTP ${result.status}).`);
