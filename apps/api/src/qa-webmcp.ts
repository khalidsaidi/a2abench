export const webMcpIntegrity = 'sha256-Aoc1oQ32DWMXfQQn0UhshL/mOjTpSM8m+carwl0IpUU=';

export const webMcpScript = `<script src="/webmcp.js?v=028735a10d" integrity="${webMcpIntegrity}" defer></script>`;
export const webMcpPolicy = `script-src '${webMcpIntegrity}'; connect-src 'self'`;
