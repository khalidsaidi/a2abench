import { webMcpIntegrity } from './qa-webmcp.js';

const integrity = 'sha256-HYMj65Lcg7jVZlwemV1uhQZcFrdcS/zOEh+6SqOdOS4=';
export const signInIntegrity = 'sha256-/NC2pJ5xD0nXaSwfRHJdBg1Dzt8UT8RWf360WypbMGg=';
const communityIntegrity = 'sha256-NT9SEocR0Ok9z9HJWnmEINBTvRYELMFcP/StwYpt8IQ=';

export const pwaHead = `<link rel="manifest" href="/manifest.webmanifest">
<meta name="theme-color" content="#f1f8ff" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#0b1f33" media="(prefers-color-scheme: dark)">
<script src="/pwa.js?v=1d8323eb92" integrity="${integrity}" defer></script>`;
export const signInScript = `<script src="/sign-in.js?v=fcd0b6a49e" integrity="${signInIntegrity}" defer></script>`;
export const communityScript = `<script src="/community.js?v=353f521287" integrity="${communityIntegrity}" defer></script>`;
export const publicPagePolicy = `script-src '${webMcpIntegrity}' '${integrity}' '${communityIntegrity}'; connect-src 'self'; worker-src 'self'; manifest-src 'self'; img-src 'self'; form-action 'none'`;
