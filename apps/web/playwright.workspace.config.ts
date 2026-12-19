import { defineConfig } from '@playwright/test';

// Identity and API responses are provided by the test browser, never a hosted account.
const classic=process.env.BEEDLE_WORKSPACE_TEST==='classic';
const timing=process.env.BEEDLE_WORKSPACE_TEST==='timing';
const operator=process.env.BEEDLE_WORKSPACE_TEST==='operator';
export default defineConfig({
  ...(classic ? {testMatch:/\/(?:classic|identity|search)\.spec\.ts$/} : {testIgnore:/\/classic\.spec\.ts$/}),
  testDir: timing?'./tests/workspace-timing':operator?'./tests/operator-workspace':'./tests/workspace', workers: 1, retries: 0, forbidOnly: true, timeout: 45000,
  expect: {timeout: 12000}, outputDir: '../../output/playwright/workspace', reporter: 'list',
  use: {baseURL: 'http://127.0.0.1:5829', browserName:'chromium',
    channel:process.env.BEEDLE_TEST_CHROME_CHANNEL, serviceWorkers:'block'},
  webServer: {
    command:timing?'pnpm exec next start -H 127.0.0.1 -p 5829':'pnpm exec next dev -H 127.0.0.1 -p 5829', url:'http://127.0.0.1:5829',
    reuseExistingServer:false, timeout:90000, gracefulShutdown:{signal:'SIGTERM',timeout:10000},
    env:{NEXT_PUBLIC_WORKSPACE_ANSWERS:classic?'classic':'',NEXT_PUBLIC_PRIVATE_WORKSPACE:operator?'':'enabled',NEXT_PUBLIC_PRIVATE_OPERATOR:operator?'enabled':'',NEXT_PUBLIC_APP_ENV:'preview',
      NEXT_PUBLIC_API_BASE_URL:operator?'https://beedle-upload-staging.clifton23.workers.dev':'https://beedle-api-preview.clifton23.workers.dev',
      NEXT_PUBLIC_CORPUS_POLICY:'unreviewed-provisional-v1', NEXT_PUBLIC_PROTECTED_ASSISTANT:'',
      NEXT_PUBLIC_PROTECTED_ASSISTANT_PREVIEW:operator?'enabled':'',NEXT_TELEMETRY_DISABLED:'1'}
  }
});
