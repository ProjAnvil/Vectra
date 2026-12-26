import { defineConfig } from "@playwright/test";

const executablePath = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH;

export default defineConfig({
  testDir: "./e2e",
  timeout: 30_000,
  workers: 1,
  use: {
    baseURL: "http://127.0.0.1:18080",
    headless: true,
    launchOptions: {
      ...(executablePath ? { executablePath } : {}),
      args: [
        "--enable-webgl",
        "--use-gl=angle",
        "--use-angle=swiftshader",
        "--enable-unsafe-swiftshader",
      ],
    },
  },
  webServer: {
    command: "go run ./cmd/vectra-ui -snapshot ui/e2e/fixtures/sample.vg -http 127.0.0.1:18080",
    cwd: "..",
    url: "http://127.0.0.1:18080/v1/health",
    reuseExistingServer: !process.env.CI,
    timeout: 90_000,
  },
});
