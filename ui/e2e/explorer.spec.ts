import { expect, test } from "@playwright/test";

test("loads graph, searches node and highlights 1-hop neighborhood", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByText("vectra-ui", { exact: true })).toBeVisible();
  await expect(page.getByText("nodes: 4")).toBeVisible();
  await expect(page.getByText("edges: 4")).toBeVisible();

  const canvas = page.locator('[data-testid="graph-canvas"] canvas');
  await expect(canvas.first()).toBeVisible();

  await page.getByTestId("search-input").fill("pay");
  await page.getByTestId("search-btn").click();
  await expect(page.getByTestId("search-results")).toContainText("payments");

  await page.getByTestId("search-results").getByRole("button", { name: /payments/ }).click();
  await expect(page.getByText("highlighted: 3")).toBeVisible();
  await expect(page.getByTestId("inspector")).toContainText("payments");
  await expect(page.getByTestId("inspector")).toContainText("prod");
});

test("respects direction and hop controls", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByText("nodes: 4")).toBeVisible();

  await page.getByTestId("search-input").fill("gateway");
  await page.getByTestId("search-btn").click();
  await page.getByTestId("search-results").getByRole("button", { name: /gateway/ }).click();
  await expect(page.getByText("highlighted: 3")).toBeVisible();

  await page.getByTestId("direction").selectOption("in");
  await page.getByTestId("highlight-btn").click();
  await expect(page.getByText("highlighted: 1")).toBeVisible();

  await page.getByTestId("clear-btn").click();
  await expect(page.getByText(/highlighted:/)).toHaveCount(0);
});

test("shows a message when search finds nothing", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByText("nodes: 4")).toBeVisible();

  await page.getByTestId("search-input").fill("does-not-exist");
  await page.getByTestId("search-btn").click();
  await expect(page.getByRole("alert")).toContainText("no node matches");
});
