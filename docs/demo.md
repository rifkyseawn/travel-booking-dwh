# Reviewer Demo Walkthrough & Real Browser Captures

> This page shows the offline HTML contract, browser checks, three-minute walkthrough, and isolated practice exercise.

## Offline Reproduction (Zero Network After Sync)

```powershell
uv sync --locked
uv run --locked --offline travel-dwh doctor
uv run --locked --offline travel-dwh demo
uv run --locked --offline travel-dwh verify --dataset golden
```

Open [`dashboard/index.html`](../dashboard/index.html) directly via `file://` in any browser. Every screenshot below was captured from the actual generated `dashboard/index.html` using headless Google Chrome 158 with all non-`file://` network requests blocked (`0` network requests, `0` console/page errors).

## 1 · Overview Tab (Batch B Default · 1440px)

Shows **Paid Booking Value `$500.00`**, **Cohort Refunds `$180.00`**, **Net Collected `$320.00`**, **Booking Conversion `80.00%` (`4/5`)**, **Refund Incidence `50.00%` (`2/4`)**, **Repeat Customer Rate `33.33%` (`1/3`)**, the A→B change table (1 Jan cohort drop `$280.00 → $270.00`), and the persistent blocked Batch C incident banner. Toggling **Batch A** switches all cohort KPIs to `$330.00` net while keeping the latest Batch C incident banner visible.

![Golden Batch B Overview at 1440px width showing K01 $500.00, Refunds $180.00, K02 $320.00, K11 33.33% (1/3), daily trend chart, route bars, and persistent C OVER_REFUND banner](screenshots/golden-overview-1440.png)

## 2 · Payments & Refunds Tab (Signed Cash & Fan-Out Proof · 1440px)

Separates movement-dated cash flow (`transaction_date_utc`) from booking cohorts, highlighting **10 Jan CARD net cash `-$30.00`**, **zero flow on receipt date 13 Jan**, **K08 average refund resolution `3.00 hrs`**, **K04 payment success `66.67%` (`4/6`)**, and the explicit **`$600.00` naive `LEFT JOIN` vs `$500.00` grain-safe capture** explanation on `P2`.

![Golden Batch B Payments and Refunds tab at 1440px showing -$30.00 signed cash flow on 10 Jan CARD, 3.00 hrs refund resolution, and $600.00 vs $500.00 P2 fan-out proof](screenshots/golden-payments-1440.png)

## 3 · Pipeline Health Tab (Blocked Batch C Incident · 1440px)

Separates the **active release** (`gen 2`, Batch B) from the **latest attempted run** (`FAILED`, Batch C), displaying the quarantined row **`R4`** with exact **`payment_id=P2`**, **`cumulative_refund_cents=11000 ($110.00)`** vs **`captured_cap_cents=10000 ($100.00)`**, audited replay count (`1`), and late business event count (`1`).

![Golden Pipeline Health tab at 1440px showing active release B preserved while Batch C R4 is quarantined at T10 OVER_REFUND with $110.00 observed vs $100.00 cap on P2](screenshots/golden-health-1440.png)

## 4 · Responsive Mobile Layout (390px)

Verified at `390×844` viewport with stacked KPI cards, readable scoped table scrolling, and zero horizontal document overflow (`scrollWidth <= 395px`).

![Golden Batch B Overview rendered at 390px mobile viewport width showing cleanly stacked KPI tiles and zero horizontal page overflow](screenshots/golden-overview-390.png)

## Isolated Reviewer / Practice Mutation Exercise (`R3 = 1500`)

To prove live SQL recalculation without mutating `golden`, copy `tests/fixtures/golden/{A,B}` to a temporary directory, change `R3` from `1000` to `1500` cents in the copied `B/refunds.csv`, and run:

```powershell
uv run --locked --offline travel-dwh run --mode golden --dataset latihan15 --fixture-root "<temp-copy>" --batch A
uv run --locked --offline travel-dwh run --mode golden --dataset latihan15 --fixture-root "<temp-copy>" --batch B
```

Verified controls on `latihan15` Batch B: total effective refunds **`$185.00`** (`18500` cents), net collected **`$315.00`** (`31500` cents), 1 Jan cohort net **`$265.00`** (`26500` cents), and 10 Jan CARD cash flow **`-$35.00`** (`-3500` cents), while the baseline `golden` business digest remains unchanged.
