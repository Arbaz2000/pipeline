# DESIGN.md — PulseStream (Casio F-91W Module 593 Edition)

> **Reference Object:** 1989 Casio F-91W digital LCD quartz watch face housed inside a matte black resin bezel.
> **Aesthetic Mandate:** High-density, utilitarian hardware telemetry instrument. Every pixel serves real Redis, BullMQ, and Apache Kafka state inspection. Zero generic SaaS fluff.

---

## 1. Strict Color Tokens (No Other Hex Codes Permitted)

All UI surfaces, borders, typography, charts, and indicators MUST derive exclusively from these tokens:

| CSS Variable | Value | Role |
| :--- | :--- | :--- |
| `--bezel-bg` | `#141517` | Matte black resin outer watch housing & page backdrop |
| `--bezel-panel` | `#1E2024` | Recessed module framing, pusher button faces, and bezel plates |
| `--bezel-line-blue` | `#1D5B9E` | Classic F-91W silk-screened accent pinstripe & primary framing rule |
| `--bezel-line-gold` | `#B5892E` | Secondary silk-screened mode rule & sub-caption accent |
| `--bezel-text` | `#E5E7EB` | Crisp white silk-screened bezel typography & markings |
| `--lcd-bg` | `#9BA592` | Reflective olive-grey liquid crystal display surface |
| `--lcd-bg-lit` | `#78E046` | Green micro-LED backlight pulse (`150ms` flash on Redis lock acquisition) |
| `--lcd-ink` | `#181C16` | High-contrast polarized black liquid crystal segments & ink |
| `--lcd-ghost` | `rgba(24, 28, 22, 0.11)` | Inactive `8888` 7-segment ghost traces behind active digits |
| `--lcd-alert` | `#9E2A2B` | Hard crimson segment for dead-letter failures, rate limits, & lag spikes |

---

## 2. Typography

* **Bezel Silk-Screen Labels:** `'JetBrains Mono'`, `'IBM Plex Mono'`, `ui-monospace`, `monospace`
  * Uppercase, `letter-spacing: 0.08em`, crisp weights (`500`–`700`).
* **LCD 7-Segment Numeric Readouts:** `'DSEG7 Classic'`, `'Orbitron'`, `ui-monospace`, `monospace`
  * Always set `font-variant-numeric: tabular-nums;` so digits never jitter horizontally.
  * Always layer an inactive ghost mask (`8888`, `88:88`, `888.8`) rendered in `--lcd-ghost` directly underneath active `--lcd-ink` digits.
* **LCD Matrix / Keyspace Tables:** `'JetBrains Mono'`, `'IBM Plex Mono'`, `monospace`
  * Tabular numerals, tight vertical rhythm, high-contrast `--lcd-ink` on `--lcd-bg`.

---

## 3. Hardware Geometry & Tactile Rules

* **Corner Radii:**
  * `2px` maximum `border-radius` on outer bezel LCD cutouts.
  * `0px` `border-radius` on all tables, buttons, dividers, segmented bar cells, and badges.
* **Physical Side Pushers (`LIGHT`, `MODE`, `ALARM ON-OFF`, `START/STOP`):**
  * Styled as chamfered matte resin hardware buttons with `1px solid` hairline edges, crisp silk-screened labels, and immediate `transform: translateY(1px)` active press feedback.
  * Clearly map each pusher to its simulator endpoint:
    * `START/STOP` → Toggle random traffic (`POST /sim/start` / `POST /sim/stop`)
    * `LIGHT` → 100x Flash Burst (`POST /sim/burst`)
    * `MODE` → Pause / Resume `notification-group` consumer (`POST /sim/toggle-consumer`)
    * `ALARM ON-OFF` → Reset stock & counters (`POST /sim/reset`)
* **Recessed LCD Viewports:**
  * Three primary recessed olive-grey `#9BA592` LCD screens:
    1. **MOD-01 // REDIS INTERNALS** (Stock 7-segment counter, memory KB, lock status + `150ms` `#78E046` micro-LED flash, live `SCAN` + `TTL` keyspace table).
    2. **MOD-02 // BULLMQ QUEUE** (5-column flat LCD matrix: `WAIT`, `ACTIVE`, `DELAYED`, `COMPLETED`, `FAILED`, retry attempt counters `n/3`, live ZSET delayed countdown timers).
    3. **MOD-03 // KAFKA STREAM** (Topic `order-events`, 3 partitions `P0` / `P1` / `P2` watch-chime segmented bar graphs with `HWM`, `analytics-group` & `notification-group` committed offsets, and crimson `#9E2A2B` `LAG` alerts).

---

## 4. Impeccable Anti-Slop Prohibitions

Strictly forbidden anywhere in CSS or TSX:
1. **No gradients** (no purple/teal/cyan/mesh gradients, no glowing neon aura).
2. **No glassmorphism** (`backdrop-filter: blur(...)`, translucent frosted cards).
3. **No soft SaaS drop shadows** (only crisp 1px inset/bevel hardware borders).
4. **No rounded pill badges** (`rounded-full`, `rounded-xl`, `rounded-2xl`).
5. **No nested cards** (`card > card > card` hierarchy). Use flat 1px hairlines (`--lcd-ink` or `--lcd-ghost`) to divide LCD zones.
6. **No decorative background grids**, floating orbs, or ambient marketing animations.
7. **No unapproved hex colors** outside Section 1.

---

## 5. Impeccable Workflow Reference

```bash
# Optional local CLI checks when installed:
npx impeccable install
npx impeccable detect
```
