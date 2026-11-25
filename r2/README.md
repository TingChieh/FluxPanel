# PR #16: panel-wide visual QA (round 2)

**Builds compared**
- Base: `bac09d83b94fd457443d0a2e221ee10c54f89eb5`
- Head: `28bfdd91e9dbfbb90b00c5ae6fa7a231a7836249`

Each was built from a clean worktree of its own commit. The only runtime difference is `frontend/src/hooks/useTheme.tsx`; #15 touched a story only.

**Environment**
- Real headless Chromium (Playwright).
- Viewports: 1440×900, 768×1024 and 390×844.
- Themes: light, dark and ultra-dark.
- Both panels ran side by side on byte-identical copies of one seeded SQLite DB.
- Before and after the runs, both DBs had 4 inbounds, 8 clients, 2 groups, 2 nodes, 5 host rows and 2 accounts. Every delete/confirm dialog was opened and then dismissed.

**Seed (placeholder data only)**
- Inbounds: VLESS / VMess-WS / Trojan / a disabled Shadowsocks inbound.
- Clients: 8, covering expired, near-limit, disabled, a long name, comments and groups.
- Logical accounts and landing children.
- Hosts: 2 with tags.
- Nodes: an offline node and a disabled node, both pointed at a closed 127.0.0.1 port.
- Traffic: 5 hourly + 30 daily buckets × 2 nodes.
- Audit: dailies, client IPs (documentation IP ranges) and alerts.
- Geodata: public `geosite.dat` (1,555 categories) and `geoip.dat` (260 categories).
- SubPage: placeholder client `sub-001`.

**Coverage:** 64 states, each in base and head, at 3 viewports × 3 themes. That is 1,152 captures and 570 comparable pairs. For each pair:
- full-page or viewport screenshot
- axe `color-contrast` (violations and passes)
- every visible Switch, measured thumb vs track over the real composited surface
- Checkbox border and fill
- a real pointer hover on the first unchecked Switch and the first unchecked Checkbox in the active modal, drawer or page, with `:hover` asserted
- a layout signature (rect + text of every visible text node)
- clipping and ellipsis
- document and overlay horizontal overflow
- console and page errors

## Result: no regression from #16

| Check | Result |
| --- | --- |
| New console or page errors (head vs base) | **0** |
| New axe violations (matched by text + fg + bg) | **0 from the token change.** 5 differ, all the dashboard's live Xray Start/Restart/Stop button (`#1668dc`, `#dc4446`). It flips between Error and Stopped because no Xray binary is installed; it appears on base in the other state. |
| New horizontal overflow / new clipped text | **0 / 0** |
| Layout identical | 540 of 570 pairs. The other 30 are explained below. |
| Faint text (`colorTextTertiary` / `colorTextDescription`) min ratio, head | **0 samples below 4.5** (n=175 per theme) |
| Hovered unchecked Switch (thumb vs track), head < 3 or worse than base | **0** |

The 30 layout differences:
- **27 are the dashboard** (main, Backup, Config): live CPU, RAM and speed values, and the Xray state text.
- **1 is login:** the headline rotates between "Welcome" and "Hello".
- **1 is the light-phone Clients "more" menu:** it opened above in one build and below in the other.
- **No change in position or size** traces back to the token change.

### Measured ratios (min..max over every sample, base → head)

| Role | Light | Dark | Ultra-dark |
| --- | --- | --- | --- |
| Faint text | 5.03–5.32 → 5.03–5.32 | **4.02–4.47 → 5.61–6.51** | **4.42–4.55 → 5.37–5.50** |
| Switch unchecked, rest | 1.834–1.911 → same | 5.996–6.737 → same | 7.636–8.599 → same |
| Switch unchecked, **hover** (58 hovers) | 5.321–5.493 → same | 3.332–3.587 → same | 3.885–4.193 → same |
| Switch checked, rest | 4.104 → same | 5.188 → same | 5.188 → same |
| Checkbox unchecked border (291) | 1.351–1.412 → same | 1.874–2.494 → same | 1.729–2.026 → same |
| Checkbox unchecked, **hover** border (13) | 3.932–4.104 → same | 2.619–3.485 → same | 3.350–3.925 → same |
| axe violations, all states | 620 → 620 | **2,020 → 882** | **862 → 653** |

The hovered Switches were "Enabled" (66), "Start After First Use" (27), "Exclude from subscriptions" (18), "Allow private address" (9), "Skip client IP sync" (9) and 45 unlabelled. No Radio renders in any exercised state.

Disabled and placeholder text stays at 25% (`colorTextQuaternary`), unchanged. Secondary text stays at 65%.

## Pre-existing issues, identical on base (not caused by #16)

1. **GeoBrowser crashes** with React #301 ("too many re-renders") whenever every geodata file reports an error. One trigger is a symlinked `.dat`, which the rooted file access rejects with "path escapes from parent".
   - Cause: `GeoBrowserModal.tsx` adjusts state during render. `else if (open && !file && files.length > 0) setFile(preferredFile(files, kind))` runs every render while `preferredFile` returns `undefined`.
   - Evidence: `preexisting/geobrowser-crash-{base,head}-dark-desktop.png`.
   - QA continued with regular files.
2. **Phone layout:**
   - `/groups` overflows horizontally at 390px (454px). Group dialogs inherit it.
   - The floating menu button covers the first stat label ("Clients") on `/clients`.
   - The Client Information modal scrolls horizontally at 390px (417px of content in a 390px wrapper).
3. **Hosts "Add" on tablet and phone** is an icon-only primary button with no accessible name.
4. **Contrast failures from other colour families**, unchanged by the token:
   - purple/blue protocol and group tags: 3.38 / 4.16
   - text dimmed with opacity (`sub-00x`, comments, routing "any"/"IP"): 3.05–4.49
   - antd dark primary `#1668dc` as tab/link text: 2.57–3.66
   - danger `#dc4446` menu/confirm text: 3.15–4.48
   - Config-editor line numbers: 3.08 / 3.66
   - quaternary-level form labels ("Local panel", filter section labels): 2.21 / 2.28
   - light-mode green tags and primary links
5. **antd defaults below 3:1:**
   - light unchecked Switch at rest (1.83)
   - Checkbox unchecked borders (1.35–2.49)
   - dark hovered Checkbox (2.62)

## Not exercised (Visual QA 未完成 for these states only)

- **Nodes row expand on tablet/phone (6 pairs):** those layouts render nodes as cards with no expandable row. "More Information" is the closest control, but no expand state exists to check.
- **Real Xray running state:** no Xray binary in the sandbox, so the dashboard Xray controls are only seen in Error and Stopped.
- **Destructive confirmations:** opened and dismissed, never executed, to keep both DBs identical.

## Files

- `compare.json`: per-pair metrics (570 rows) plus the summary.
- `compare-table.md`: one row per state.
- `sheets/*.png`: base | head contact sheets for 30 key states. Rows are dark, ultra and light desktop, dark and ultra phone, and dark tablet.
- `preexisting/`: GeoBrowser crash captures.

The full capture set (1,152 PNG + per-run JSON) is local only, at `~/.cache/fluxpanel-qa/evidence/{base,head}/<theme>-<viewport>/<state>.png`. It is not published because the dashboard captures show the host machine's live system metrics.
