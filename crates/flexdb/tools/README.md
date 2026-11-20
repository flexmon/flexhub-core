# FlexDB Query Console

A self-contained, single-file browser UI for exploring a running FlexDB instance: browse its catalog, run SQL, and view results as a table, chart, or map. No build step, no install, no server of its own — it's a static HTML file that talks directly to a FlexDB endpoint's HTTP API.

## Quick Start

1. Have a FlexDB instance running and reachable (e.g. `http://localhost:8090`)
2. Open `flexdb-query.html` directly in a browser (double-click it, or `open`/`xdg-open` it)
3. Set the **Endpoint** field in the header to your FlexDB URL
4. Write SQL in the editor and press **Run** (or `Ctrl+Enter`)

To serve it over HTTP instead of `file://` (e.g. to avoid browser file-access restrictions), run any static file server from this directory, e.g. `python3 -m http.server 8000`.

The [flex-local-demo](../../../flex-local-demo/README.md) walkthrough has a `make ui` shortcut that launches this file pre-pointed at a local demo FlexDB instance with worked example queries.

## Features

- **Catalog Browser** — sidebar tree of catalog sources → schemas → tables/views, collapsible, searchable; click a table to insert it into the query, `Ctrl`+click to open it in a new tab
- **Multi-tab SQL Editor** — multiple query tabs, renameable, persisted in `localStorage` across reloads
- **Three Result Views**:
  - **Table** — sortable, resizable columns; click a cell to copy its value; **Download CSV**
  - **Chart** — pick X/Y columns from the result set, rendered with Chart.js
  - **Map** — plots `lat`/`lng` points, H3 cells, and WKT/GeoArrow polygon boundaries on a Leaflet map
- **Keyboard Shortcuts** — `Ctrl+Enter` run, `Alt+N` new tab, `Alt+W` close tab, `Alt+1`..`Alt+9` switch tabs
- **Light/Dark Theme** — follows OS preference automatically
- **Shareable State** — endpoint, open schema groups, and sidebar width persist in `localStorage`; override via URL params `?ep=<url>`, `?sql=<query>`, or reset everything with `?reset=1`

## API Endpoints Used

The tool talks to these FlexDB HTTP endpoints — no FlexDB-side configuration beyond having them enabled is required:

| Endpoint | Purpose |
|---|---|
| `POST /query` | Run SQL, return results |
| `GET /tables` | List tables for the sidebar fallback view |
| `GET /catalog/tree` | Hierarchical catalog browser (sources → schemas → tables) |
| `GET /catalog/files`, `/catalog/files/:id`, `/catalog/source` | Catalog source/file metadata |
| `GET /data/:path` | Fetch underlying file data for a catalog entry |

## Browser Support

- Chrome 90+
- Firefox 88+
- Safari 14+
- Edge 90+

## Troubleshooting

**Blank table list / "failed to fetch"**
- Check the endpoint URL is correct and reachable from your browser (not just from a terminal — CORS applies)
- Open the browser console for the underlying network error

**Map view is empty**
- Confirm the result set has `lat`/`lng` columns, or geometry/H3 columns the tool can parse (WKT, GeoArrow, H3 cell IDs)

**Stale UI after editing the file**
- Hard refresh (`Ctrl+Shift+R` / `Cmd+Shift+R`) — browsers cache aggressively

**Lost query tabs**
- Tabs persist in `localStorage` per-origin; opening via a different URL (e.g. `file://` vs `http://localhost:8000`) is a different origin with its own storage

## Architecture

Single HTML file — no build tooling, no npm, no bundler. Everything (markup, styles, and logic) lives in `flexdb-query.html`.

Dependencies loaded from CDN:
- **Leaflet** — map rendering
- **Chart.js** — chart rendering

State (query tabs, endpoint, UI layout) persists via `localStorage`; there is no backend beyond the FlexDB instance itself.
