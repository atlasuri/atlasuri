# <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/admin-api.svg" width="26" height="26" alt="Admin UI" /> Admin UI & Run Replay

The Atlasuri Admin UI (`ui/`) is built with React 19, TypeScript, Vite, Tailwind CSS v4, `shadcn/ui`, Recharts, and `js-yaml`, and is embedded directly into the single `atlasuri` binary via `rust-embed`. Zero external CDNs are required at runtime.

## Key Features

- <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/throughput-rps.svg" width="18" height="18" alt="Metrics" /> **System Health & Live Metrics:** Core Engine, Sled, Postgres, and MCP status cards alongside CPU, Memory, Network I/O, and Test Lifecycle charts.
- **Prometheus `/metrics` Exposition:** `GET /metrics` exports Prometheus `0.0.4` gauges, counters, and live per-step latency histograms (`atlasuri_steps_total` and `atlasuri_step_duration_seconds` labeled by `protocol`, `namespace`, `step`, and `env`, plus `atlasuri_process_cpu_percent` and `atlasuri_process_memory_used_bytes` RSS) for Grafana dashboards.
- <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/status-verify.svg" width="18" height="18" alt="Status" /> **Gradient Failed Status Pills:** Failed runs display `Failed · {pct}%` with a green-to-rose linear gradient indicating the percentage of steps that succeeded.
- <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/replay-traffic.svg" width="18" height="18" alt="Replay" /> **Single & Batch Run Replay:**
  - Click the highlighted **Replay** button on any replayable row or in the detail header to re-run immediately (`POST /api/v1/tests/runs/{run_id}/replay`).
  - Use **Replay with overrides** to customize `virtual_users`, `mock_strategy`, `trace_mode`, `strict_variables`, and initial context variables (`POST /api/runs/{run_id}/replay`).
  - Select multiple rows for batch replay (`POST /api/v1/tests/runs/replay`), with per-run outcomes (`202` / `207 Multi-Status` / `429`).
  - Follow parent (`Replayed from`) and child (`Replays`) lineage links in the Run Inspector.
- <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/context-diff.svg" width="18" height="18" alt="Context Diff" /> **VU Step Timeline, Failure Classification & Context Diffs:** Inspect per-VU step latency, `failure_class` (`system` vs `business`) and `error_kind` (`transport`, `timeout`, `rate_limited`, `auth`, `tls`, `config`, `protocol`, `business`, `cancelled`) badges, the `Class / Kind` column in Recorded Failures, assertions (with scrubbed secret values), added/modified/removed context variables, and redacted request/response traces (URL credentials/query params, `Bearer`/`Basic` tokens, headers, JSON/form/XML/SQL bodies). `trace_mode: off` omits context snapshots while keeping scrubbed summary and `failure_groups` metrics.
- **Managed Test Cases, Suites & Schedules:** Create and edit versioned YAML test cases (`draft|active|archived`), filter by tag or `story_ref`, inspect immutable `v1`/`v2` snapshots, run suites with aggregate pass/fail gates, manage cron and one-time schedules (`timezone`, trigger history), and trace lineage back from `RunInspector`.
- **Collapsible Sidebar & Product Version:** Collapse the left menu to icon-only mode; the current `Atlasuri v<version>` badge is pinned at bottom-left.


## Display and run inputs

Open **Settings** in the sidebar to preview theme, fonts, text size, and table density.
The browser remembers display settings and page selections. Open **General** to reset display settings.
Profiles & Connections can remove an empty environment. The active selection returns to `default`.

Run a managed test case to enter template variables, path values, query parameters, and headers.
Use **Replay with Overrides** to review original variables and replace a named HTTP request body.
Choose JSON or raw text for the body. These edits apply to the selected execution.
See [the cookbook](https://github.com/atlasuri/atlasuri/blob/master/COOKBOOK.md#supply-test-case-inputs).
