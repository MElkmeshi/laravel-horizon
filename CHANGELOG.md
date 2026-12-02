# Changelog

All notable changes to this package are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## Unreleased

## 0.1.2 — 2026-12-02

- Added: `silence_jobs` and `silenced_job_names`, a process-wide list of silenced job names that Horizon checks alongside `silenced`. Packages use it to silence their own jobs whatever the order of the providers, as PHP packages push to `horizon.silenced` in their `boot`.

## 0.1.1 — 2026-12-02

- Fixed: `POST /horizon/api/monitoring` read the tag from the body only. It now also reads it from the query string, as PHP's `$request->tag` does.

## 0.1.0 — 2026-12-02

First release: a port of laravel/horizon 5.52.0 with its dashboard, configuration, master supervisor with balanced worker processes, job and failed job lists, tags and monitoring, metrics and snapshots, and the `horizon`, `horizon:status`, `horizon:pause`, `horizon:continue`, `horizon:terminate`, `horizon:clear`, `horizon:snapshot`, `horizon:list` and `horizon:clear-metrics` commands.
