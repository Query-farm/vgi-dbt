<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query dbt Artifacts and dbt Cloud as SQL in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-dbt/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-dbt/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-dbt/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-dbt?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/dbt/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-dbt</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

This worker streams dbt's `manifest.json`, `run_results.json`, `catalog.json` and
`sources.json` into flat tables whose columns stay the same across projects and across
manifest schema versions **v7 to v12** (dbt 1.3 to 1.12). It also reads **dbt Cloud** (Admin
API v2/v3 and the Discovery API), and exposes the `unified.runs` / `unified.task_runs` shape
that the other orchestrator workers share. The artifact half runs offline and needs no
credentials, no network and no dbt install.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/dbt/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'dbt' AS dbt (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-dbt'
);

-- Find your account id
SELECT id, name, plan FROM dbt.cloud.accounts ORDER BY id;

-- Active projects
SELECT id, name FROM dbt.cloud.projects WHERE state = 1 ORDER BY name;

-- Deployment environments
SELECT id, name, deployment_type
FROM dbt.cloud.environments
WHERE type = 'deployment'
ORDER BY id;
```

## Documentation

- **[Orchard: Query dbt Artifacts and dbt Cloud as SQL](https://query.farm/products/orchard/connectors/dbt/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/dbt/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
