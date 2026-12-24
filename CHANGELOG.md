# Changelog

All notable changes to `nirs4all-benchmarks` (the Arena) are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); this project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed
- **Breaking:** the extra `repository` is now `recipes`, for nirs4all-recipes `>=0.3,<0.4`.
  `register_repository_pipeline` is `register_recipe`, `list_repository_pipelines` is
  `list_recipes`, and their `repository_root` is `recipes_root`. The default collection
  is `recipes`. The old names are not kept.
- The extras ask for Methods 1.11, nirs4all 1.11, DAG-ML 0.13 and Datasets 0.5.

### Added
- `ingest-workspace` reads the workspaces of nirs4all 1.11. They are Core projects, which
  nirs4all reads: install the `nirs4all` extra. Runs with several targets are refused.
  Workspaces with a `store.sqlite` are read as before.

### Fixed
- The identity of a `.n4a` upload comes from `train_pipeline.json` when the archive has it.
  The `pipeline.json` of these archives only names the model, so two archives with other
  preprocessing or parameters got the same identity. Upload such archives again.

## [0.1.13] — 2026-11-19

### Changed
- Select the tested Methods 1.5 series for the optional `ranking` extra,
  DAG-ML 0.5 for the `dagml` adapter extra, and Python SDK 1.6 for the
  `nirs4all` adapter extra. Producer integrations remain optional and lazy.
- Arena's ranking, relative-gain and component-analysis numerical routes are
  unchanged by this owner cohort. No scoring, wire, store, residual, identity
  or privacy contract changes; stored and public historical evidence is retained.

## [0.1.12] — 2026-11-10

Supersedes the unpublished 0.1.11 preparation at immutable tag `v0.1.11`
(`16655b0`), whose full CI failed. Only one package publication is planned for
this coherent 0.1.12 batch; publication remains pending Root's gates.

### Fixed
- Resolve the existing Node executable in the offline test guard and its isolated
  selftest instead of using platform-specific executable paths; keep exact argv
  and child-environment restrictions.
- Align obsolete history/site tests with schema-1 and scientific-publication
  refusals, preserve the original browser/numerical oracles as historical text,
  and test exact ranking-cache delivery with a private synthetic response.

### Changed
- Align VERSION, package-version and citation metadata at 0.1.12. These are test
  and release-metadata corrections, with no scientific runtime behavior change
  and no wire, store, residual, identity or privacy-contract changes.
- Carry forward the data-free `build-site --unavailable-results` route prepared
  for 0.1.11. Scientific result publication remains closed. The old tag stays
  immutable and unpublished; historical chart/parity assertions do not establish
  current acceptance.

## [0.1.11] — 2026-11-09

Release preparation for the bounded public-site closure; publication is pending.

### Added
- `build-site --unavailable-results` builds a data-free public status page without opening a store
  or publishing scientific records. The published 0.1.10 release does not contain this option.

### Changed
- The existing manual Pages workflow builds only the unavailable-results page using the existing
  stylesheet and Arena icon. Scientific result publication remains closed.
- Align package, VERSION and citation metadata at 0.1.11. Published 0.1.10 artifacts and history
  remain unchanged; no wire, store or residual schema version changes.

## [0.1.9] — 2026-11-03

Packaging fix: the results database no longer ships on PyPI.

### Fixed
- The measured catalog data pack (`data/`, 1.9 MB `runs.jsonl.gz` plus its manifest and README) feeds
  the public website only, but 0.1.8 included it in the source distribution. It is now excluded from the
  sdist (together with `scripts/collect_history.py` and the two tests that need the pack,
  `tests/test_history.py` and `tests/test_static_engine_parity.py`); the wheel never contained it. The
  repository keeps all of it: the Pages build still imports `data/`, and the Docker image still copies it
  for manual ingestion. The publish workflow now fails the build if a distribution contains the pack.

## [0.1.8] — 2026-11-02

Replace the synthetic demo snapshot on the public site with measured catalog runs, and make the
dataviz scale to them.

### Added
- Measured catalog data pack (`data/catalog-history-2026-09/`): 10,824 producer-reported held-out
  test executions on 104 `nirs4all-datasets` catalog datasets (153 dataset/source/target tasks, 32 method
  labels, seeds 0/1/2, 32,286 metric observations), each an `ArenaRunExport` v1 with its source CSV
  line and SHA-256. `n4a-benchmarks ingest-history <dir>` verifies the archive checksum and execution
  count, then ingests it idempotently through the normal ingestion gate as a user run collection; no
  fitted weights, residuals, spectra or target vectors are included. `scripts/collect_history.py`
  regenerates the pack from the local lab sources. The Pages workflow and the Docker image now build
  from this pack instead of the synthetic fixtures. Three datasets are excluded because their
  unnormalized RMSE dominated every cross-dataset chart: EcoSIS 3D canopy reflectance (its selected
  target is a UTM easting coordinate; RMSE 4e3–8e5) and the malaria *Anopheles gambiae* sporozoite and
  oocyst datasets (raw, heavily skewed parasite counts; RMSE 4e3–4e4); the reasons are recorded in
  `manifest.json` (`excluded_datasets`).
- nRMSE, RMSE divided by the standard deviation of the target over the whole catalog dataset, as a
  scale-free regression metric. The catalog data pack derives it from the `nirs4all-datasets` card
  statistics (recorded per export in `dataset_card.target_scale`); it is the default lens metric and the
  metric of the Overview findings. Residual-based scoring does not emit it, since its denominator would
  be the standard deviation of the held-out targets, a different quantity; `rpd` is that per-split form.
- Landscape (3D) sorting: X and Y each sort independently by mean score or by axis value, ascending or
  descending (a numeric axis sorted by value is reversed; sorted by score it becomes ranked).

### Changed
- The static site's `bundle.json` is columnar with a shared string table and carries only the columns
  the client engine reads: 88 MB → 13 MB (1.6 MB gzipped) for the catalog snapshot.
- Landscape (3D): categorical axes are labelled only up to 20 values, with short names (dataset names
  instead of fingerprints); hover shows full labels. A dataset axis took ~9 s to draw and pipeline or
  parameter-detail axes never finished. The 3D scene is updated in place instead of rebuilt.
- Tables render 200 rows at a time with a "Show more" control (Robustness, Pipelines, Runs, …).
- Network keeps each node's 6 strongest edges and shows labels on hover when there are more than
  40 nodes; Parameter effect defaults to a parameter with at most 30 values and plots the 30 most
  frequent values of larger categorical parameters.

### Fixed
- `n4a-benchmarks ingest-history` rejects an archive that contains the same execution twice.
- The static Composition and operator-network views weight every metric observation equally, like the
  Python queries, instead of averaging per-pipeline means; a test compares both engines on a slice of
  the real pack with uneven pipeline coverage.
- Robustness and the Overview "Most robust" finding ignore pipelines with a single run on a dataset,
  whose zero deviation was read as perfect stability.
- The Pipeline × Dataset matrix, the Leaderboard chart, the Statistics violins and the Operator-effect boxes
  no longer merge rows that share a label: the pack has 3,695 pipelines but 31 labels, so equal labels now
  carry a short hash. The Operator-effect chart puts the best operator at the top, and the Leaderboard's
  extrema columns name best and worst observation by metric direction.
- The Robustness view reads the metric direction: for a higher-is-better metric (accuracy, F1, R²) the
  robust corner is bottom-right, not bottom-left.
- The Run explorer builds its histogram and table from every matching run instead of the first 1,000 (the
  service accepts up to 100,000 rows per request); the Python run listing orders best-first before applying
  its limit.
- Security: the service's `/api/upload` no longer reads files on the server. Text sent in a request, and text
  parsed out of an uploaded file, is content and never a path; before, a request naming an existing server
  path made the service read that file and could echo an excerpt in a parse error. Paths still work for the
  local CLI (`allow_paths` in `ingestion.upload`).
- The Overview queries the score level the store has (test when present, else its first level), so a
  CV-only store still shows findings.
- The static Parameter effect and the Python one both read the `param:<name>` run facets: a run contributes
  once per distinct value of the parameter across its stages (the static engine took only the first
  value). A test compares both engines.
- The Landscape surface hover names the categories of each cell (axes with more than 20 values show no
  tick labels), and datasets that share a name show a short fingerprint.
- The static site recovers from a corrupt or blocked `localStorage`, a failed or timed-out snapshot
  download (with a Retry button), and filters saved against an earlier dataset; the Overview split
  finding now states lower and higher RMSE and warns about easier or less independent splits instead
  of calling a split best or worst.
- The lens Dataset filter now applies to every analysis view (Matrix, Parameter/Operator effect,
  Statistics, Parallel, Landscape, Composition, Network, Robustness), in both the API and the static
  engine; previously only Leaderboard, Playground, Runs and Compare honoured it.

### CI
- Update `astral-sh/setup-uv` to 10.3.3 (SHA-pinned) in the CI and Pages workflows.

## [0.1.7] — 2026-10-07

Publish the existing qualification runtime developed since 0.1.6.

### Added

- Include artifact qualification adapters for Python, Rust Core, Studio sidecar and browser WASM, with bounded child diagnostics and isolated runtime staging.
- Include the existing performance comparison and soak runners and their CLI entry points. Numerical workloads, comparison thresholds and qualification assertions are unchanged by this release preparation.

### Fixed

- Bind required Web runtime files and the declared Web commit to the selected Git source archive.
- Return a nonzero exit for refused performance comparisons while retaining their report.
- Document the delivered Archive V2 comparison interface and its bounded numerical and timing policy.

### Changed

- Align package, VERSION and citation metadata for the public runtime delivery.

## [0.1.5] — 2026-07-07

Patch release for the V1 RC benchmark lane.

### Added

- Add a benchmark score-agreement gate for performance comparison reports so regressions between
  nirs4all and dag-ml/native results are caught before publication.

## [0.1.4] — 2026-07-06

Patch-version release candidate preparation for current HEAD.

### Changed

- Bump package and citation release metadata from 0.1.3 to 0.1.4.
- Add a lightweight metadata consistency check for the release version sources.

Second + third iterations — richer ingestion surface, deep faceted dataviz, the
ecosystem visual identity, and graph/3D visualizations.

### Added (iteration 6 — static GitHub Pages site + roadmap)

- **Static, client-side deployment.** `n4a-benchmarks build-site` snapshots a store to JSON and copies
  the SPA; a new client-side engine (`web/lib/static-engine.js`) answers every query in the browser
  from that snapshot (verified at parity with the Python `Queries`), so the whole dataviz runs on
  **GitHub Pages with no backend**. A `pages.yml` workflow builds + deploys to
  **benchmarks.nirs4all.org** (CNAME); `config.js` flips the SPA into static mode.
- **Prototype notice + roadmap everywhere** — a dismissible prototype banner, and a documented plan
  ([docs/ROADMAP.md](ROADMAP.md), README, deployment docs): *static client-side now → a live server
  managing runs / pipelines / meta-analyses with `nirs4all-repository` & `nirs4all-datasets` next.*
- **Fixed** a real `operator_effect` bug (it counted the `input` pseudo-operator `X`); now excluded,
  matching `operator_graph`/`composition`.

### Changed (iteration 5 — meta-analysis UX overhaul)

- **Single shared lens** — a sticky context bar (Metric · Score level · Dataset) now drives **every**
  analysis view; the per-view metric/scope/dataset selectors were removed (major declutter). Set the
  lens once; the whole app follows.
- **Meta-analysis IA** — nav reorganized into a narrative (Start · Rankings · Drivers · Structure ·
  Runs · Catalog · Contribute) and every view reframed around the question it answers.
- **Overview is now a findings dashboard** — headline insights (top pipeline, best model family, best
  preprocessing, augmentation effect, split sensitivity, most robust), each linking to the relevant view.
- **Professional charts** — centralized Plotly theme (muted grid, readable hover, brand colorway),
  small consistent markers (no more oversized dots), tidy legends/colorbars.
- **Fixed Composition** — the sunburst/treemap rendered blank because the `branchvalues:"total"` root
  value was 0; the root now totals its children.

### Added (iteration 4 — stats, more 3D, polish, prototype/version)

- **Statistics view** + `/api/stats` (`Queries.stats`) — score distribution (histogram), spread per
  dataset (violin), and Pearson correlation of every numeric facet with the score, plus summary tables.
- **More 3D** — Landscape gains a **Z-axis facet** for a true 3-facet 3D scatter (x × y × z, colored
  by the metric), alongside the 2-facet surface.
- **Official logos** — nav, favicon, OG image and footer now use the canonical ecosystem brand set
  (`nirs4all-org/assets/brand/nirs4all-benchmarks/`), wired like the other ecosystem pages.
- **Prototype notice + version tracking** — a "prototype" badge in the nav + footer, a version chip
  fed from `/api/healthz` (VERSION → `version.py` → `__version__`), and a footer with version,
  ecosystem links, changelog, and license. Mirrors the `version-guard` CI guardrail.
- **Serious polish pass** — refined cards/hover, footer, skeleton shimmer, unobtrusive Plotly modebar,
  gradient hero, and consistent ecosystem theming.

### Added (iteration 3 — identity + graphs)

- **Ecosystem restyle** — the SPA now wears the **nirs4all.org** identity: teal `#0d9488`
  primary (+ cyan/green/indigo/amber), warm paper background with grid ruling + aurora glow,
  glassmorphic nav, IBM Plex Sans / Inter / JetBrains Mono, gradient-clip headings, ecosystem nav
  links, and a gradient hero on the overview.
- **3D + graph dataviz** — three new views: **Landscape (3D)** (Plotly `scatter3d`/`surface` of the
  score over two facets), **Composition** (sunburst/treemap of stage-role → operator usage, colored
  by score), and **Network** — a clustered **mega-graph** (Cytoscape, force-directed) of pipelines
  (edges = shared-operator Jaccard, clusters = model family) and operators (edges = co-occurrence,
  clusters = stage role).
- **Graph/composition analytics** — `Queries.pipeline_graph/operator_graph/composition` +
  `/api/graph` and `/api/composition`. Plotly upgraded to the full build; Cytoscape.js vendored.

### Added (iteration 2 — ingestion + faceting)

- **Unified upload + run/store/display state machine** (`ingestion/upload.py`, `POST /api/upload`,
  CLI `ingest-pipeline`): auto-detects a `.n4a` bundle (with **or** without fitted artifacts —
  weights stripped), a raw nirs4all pipeline as a Python list / JSON / **YAML**, a dag-ml
  `ExecutionBundle`, or an `ArenaRunExport`. Results-bearing inputs are ingested; bare pipelines are
  registered and **planned** against target datasets, with already-run detection per pipeline×dataset.
- **`planned_runs`** table + `/api/planned` + a Planned view — the not-yet-run state (a runner
  fulfils a plan and ingests the result; the Arena never runs compute).
- **Role-aware indexing** (`indexing.py`) — every node is classified
  (preprocessing / augmentation / scaler / feature-selection / model / merge) and materialized into a
  long **`run_facets`** table, so the benchmark is groupable by *any* dimension.
- **Faceted analytics** — `Queries.facets/facet_values/pivot/parallel` + `/api/facets`,
  `/api/pivot`, `/api/parallel`.
- **New dataviz** — a **Playground** (pivot/group-by any facet: split × aug × pp × model × param;
  bars / line / heatmap), **Parallel coordinates** across dimensions → score, a Planned view, and a
  rewritten **Upload** view driving the unified endpoint. Plotly upgraded to the full build
  (parcoords/violin).
- **Rich demo fixtures** (`generate_demo_exports`, `n4a-benchmarks fixtures` default) — a ~128-run
  factorial over datasets × seeds × splits × {preprocessing chains, augmentation on/off, models,
  parameter sweeps} so the playground has a real space to explore. The small deterministic set
  (`--basic`) remains the frozen regression contract.

## [0.1.0] — 2026-06-16

First implementation — the Arena goes from design docs to a working v1.

### Added

- **Identity spine** (`identity/`): canonical-JSON SHA-256 hashing, the six-field
  `run_condition_hash` composition, and a topology-aware, producer-agnostic
  `pipeline_dag_hash` (Merkle hash over a normalized graph; id/order-invariant; order-insensitive
  merge handling; linear-list lifting; records `engine_graph_fingerprint` and nirs4all `get_hash`).
- **Ingestion contract** (`contract/`): the frozen `ArenaRunExport` v1 — pydantic models + an
  authoritative JSON Schema + the sample-keyed `residuals.parquet` column contract.
- **Store** (`store/`): `arena.sqlite` (full DESIGN §6/§7 dimension + fact schema, dedup-by-hash
  upserts, forward-version guard) + `ResidualStore` (sample-keyed Zstd Parquet) + a `Queries`
  serving facade (leaderboard, matrix, operator/parameter effect, robustness, run detail,
  residual compare). **No artifacts are ever stored.**
- **Ingestion pipeline** (`ingestion/`): the verify → dedup → resolve → validate → pseudonymize →
  strip → commit → report state machine; idempotent; leakage-honest (quarantine for releases);
  store-global pseudonymization; score recomputation with supersede.
- **Dual-compatibility adapters** (`adapters/`): Adapter A (nirs4all workspace), Adapter B
  (dag-ml `ExecutionBundle`), and `.n4a` recipe extraction (weights stripped).
- **Scoring** (`scoring/`): NumPy-only regression + classification metrics, versioned
  `ScoreComputationSpec`.
- **Datasets** (`datasets/`): `DatasetCard` / `DatasetFingerprint` models + an optional
  `nirs4all-datasets` catalog loader and a deterministic mock.
- **Service** (`service/`): a FastAPI app exposing the full query API + `POST /api/ingest`, serving
  the dataviz SPA.
- **Dataviz web app** (`web/`): a no-build vanilla-JS + Plotly SPA — overview, leaderboard,
  pipeline × dataset matrix, parameter/operator effect, robustness, run explorer, residual
  complementarity compare, dataset/pipeline catalogs, DAG-rendering run detail, and upload.
- **CLI** (`n4a-benchmarks` / `n4a-arena`): init, ingest-export, ingest-workspace, ingest-bundle,
  inspect-n4a, fixtures, stats, leaderboard, serve.
- **Fixtures**: a deterministic 2-dataset × {PLS sweep, branch/merge, stacking} grid with synthetic
  OOF residuals, with frozen `run_condition_hash`es as a regression contract.
- **Docs**: ARCHITECTURE, CONTRACT, IDENTITY, INGESTION, ADAPTERS, API, DATAVIZ, DEPLOYMENT, CLI.
- **Ops**: Dockerfile, docker-compose, GitHub Actions CI (green gate × Python 3.10–3.12 +
  frontend syntax check + Docker smoke test).

[0.1.5]: https://github.com/GBeurier/nirs4all-benchmarks/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/GBeurier/nirs4all-benchmarks/compare/v0.1.3...v0.1.4
[0.1.0]: https://github.com/GBeurier/nirs4all-benchmarks/releases/tag/v0.1.0

### Unreleased: local project service

- Add optional project-token scoped local Arena access and per-export submitted metadata.
- Use fresh-only Arena store schema 3 while retaining ArenaRunExport wire schema 2;
  existing schema 1 and 2 stores are refused without migration.

- Correct Arena metadata binding consistency, replay ordering, dataset association labels, and bounded integer handling. Unreleased schema 3 stores with an earlier fingerprint are refused.

- Remove per-run RNG links from split and CV dimensions and refuse conflicting declared facts for adopted split, CV and refit IDs. Earlier unreleased schema 3 fingerprints are refused.

- Record private per-export label and unit context, reject conflicting task units,
  and scope first-accepted labels in API responses. The legacy shared-label
  privacy limitation remains open for joint resolution.

- Refuse contradictory metric units within a task and prevent aggregate score
  readers from pooling different tasks or reported units.
