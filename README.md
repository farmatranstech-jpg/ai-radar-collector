# AI Radar Collector

Public metadata collector for AI model catalogs and release feeds. Python 3.10+ standard library, SQLite, no keys, no inference calls. Observations are candidates, not verified release announcements.

## Local use
```sh
python3 -m unittest -v
python3 collector.py collect
python3 collector.py report --hours 168
```

State is saved to state/radar.sqlite and the latest bounded report to state/report.json.
The first successful observation initializes a baseline, not a stream of releases.
HTTP 304 is recorded without a new body hash. Errors and partial responses do not overwrite complete catalog snapshots; two comparable absences are required before marking a suspected listing removal. Windowed HF and Atom sources never imply removals. The report has an explicit omitted-events count. Public metadata may be incomplete and dates can describe a listing or entry edit rather than a launch. Verify significant changes against primary sources.

GitHub Actions supports manual dispatch. The workflow uses the standard Linux runner, tests the collector, then commits state to this dedicated repository. No secrets or personal profile are required. The workflow records source health, timings, and HTTP status, not a guarantee of full source coverage.

Sources are defined in sources.json. Data is public catalog and feed metadata, not generated recommendations. All costs represented as source price metadata are separate from actual costs; no model execution occurs.

## Compact report and product discovery

`state/compact.json` is a small, bounded shortlist generated directly from SQLite, with complete per-source and event-kind counts, omitted totals, source health, and independent budgets for new catalog/publisher observations, metadata, listing/price changes, global repositories and product/price observations. The full database and existing bounded report are retained. The Toolradar AI & Automation public JSON feed adds a separate product/plan lane; its first fetch baselines silently and every date is an observation unless an explicit effective date exists. Only factual identifiers, dates and source links are stored; confirm a change at the publisher. No Code MBA is an ordinary search/discovery source, not scraped.
