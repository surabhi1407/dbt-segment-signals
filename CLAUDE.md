# dbt-segment-signals

Open source dbt package that transforms Segment warehouse data (tracks, identifies, pages, users)
into behavioral signals — recency, frequency, sessions, engagement scores, and lifecycle tiers.

Target: hub.getdbt.com. Warehouse: BigQuery (v0.1). Sources: Segment native warehouse destination.

This project is part of Surabhi's personal development portfolio. See parent workspace context
in ~/c_brainstorm/CLAUDE.md.

---

## Project Conventions

### dbt Standards

- Always use `ref()` for model-to-model references — never raw table or dataset names
- Always use `source()` for raw Segment tables — never hardcoded project.dataset.table
- No `SELECT *` — always explicit column lists
- SQL keywords in UPPERCASE: SELECT, FROM, WHERE, LEFT JOIN, GROUP BY, etc.
- CTEs over subqueries — one CTE per logical step, named for what it does
- Models are always plural: `sessions` not `session`, `identities` not `identity`
- Prefix rules: `stg_` staging, `int_` intermediate, `segment_signals__` marts
- Materializations: staging → view, intermediate → ephemeral, marts → table

### Simplicity Rules

- Write the minimum code that satisfies the requirement — no speculative abstractions
- One model, one purpose — if you cannot describe it in one sentence, split it
- Prefer readable SQL over clever SQL — future contributors will thank you
- Before creating a new model, check if the logic already exists in an intermediate model
- Before adding a column, check if it can be derived from existing columns
- Before writing a macro, check dbt_utils — it probably already exists

### Plan Before Code

- Read existing models in the affected layer before touching anything
- Map the lineage: what does this model depend on, what depends on it
- Never create a new file without knowing exactly where it fits in the DAG

---

## Testing Rules — Tests Are Contracts

Tests are not optional. They define the expected behaviour of each model.

Every model MUST have at minimum:
- `not_null` on the primary key
- `unique` on the primary key

Mart models additionally require:
- `accepted_values` on all categorical columns (lifecycle_tier, platform, session_source)
- `relationships` test linking back to the intermediate model it derives from

Tests live in `schema.yml` alongside the model. No model ships without tests.

```yaml
# Example — every mart model follows this pattern
models:
  - name: segment_signals__behavioral_metrics
    description: "One row per user. Behavioral engagement metrics from Segment events."
    columns:
      - name: user_id
        description: "Resolved user identifier. Primary key."
        tests:
          - not_null
          - unique
      - name: lifecycle_tier
        tests:
          - accepted_values:
              values: ['new', 'active', 'at_risk', 'dormant', 'churned']
```

---

## Documentation Rules

- Every model needs a `description:` in its schema.yml — what is it, what is its grain
- Every column in mart models needs a description — what it means, what unit, what nulls mean
- Intermediate models: model-level description minimum
- Staging models: document the source table, grain, and any cleaning/renaming done

---

## Security and Secrets

- Never commit `profiles.yml` — add to `.gitignore` immediately
- Never commit `.env` files
- Never hardcode project IDs, dataset names, or credentials in SQL or YAML
- All environment-specific values go in `dbt_project.yml` vars or profiles
- No credentials in model logic — use variables and sources

---

## PII Rules

Segment `identifies` contains personal data (email, name, phone). Handle it carefully.

- Mark PII columns in schema.yml with `meta: {pii: true}`
- Never SELECT PII columns (traits_email, traits_name, traits_phone) into mart models
- Behavioral metrics marts contain user_id only — no traits
- If traits are needed, expose via a separate `segment_signals__user_traits` model
  with explicit documentation that it contains PII
- Use hashing macros (dbt_utils.generate_surrogate_key or custom) if anonymisation needed

```yaml
# Mark PII in staging schema.yml
columns:
  - name: traits_email
    description: "User email from identify() call."
    meta:
      pii: true
```

---

## Out of Scope — Do Not Build

These are explicitly excluded. If a request touches these areas, flag it.

- Marketing attribution (first touch, last touch, multi-touch) — see dbt's warning
- UTM-based campaign performance models
- Ad platform data joins (Google Ads, Meta, TikTok)
- Revenue or LTV models (require event-specific properties, not generic)
- Individual Segment event table logic (user's responsibility to extend)
- Mobile screen() support (v0.2)

---

## Package Variables Reference

All configuration lives in dbt_project.yml vars under the `segment_signals` namespace:

```yaml
vars:
  segment_signals:
    schema: "segment"
    tracks_table: "tracks"
    identifies_table: "identifies"
    pages_table: "pages"
    users_table: "users"
    session_inactivity_minutes: 30
    session_source: "pages"           # or "tracks" for mobile-only setups
    high_value_events: []
    medium_value_events: []
    low_value_events: []
    engagement_lookback_days: 90
    churn_threshold_days: 60
```
