# dbt-segment-signals — Design Spec
**Date:** 2026-05-25
**Status:** Approved
**Author:** Surabhi Pandey

---

## Problem

Segment's warehouse destination creates 3 universal tables (`tracks`, `identifies`, `pages`) plus
one individual table per event type. Every team using Segment + BigQuery rebuilds the same
foundational models: identity stitching, sessionisation, behavioral aggregates. There is no
maintained, well-structured dbt package that does this generically.

The existing `dbt-labs/segment` package is abandoned (now forked by Fleetio, thin — sessionisation
only). `HousewareHQ/dbt_segment_metrics` is Fivetran-schema specific and covers only basic counts.

**Gap:** No package delivers identity-stitched, session-aware behavioral metrics + engagement
scoring in a layered, extensible architecture for Segment's native warehouse schema.

---

## What We Are Building

`dbt-segment-signals` — a dbt package that transforms Segment's universal warehouse tables into
customer behavioral signals. Output: recency, frequency, sessions, engagement score, lifecycle
tier, and a data coverage health model.

**Not** a Customer 360 (that requires CRM, transactional, support data — out of scope).
**Not** a marketing attribution package (dbt explicitly warns against packaging this).
**Is** the behavioral intelligence foundation that a Customer 360 or attribution layer sits on top of.

---

## Scope

### v0.1 — Ships first

| Layer | Models |
|-------|--------|
| Staging | `stg_segment__tracks`, `stg_segment__identifies`, `stg_segment__pages`, `stg_segment__users` |
| Intermediate | `int_segment_signals__identities`, `int_segment_signals__sessions`, `int_segment_signals__event_metrics` |
| Marts / analytics | `segment_signals__behavioral_metrics`, `segment_signals__engagement_scores`, `segment_signals__data_coverage` |

### v0.2 — Documented, empty in v0.1
`marts/features/` — rolling window metrics for ML feature inputs (30d/90d event counts per type)

### v0.3 — Documented, empty in v0.1
`marts/activation/` — boolean lifecycle segment membership for reverse ETL

### Explicitly out of scope (all versions)
- Marketing attribution (first/last/multi-touch)
- UTM campaign performance models
- Revenue / LTV (requires event-specific properties)
- Individual Segment event table logic
- Ad platform joins
- Mobile `screen()` support (v0.2 consideration)

---

## Sources

All models source exclusively from Segment's four universal warehouse tables:

| Table | Content | Key columns |
|-------|---------|-------------|
| `tracks` | All `track()` events | `anonymous_id`, `user_id`, `event`, `timestamp`, `context_*` |
| `identifies` | All `identify()` calls | `anonymous_id`, `user_id`, `traits_*`, `timestamp` |
| `pages` | All `page()` calls | `anonymous_id`, `user_id`, `url`, `path`, `referrer`, `timestamp` |
| `users` | Latest traits per user (Segment-generated) | `user_id`, `traits_*` (latest snapshot) |

Individual event tables (e.g. `can_posts_created`) are **not sourced** — they are
implementation-specific and serve as the user's extension point on top of our mart outputs.

---

## Data Flow

```
tracks + identifies + pages + users
              ↓
        staging/ (views, 1:1 with sources, clean + rename)
              ↓
      intermediate/ (ephemeral, business logic)
        identities  → stitch anonymous_id → user_id
        sessions    → group events into sessions by inactivity gap
        event_metrics → per-user event aggregates, rolling windows
              ↓
        marts/analytics/ (tables, BI-ready)
        behavioral_metrics   → one row per user
        engagement_scores    → score + lifecycle tier
        data_coverage        → data quality health per day
```

---

## Model Designs

### Staging

**`stg_segment__tracks`**
- Grain: one row per track event
- Selects from `source('segment', var('tracks_table'))`
- Renames: snake_case all columns, cast `timestamp` to TIMESTAMP
- Retains: `id`, `anonymous_id`, `user_id`, `event`, `timestamp`, `received_at`,
  all `context_*` columns (device, browser, UTMs, IP)
- Drops: Segment internal metadata columns (`uuid_ts`, `_metadata_*`)

**`stg_segment__identifies`**
- Grain: one row per identify() call
- Retains: `id`, `anonymous_id`, `user_id`, `timestamp`, all `traits_*` columns
- PII columns (`traits_email`, `traits_name`, `traits_phone`) marked `meta: {pii: true}`

**`stg_segment__pages`**
- Grain: one row per page view
- Retains: `id`, `anonymous_id`, `user_id`, `name`, `url`, `path`, `referrer`, `timestamp`

**`stg_segment__users`**
- Grain: one row per user (latest snapshot)
- Retains: `user_id`, non-PII traits, `loaded_at`

---

### Intermediate

**`int_segment_signals__identities`**
- Grain: one row per `anonymous_id` → `user_id` mapping
- Logic: find the earliest `identify()` call per `anonymous_id` that has a `user_id`,
  producing a lookup table used to backfill `user_id` onto pre-login track/page events
- Output columns: `anonymous_id`, `user_id`, `first_identified_at`

**`int_segment_signals__sessions`**
- Grain: one row per session
- Logic: order events by `anonymous_id` + `timestamp`, flag a new session when gap
  between consecutive events exceeds `var('session_inactivity_minutes', 30)`
- Session source controlled by `var('session_source', 'pages')` — falls back to
  `tracks` for mobile-only implementations with no page() data
- Output columns: `session_id`, `user_id`, `anonymous_id`, `session_start_at`,
  `session_end_at`, `duration_seconds`, `event_count`, `page_count`, `entry_url`, `exit_url`

**`int_segment_signals__event_metrics`**
- Grain: one row per user
- Logic: aggregate tracks (joined to identities for user_id resolution)
  over the `engagement_lookback_days` window
- Output columns: `user_id`, `total_events`, `distinct_event_types`, `active_days`,
  `events_last_7d`, `events_last_30d`, `events_last_90d`, `first_seen_at`, `last_seen_at`,
  `top_event` (most frequent event name)

---

### Marts — analytics

**`segment_signals__behavioral_metrics`**
- Grain: one row per resolved user_id (identified users only — anonymous-only sessions excluded)
- The primary output model — the hero model
- Joins: event_metrics + sessions + stg_users (for non-PII traits like plan tier)
- Key columns:

| Column | Description |
|--------|-------------|
| `user_id` | Resolved user identifier. PK. |
| `first_seen_at` | Earliest event timestamp (pre + post login) |
| `last_seen_at` | Most recent event timestamp |
| `days_since_last_seen` | Recency signal |
| `total_events` | All-time event count in lookback window |
| `active_days` | Distinct days with at least one event |
| `distinct_event_types` | Breadth — distinct event names fired within lookback window |
| `total_sessions` | Session count within lookback window |
| `avg_session_duration_seconds` | Engagement depth proxy |
| `events_last_7d` | Short-term activity |
| `events_last_30d` | Medium-term activity |
| `top_event` | Most frequently fired event name within lookback window |
| `user_plan` | From stg_users — non-PII trait if available |

**`segment_signals__engagement_scores`**
- Grain: one row per user
- Derives from `behavioral_metrics`
- Score 0–100 computed from three components, each normalised to 0–33:
    - Recency score: days_since_last_seen mapped to 0–33 (0 days = 33, churn_threshold+ = 0)
    - Frequency score: events_last_30d mapped to 0–33 (percentile rank across all users)
    - Breadth score: distinct_event_types mapped to 0–34 (percentile rank across all users)
- Event weighting: if `high/medium/low_value_events` vars are set, frequency score uses
  weighted event count (high=3, medium=2, low=1) instead of raw count
- Falls back to raw event count (equal weight) if vars are empty
- Lifecycle tier:

| Tier | Definition |
|------|------------|
| `new` | First seen within 14 days (overrides score) |
| `champion` | Score 80–100 |
| `active` | Score 60–79 |
| `at_risk` | Score 40–59 OR recency > 14 days |
| `dormant` | Score 20–39 OR recency > `churn_threshold_days` |
| `churned` | No activity beyond `churn_threshold_days` |

**`segment_signals__data_coverage`**
- Grain: one row per day (past 90 days)
- Purpose: data quality health check — surfaces Segment implementation gaps
- Key columns:

| Column | What it signals |
|--------|----------------|
| `pct_events_identified` | % track events with user_id. Low = identify() not firing |
| `pct_events_with_utms` | % events with campaign context. Exposed, not used for attribution |
| `identity_stitch_rate` | % of anonymous_ids ever linked to a user_id |
| `has_pages_data` | Boolean — sessionisation source available |
| `platform_web_pct` | % from analytics.js |
| `platform_mobile_pct` | % from mobile SDK |
| `platform_server_pct` | % from server-side tracking |
| `ad_blocker_impact_est` | Estimated % event loss (sessions with no identify, web only) |

---

## Configuration Reference

```yaml
# dbt_project.yml
vars:
  segment_signals:
    schema: "segment"                  # Segment source schema in BigQuery
    tracks_table: "tracks"
    identifies_table: "identifies"
    pages_table: "pages"
    users_table: "users"
    session_inactivity_minutes: 30
    session_source: "pages"            # "pages" or "tracks"
    high_value_events: []
    medium_value_events: []
    low_value_events: []
    engagement_lookback_days: 90
    churn_threshold_days: 60
```

---

## Testing Strategy

- Every model: `not_null` + `unique` on primary key
- Mart categoricals: `accepted_values` on `lifecycle_tier`, `platform_*` flags
- Mart relationships: foreign key tests back to intermediate models
- Data coverage: `dbt_utils.expression_is_true` assertions on pct columns (between 0 and 1)
- CI: GitHub Actions running `dbt build` on every PR against a sample BigQuery dataset

---

## Publishing

- GitHub repo: `dbt-segment-signals` (public)
- hub.getdbt.com: listed after v0.1 release
- README: quick start, variable reference, model output reference, data quality caveats
- LinkedIn: build-in-public series during development

---

## Data Quality Caveats (to document in README)

1. **Ad blockers**: web event counts understated ~20-40% for tech-savvy audiences
2. **iOS ATT**: campaign context (`context_campaign_source`) unreliable for mobile since iOS 14.5
3. **Anonymous sessions**: pre-login events are stitched by best available anonymous_id match —
   stitching is directionally correct, not guaranteed complete
4. **Engagement scores**: designed for relative comparison between users, not absolute thresholds
