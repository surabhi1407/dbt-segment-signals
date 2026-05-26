# dbt-segment-signals v0.1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task.
> Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a dbt package that transforms Segment's universal warehouse tables into
customer behavioral signals — recency, frequency, sessions, engagement scores, lifecycle
tiers, and a data coverage health model.

**Architecture:** Four staging views (1:1 with Segment source tables) feed three ephemeral
intermediate models (identity stitching, sessionisation, event aggregation), which compose
into three table-materialised mart models (behavioral_metrics, engagement_scores,
data_coverage). All configuration via dbt vars. BigQuery only.

**Tech Stack:** dbt-core >=1.3, BigQuery adapter (dbt-bigquery), dbt_utils package,
standard BigQuery SQL (QUALIFY, TIMESTAMP_DIFF, COUNTIF, window functions).

**Spec:** `docs/superpowers/specs/2026-05-25-dbt-segment-signals-design.md`

---

## File Map

```
dbt-segment-signals/
├── dbt_project.yml
├── packages.yml
├── models/
│   ├── staging/segment/
│   │   ├── _segment__sources.yml
│   │   ├── _segment__models.yml
│   │   ├── stg_segment__tracks.sql
│   │   ├── stg_segment__identifies.sql
│   │   ├── stg_segment__pages.sql
│   │   └── stg_segment__users.sql
│   ├── intermediate/
│   │   ├── _int__models.yml
│   │   ├── int_segment_signals__identities.sql
│   │   ├── int_segment_signals__sessions.sql
│   │   └── int_segment_signals__event_metrics.sql
│   └── marts/analytics/
│       ├── _analytics__models.yml
│       ├── segment_signals__behavioral_metrics.sql
│       ├── segment_signals__engagement_scores.sql
│       └── segment_signals__data_coverage.sql
├── marts/features/.gitkeep
├── marts/activation/.gitkeep
└── macros/
    └── segment_signals__weighted_event_count.sql
```

---

## Task 1: Project Scaffolding

**Files:**
- Create: `dbt_project.yml`
- Create: `packages.yml`
- Create: `models/staging/segment/`, `models/intermediate/`, `models/marts/analytics/`,
  `models/marts/features/`, `models/marts/activation/`, `macros/`

- [ ] **Step 1: Create directory structure**

```bash
cd ~/c_brainstorm/side-projects/dbt-segment-signals
mkdir -p models/staging/segment \
         models/intermediate \
         models/marts/analytics \
         models/marts/features \
         models/marts/activation \
         macros
touch models/marts/features/.gitkeep \
      models/marts/activation/.gitkeep
```

- [ ] **Step 2: Create `packages.yml`**

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: [">=1.0.0", "<2.0.0"]
```

- [ ] **Step 3: Create `dbt_project.yml`**

```yaml
name: 'segment_signals'
version: '0.1.0'
config-version: 2

require-dbt-version: ">=1.3.0"

profile: 'segment_signals'

model-paths: ["models"]
test-paths: ["tests"]
macro-paths: ["macros"]

target-path: "target"
clean-targets: ["target", "dbt_packages"]

models:
  segment_signals:
    staging:
      +materialized: view
      +schema: staging
    intermediate:
      +materialized: ephemeral
    marts:
      analytics:
        +materialized: table

vars:
  segment_signals_schema: "segment"
  segment_signals_tracks_table: "tracks"
  segment_signals_identifies_table: "identifies"
  segment_signals_pages_table: "pages"
  segment_signals_users_table: "users"
  segment_signals_session_inactivity_minutes: 30
  segment_signals_session_source: "pages"
  segment_signals_high_value_events: []
  segment_signals_medium_value_events: []
  segment_signals_low_value_events: []
  segment_signals_engagement_lookback_days: 90
  segment_signals_churn_threshold_days: 60
```

- [ ] **Step 4: Install packages**

```bash
dbt deps
```

Expected: `dbt_packages/dbt_utils/` directory created.

- [ ] **Step 5: Commit**

```bash
git add dbt_project.yml packages.yml models/ macros/
git commit -m "feat: project scaffolding, directory structure, dbt_utils dependency"
```

---

## Task 2: Source Definitions

**Files:**
- Create: `models/staging/segment/_segment__sources.yml`

- [ ] **Step 1: Create `_segment__sources.yml`**

```yaml
version: 2

sources:
  - name: segment
    schema: "{{ var('segment_signals_schema') }}"
    description: "Segment native warehouse destination tables."

    tables:
      - name: "{{ var('segment_signals_tracks_table') }}"
        identifier: "{{ var('segment_signals_tracks_table') }}"
        description: >
          All track() calls. One row per event. Master behavioral event log.
          Universal columns only — individual event properties live in separate event tables.

      - name: "{{ var('segment_signals_identifies_table') }}"
        identifier: "{{ var('segment_signals_identifies_table') }}"
        description: >
          All identify() calls. One row per call. Used for anonymous_id → user_id stitching.

      - name: "{{ var('segment_signals_pages_table') }}"
        identifier: "{{ var('segment_signals_pages_table') }}"
        description: >
          All page() calls. One row per page view. Primary source for sessionisation.

      - name: "{{ var('segment_signals_users_table') }}"
        identifier: "{{ var('segment_signals_users_table') }}"
        description: >
          Segment-generated table of latest user traits. One row per user_id.
```

- [ ] **Step 2: Verify source resolves**

```bash
dbt source freshness
```

Expected: Source tables found (or a warning about freshness metadata — that's OK, the
point is to confirm dbt can resolve the source refs without error).

- [ ] **Step 3: Commit**

```bash
git add models/staging/segment/_segment__sources.yml
git commit -m "feat: segment source definitions with configurable table names"
```

---

## Task 3: Staging — tracks

**Files:**
- Create: `models/staging/segment/_segment__models.yml` (tracks section)
- Create: `models/staging/segment/stg_segment__tracks.sql`

- [ ] **Step 1: Write the contract in `_segment__models.yml` (tracks only for now)**

```yaml
version: 2

models:
  - name: stg_segment__tracks
    description: >
      One row per track() event. Universal columns only. Renamed and type-cast
      from the raw Segment tracks table. Source for all behavioral event metrics.
    columns:
      - name: event_id
        description: "Segment-assigned event UUID. Primary key."
        tests:
          - not_null
          - unique
      - name: anonymous_id
        description: "Browser/device generated ID. Present before login."
        tests:
          - not_null
      - name: event_name
        description: "The name passed to track(), e.g. 'can_posts_created'."
        tests:
          - not_null
      - name: event_at
        description: "Client-side event timestamp (UTC)."
        tests:
          - not_null
      - name: platform
        description: "context_library_name — analytics.js, analytics-ios, analytics-node etc."
```

- [ ] **Step 2: Run test to verify it fails (no model yet)**

```bash
dbt test --select stg_segment__tracks
```

Expected: `Compilation Error` — model `stg_segment__tracks` not found. This confirms the
contract is defined and will be enforced once the model exists.

- [ ] **Step 3: Write `stg_segment__tracks.sql`**

```sql
{{ config(materialized='view') }}

with source as (
    select * from {{ source('segment', var('segment_signals_tracks_table')) }}
),

renamed as (
    select
        id                              as event_id,
        anonymous_id,
        user_id,
        event                           as event_name,
        cast(timestamp as timestamp)    as event_at,
        cast(received_at as timestamp)  as received_at,
        context_library_name            as platform,
        context_user_agent,
        context_locale,
        context_timezone,
        context_page_url                as page_url,
        context_page_referrer           as page_referrer,
        context_campaign_source         as utm_source,
        context_campaign_medium         as utm_medium,
        context_campaign_name           as utm_campaign,
        context_ip                      as ip_address
    from source
)

select * from renamed
```

- [ ] **Step 4: Run build to verify tests pass**

```bash
dbt build --select stg_segment__tracks
```

Expected: `1 of 1 OK` for model, all schema tests pass.

- [ ] **Step 5: Commit**

```bash
git add models/staging/segment/
git commit -m "feat: stg_segment__tracks staging model with contract tests"
```

---

## Task 4: Staging — identifies

**Files:**
- Modify: `models/staging/segment/_segment__models.yml` (add identifies section)
- Create: `models/staging/segment/stg_segment__identifies.sql`

- [ ] **Step 1: Add identifies to `_segment__models.yml`**

Append to the `models:` list in `_segment__models.yml`:

```yaml
  - name: stg_segment__identifies
    description: >
      One row per identify() call. Used for anonymous_id → user_id stitching.
      PII columns (email, name) marked in meta. Only rows with user_id retained.
    columns:
      - name: identify_id
        description: "Segment-assigned identify call UUID. Primary key."
        tests:
          - not_null
          - unique
      - name: anonymous_id
        description: "Anonymous ID at time of identification."
      - name: user_id
        description: "Known user identifier. Always present (nulls filtered in staging)."
        tests:
          - not_null
      - name: identified_at
        description: "Timestamp of identify() call (UTC)."
        tests:
          - not_null
      - name: traits_email
        description: "User email from traits. PII."
        meta:
          pii: true
      - name: traits_name
        description: "User display name from traits. PII."
        meta:
          pii: true
```

- [ ] **Step 2: Write `stg_segment__identifies.sql`**

```sql
{{ config(materialized='view') }}

with source as (
    select * from {{ source('segment', var('segment_signals_identifies_table')) }}
),

renamed as (
    select
        id                              as identify_id,
        anonymous_id,
        user_id,
        cast(timestamp as timestamp)    as identified_at,
        cast(received_at as timestamp)  as received_at,
        traits_email,
        traits_name
    from source
    where user_id is not null
)

select * from renamed
```

- [ ] **Step 3: Run build**

```bash
dbt build --select stg_segment__identifies
```

Expected: model + tests pass.

- [ ] **Step 4: Commit**

```bash
git add models/staging/segment/
git commit -m "feat: stg_segment__identifies with PII column marking"
```

---

## Task 5: Staging — pages

**Files:**
- Modify: `models/staging/segment/_segment__models.yml` (add pages section)
- Create: `models/staging/segment/stg_segment__pages.sql`

- [ ] **Step 1: Add pages to `_segment__models.yml`**

```yaml
  - name: stg_segment__pages
    description: >
      One row per page() call. Primary source for sessionisation. If session_source
      var is set to 'tracks', this model is unused by intermediate/sessions.
    columns:
      - name: page_event_id
        description: "Segment-assigned page call UUID. Primary key."
        tests:
          - not_null
          - unique
      - name: anonymous_id
        tests:
          - not_null
      - name: event_at
        description: "Client-side page view timestamp (UTC)."
        tests:
          - not_null
      - name: page_url
        description: "Full URL of the page viewed."
      - name: page_path
        description: "Path component of the URL."
      - name: referrer
        description: "Referring URL."
```

- [ ] **Step 2: Write `stg_segment__pages.sql`**

```sql
{{ config(materialized='view') }}

with source as (
    select * from {{ source('segment', var('segment_signals_pages_table')) }}
),

renamed as (
    select
        id                              as page_event_id,
        anonymous_id,
        user_id,
        name                            as page_name,
        url                             as page_url,
        path                            as page_path,
        referrer,
        title                           as page_title,
        cast(timestamp as timestamp)    as event_at,
        cast(received_at as timestamp)  as received_at,
        context_library_name            as platform
    from source
)

select * from renamed
```

- [ ] **Step 3: Run build**

```bash
dbt build --select stg_segment__pages
```

- [ ] **Step 4: Commit**

```bash
git add models/staging/segment/
git commit -m "feat: stg_segment__pages staging model"
```

---

## Task 6: Staging — users

**Files:**
- Modify: `models/staging/segment/_segment__models.yml` (add users section)
- Create: `models/staging/segment/stg_segment__users.sql`

- [ ] **Step 1: Add users to `_segment__models.yml`**

```yaml
  - name: stg_segment__users
    description: >
      One row per user_id. Segment's auto-generated table of latest known traits.
      Unlike identifies (one row per call), this is a snapshot of current state.
      Traits columns beyond user_id are implementation-specific — only user_id
      and loaded_at are guaranteed universal.
    columns:
      - name: user_id
        description: "User identifier. Primary key."
        tests:
          - not_null
          - unique
      - name: loaded_at
        description: "When Segment last synced this user's traits."
```

- [ ] **Step 2: Write `stg_segment__users.sql`**

```sql
{{ config(materialized='view') }}

with source as (
    select * from {{ source('segment', var('segment_signals_users_table')) }}
),

renamed as (
    select
        id                              as user_id,
        cast(received_at as timestamp)  as loaded_at
        -- Implementation-specific traits (e.g. traits_plan, traits_created_at)
        -- are intentionally excluded from the base package.
        -- Join stg_segment__users directly in your project to access them.
    from source
    where id is not null
)

select * from renamed
```

- [ ] **Step 3: Run build**

```bash
dbt build --select stg_segment__users
```

- [ ] **Step 4: Run full staging build as integration check**

```bash
dbt build --select staging.*
```

Expected: 4 models built, all schema tests green.

- [ ] **Step 5: Commit**

```bash
git add models/staging/segment/
git commit -m "feat: stg_segment__users, complete staging layer"
```

---

## Task 7: Intermediate — identities

**Files:**
- Create: `models/intermediate/_int__models.yml`
- Create: `models/intermediate/int_segment_signals__identities.sql`

- [ ] **Step 1: Write `_int__models.yml` (identities section)**

```yaml
version: 2

models:
  - name: int_segment_signals__identities
    description: >
      One row per anonymous_id → user_id mapping. Derived from the earliest
      identify() call per anonymous_id. Used to backfill user_id onto pre-login
      events in downstream models. Ephemeral — not written to warehouse.
    columns:
      - name: anonymous_id
        description: "Anonymous identifier. Primary key of this mapping table."
        tests:
          - not_null
          - unique
      - name: user_id
        description: "Resolved user identifier linked to this anonymous_id."
        tests:
          - not_null
      - name: first_identified_at
        description: "Earliest timestamp when this anonymous_id was linked to a user_id."
        tests:
          - not_null
```

- [ ] **Step 2: Write `int_segment_signals__identities.sql`**

```sql
{{ config(materialized='ephemeral') }}

with identifies as (
    select * from {{ ref('stg_segment__identifies') }}
),

-- Earliest association per anonymous_id
first_per_anonymous as (
    select
        anonymous_id,
        user_id,
        min(identified_at) as first_identified_at
    from identifies
    where anonymous_id is not null
    group by anonymous_id, user_id
),

-- If one anonymous_id linked to multiple user_ids (e.g. shared device),
-- keep only the most recently established link
resolved as (
    select
        anonymous_id,
        user_id,
        first_identified_at
    from first_per_anonymous
    qualify row_number() over (
        partition by anonymous_id
        order by first_identified_at desc
    ) = 1
)

select * from resolved
```

- [ ] **Step 3: Run build**

```bash
dbt build --select int_segment_signals__identities
```

Expected: ephemeral model compiles and tests pass (tests run against the CTE inline).

- [ ] **Step 4: Commit**

```bash
git add models/intermediate/
git commit -m "feat: int_segment_signals__identities — anonymous to known user stitching"
```

---

## Task 8: Intermediate — sessions

**Files:**
- Modify: `models/intermediate/_int__models.yml` (add sessions section)
- Create: `models/intermediate/int_segment_signals__sessions.sql`

- [ ] **Step 1: Add sessions to `_int__models.yml`**

```yaml
  - name: int_segment_signals__sessions
    description: >
      One row per session. Sessions derived from page() calls by default
      (or track() calls if segment_signals_session_source = 'tracks').
      A new session begins when the gap between consecutive events for the
      same anonymous_id exceeds segment_signals_session_inactivity_minutes.
    columns:
      - name: session_id
        description: "Surrogate key: hash of anonymous_id + session_number."
        tests:
          - not_null
          - unique
      - name: anonymous_id
        tests:
          - not_null
      - name: user_id
        description: "Resolved user_id. Null for sessions never identified."
      - name: session_start_at
        tests:
          - not_null
      - name: session_end_at
        tests:
          - not_null
      - name: duration_seconds
        description: "Seconds between first and last event in session. 0 for single-event sessions."
      - name: event_count
        description: "Number of events in session."
        tests:
          - not_null
```

- [ ] **Step 2: Write `int_segment_signals__sessions.sql`**

```sql
{{ config(materialized='ephemeral') }}

{% set inactivity_mins = var('segment_signals_session_inactivity_minutes', 30) %}
{% set session_src     = var('segment_signals_session_source', 'pages') %}

with raw_events as (

    {% if session_src == 'pages' %}
    select
        anonymous_id,
        user_id,
        event_at,
        page_url    as url,
        'page'      as event_type
    from {{ ref('stg_segment__pages') }}

    {% else %}
    select
        anonymous_id,
        user_id,
        event_at,
        page_url    as url,
        event_name  as event_type
    from {{ ref('stg_segment__tracks') }}
    {% endif %}

),

-- Backfill user_id using identity stitching
with_resolved_user as (
    select
        e.anonymous_id,
        coalesce(e.user_id, i.user_id) as user_id,
        e.event_at,
        e.url,
        e.event_type
    from raw_events e
    left join {{ ref('int_segment_signals__identities') }} i
        on e.anonymous_id = i.anonymous_id
),

-- Calculate gap from prior event (within same anonymous_id stream)
with_gap as (
    select
        *,
        timestamp_diff(
            event_at,
            lag(event_at) over (partition by anonymous_id order by event_at),
            minute
        ) as mins_since_last_event
    from with_resolved_user
),

-- Flag the start of a new session
with_session_flag as (
    select
        *,
        case
            when mins_since_last_event is null
              or mins_since_last_event >= {{ inactivity_mins }}
            then 1
            else 0
        end as is_session_start
    from with_gap
),

-- Assign a monotonically increasing session number per anonymous_id
with_session_number as (
    select
        *,
        sum(is_session_start) over (
            partition by anonymous_id
            order by event_at
            rows between unbounded preceding and current row
        ) as session_number
    from with_session_flag
),

-- Create a stable session_id from anonymous_id + session_number
with_session_id as (
    select
        {{ dbt_utils.generate_surrogate_key(['anonymous_id', 'session_number']) }}
            as session_id,
        anonymous_id,
        user_id,
        event_at,
        url,
        event_type,
        session_number
    from with_session_number
),

-- Aggregate events to session grain
session_aggregates as (
    select
        session_id,
        anonymous_id,
        -- Take any non-null user_id in the session (post-login events resolve it)
        max(user_id)                                as user_id,
        min(event_at)                               as session_start_at,
        max(event_at)                               as session_end_at,
        timestamp_diff(
            max(event_at), min(event_at), second
        )                                           as duration_seconds,
        count(*)                                    as event_count,
        countif(event_type = 'page')                as page_count
    from with_session_id
    group by session_id, anonymous_id
),

-- Entry and exit URLs via QUALIFY to avoid subquery nesting
entry_urls as (
    select distinct
        session_id,
        first_value(url ignore nulls) over (
            partition by session_id order by event_at
            rows between unbounded preceding and unbounded following
        ) as entry_url,
        last_value(url ignore nulls) over (
            partition by session_id order by event_at
            rows between unbounded preceding and unbounded following
        ) as exit_url
    from with_session_id
    qualify row_number() over (partition by session_id order by event_at) = 1
)

select
    a.session_id,
    a.anonymous_id,
    a.user_id,
    a.session_start_at,
    a.session_end_at,
    a.duration_seconds,
    a.event_count,
    a.page_count,
    e.entry_url,
    e.exit_url
from session_aggregates a
left join entry_urls e using (session_id)
```

- [ ] **Step 3: Run build**

```bash
dbt build --select int_segment_signals__sessions
```

Expected: ephemeral compiles, schema tests (not_null, unique on session_id) pass.

- [ ] **Step 4: Commit**

```bash
git add models/intermediate/
git commit -m "feat: int_segment_signals__sessions — configurable sessionisation with identity resolution"
```

---

## Task 9: Intermediate — event_metrics

**Files:**
- Modify: `models/intermediate/_int__models.yml` (add event_metrics section)
- Create: `models/intermediate/int_segment_signals__event_metrics.sql`

- [ ] **Step 1: Add event_metrics to `_int__models.yml`**

```yaml
  - name: int_segment_signals__event_metrics
    description: >
      One row per resolved user_id. Per-user event aggregates computed across
      the engagement_lookback_days window. Excludes users with no resolved user_id.
    columns:
      - name: user_id
        description: "Resolved user identifier. Primary key."
        tests:
          - not_null
          - unique
      - name: total_events
        description: "Total events within lookback window."
        tests:
          - not_null
      - name: distinct_event_types
        description: "Count of unique event names within lookback window. Breadth signal."
        tests:
          - not_null
      - name: active_days
        description: "Count of distinct calendar days with at least one event."
        tests:
          - not_null
      - name: first_seen_at
        description: "Earliest event timestamp for this user (all time)."
        tests:
          - not_null
      - name: last_seen_at
        description: "Most recent event timestamp for this user."
        tests:
          - not_null
      - name: top_event
        description: "Most frequently fired event name within lookback window."
```

- [ ] **Step 2: Write `int_segment_signals__event_metrics.sql`**

```sql
{{ config(materialized='ephemeral') }}

{% set lookback_days = var('segment_signals_engagement_lookback_days', 90) %}

with tracks as (
    select * from {{ ref('stg_segment__tracks') }}
),

identities as (
    select * from {{ ref('int_segment_signals__identities') }}
),

-- Resolve user_id for all track events
resolved_tracks as (
    select
        coalesce(t.user_id, i.user_id) as user_id,
        t.event_name,
        t.event_at,
        date(t.event_at)               as event_date
    from tracks t
    left join identities i
        on t.anonymous_id = i.anonymous_id
    where coalesce(t.user_id, i.user_id) is not null
),

-- Events within lookback window
in_window as (
    select *
    from resolved_tracks
    where event_at >= timestamp_sub(
        current_timestamp(),
        interval {{ lookback_days }} day
    )
),

-- Top event per user (most frequent event name in window)
top_events as (
    select
        user_id,
        event_name,
        count(*) as event_count_by_name
    from in_window
    group by user_id, event_name
    qualify row_number() over (
        partition by user_id
        order by count(*) desc
    ) = 1
),

-- Per-user aggregates
aggregated as (
    select
        user_id,
        count(*)                            as total_events,
        count(distinct event_name)          as distinct_event_types,
        count(distinct event_date)          as active_days,
        countif(event_at >= timestamp_sub(current_timestamp(), interval 7 day))
                                            as events_last_7d,
        countif(event_at >= timestamp_sub(current_timestamp(), interval 30 day))
                                            as events_last_30d,
        count(*)                            as events_last_90d
    from in_window
    group by user_id
),

-- All-time first/last seen (not window-limited)
all_time as (
    select
        user_id,
        min(event_at) as first_seen_at,
        max(event_at) as last_seen_at
    from resolved_tracks
    group by user_id
)

select
    a.user_id,
    a.total_events,
    a.distinct_event_types,
    a.active_days,
    a.events_last_7d,
    a.events_last_30d,
    a.events_last_90d,
    t.event_name as top_event,
    al.first_seen_at,
    al.last_seen_at
from aggregated a
left join top_events t using (user_id)
left join all_time al using (user_id)
```

- [ ] **Step 3: Run build**

```bash
dbt build --select int_segment_signals__event_metrics
```

- [ ] **Step 4: Commit**

```bash
git add models/intermediate/
git commit -m "feat: int_segment_signals__event_metrics — per-user event aggregates with lookback window"
```

---

## Task 10: Macro — Weighted Event Count

**Files:**
- Create: `macros/segment_signals__weighted_event_count.sql`

- [ ] **Step 1: Write the macro**

```sql
{% macro segment_signals__weighted_event_count(event_name_col, event_at_col, lookback_days) %}

{%- set high   = var('segment_signals_high_value_events', []) -%}
{%- set medium = var('segment_signals_medium_value_events', []) -%}
{%- set low    = var('segment_signals_low_value_events', []) -%}

{%- if high | length == 0 and medium | length == 0 and low | length == 0 -%}

    -- No event weights configured: equal weight, count all events in window
    countif(
        {{ event_at_col }} >= timestamp_sub(
            current_timestamp(), interval {{ lookback_days }} day
        )
    )

{%- else -%}

    -- Weighted count: high=3, medium=2, low=1, unclassified=1
    sum(
        case
            when {{ event_name_col }} in (
                {{ high | map('tojson') | join(', ') }}
            )
            then 3
            when {{ event_name_col }} in (
                {{ medium | map('tojson') | join(', ') }}
            )
            then 2
            else 1
        end
        *
        case
            when {{ event_at_col }} >= timestamp_sub(
                current_timestamp(), interval {{ lookback_days }} day
            )
            then 1
            else 0
        end
    )

{%- endif -%}

{% endmacro %}
```

- [ ] **Step 2: Verify macro compiles**

```bash
dbt compile --select segment_signals__behavioral_metrics
```

(Model doesn't exist yet — this just confirms the macro syntax is valid when referenced.
If model not found error appears, that's expected. A macro syntax error would appear here.)

- [ ] **Step 3: Commit**

```bash
git add macros/
git commit -m "feat: segment_signals__weighted_event_count macro for configurable engagement scoring"
```

---

## Task 11: Mart — behavioral_metrics

**Files:**
- Create: `models/marts/analytics/_analytics__models.yml`
- Create: `models/marts/analytics/segment_signals__behavioral_metrics.sql`

- [ ] **Step 1: Write `_analytics__models.yml` (behavioral_metrics section)**

```yaml
version: 2

models:
  - name: segment_signals__behavioral_metrics
    description: >
      One row per resolved user_id. Core output model. Recency, frequency, active
      days, session counts, and event breadth. Identified users only — anonymous-only
      sessions excluded. Grain: user, all-time with lookback-window metrics.
    columns:
      - name: user_id
        description: "Resolved user identifier. Primary key. No PII."
        tests:
          - not_null
          - unique
      - name: first_seen_at
        description: "Earliest event timestamp across all time."
        tests:
          - not_null
      - name: last_seen_at
        description: "Most recent event timestamp."
        tests:
          - not_null
      - name: days_since_last_seen
        description: "Days since last_seen_at as of model run. Core recency signal."
        tests:
          - not_null
      - name: total_events
        description: "Event count within engagement_lookback_days window."
        tests:
          - not_null
      - name: active_days
        description: "Distinct calendar days with at least one event in lookback window."
        tests:
          - not_null
      - name: distinct_event_types
        description: "Breadth — unique event names fired in lookback window."
        tests:
          - not_null
      - name: total_sessions
        description: "Session count within lookback window."
        tests:
          - not_null
      - name: avg_session_duration_seconds
        description: "Mean session length. 0 for single-event sessions."
      - name: events_last_7d
        description: "Event count in past 7 days."
      - name: events_last_30d
        description: "Event count in past 30 days."
      - name: top_event
        description: "Most frequently fired event name in lookback window."
```

- [ ] **Step 2: Run test to verify it fails**

```bash
dbt test --select segment_signals__behavioral_metrics
```

Expected: Compilation error — model not found. Contract is in place.

- [ ] **Step 3: Write `segment_signals__behavioral_metrics.sql`**

```sql
{{ config(materialized='table') }}

{% set lookback_days = var('segment_signals_engagement_lookback_days', 90) %}

with event_metrics as (
    select * from {{ ref('int_segment_signals__event_metrics') }}
),

sessions as (
    select
        user_id,
        count(*)                    as total_sessions,
        avg(duration_seconds)       as avg_session_duration_seconds
    from {{ ref('int_segment_signals__sessions') }}
    where user_id is not null
      and session_start_at >= timestamp_sub(
            current_timestamp(), interval {{ lookback_days }} day
        )
    group by user_id
)

select
    e.user_id,
    e.first_seen_at,
    e.last_seen_at,
    date_diff(
        current_date(),
        date(e.last_seen_at),
        day
    )                                           as days_since_last_seen,
    e.total_events,
    e.active_days,
    e.distinct_event_types,
    e.events_last_7d,
    e.events_last_30d,
    e.top_event,
    coalesce(s.total_sessions, 0)               as total_sessions,
    coalesce(s.avg_session_duration_seconds, 0) as avg_session_duration_seconds
from event_metrics e
left join sessions s using (user_id)
```

- [ ] **Step 4: Run build**

```bash
dbt build --select segment_signals__behavioral_metrics
```

Expected: table created, all schema tests green.

- [ ] **Step 5: Commit**

```bash
git add models/marts/analytics/
git commit -m "feat: segment_signals__behavioral_metrics — hero mart model"
```

---

## Task 12: Mart — engagement_scores

**Files:**
- Modify: `models/marts/analytics/_analytics__models.yml` (add engagement_scores section)
- Create: `models/marts/analytics/segment_signals__engagement_scores.sql`

- [ ] **Step 1: Add engagement_scores to `_analytics__models.yml`**

```yaml
  - name: segment_signals__engagement_scores
    description: >
      One row per user_id. Engagement score 0–100 and lifecycle tier derived
      from behavioral_metrics. Score = recency (0-33) + frequency (0-33) + breadth (0-34).
      Configurable event weighting via segment_signals_*_value_events vars.
    columns:
      - name: user_id
        description: "Primary key. Joins to behavioral_metrics."
        tests:
          - not_null
          - unique
      - name: engagement_score
        description: "0–100 composite score. Compare users relatively, not as absolutes."
        tests:
          - not_null
          - dbt_utils.accepted_range:
              min_value: 0
              max_value: 100
      - name: lifecycle_tier
        description: "Human-readable engagement tier derived from score and recency."
        tests:
          - not_null
          - accepted_values:
              values: ['new', 'champion', 'active', 'at_risk', 'dormant', 'churned']
      - name: recency_score
        description: "0–33 component. Higher = more recent activity."
      - name: frequency_score
        description: "0–33 component. Higher = more frequent activity."
      - name: breadth_score
        description: "0–34 component. Higher = broader feature/event usage."
```

- [ ] **Step 2: Write `segment_signals__engagement_scores.sql`**

```sql
{{ config(materialized='table') }}

{% set churn_days   = var('segment_signals_churn_threshold_days', 60) %}
{% set lookback     = var('segment_signals_engagement_lookback_days', 90) %}

with base as (
    select * from {{ ref('segment_signals__behavioral_metrics') }}
),

-- Weighted frequency using configurable event lists (falls back to total_events)
weighted_freq as (
    select
        t.user_id,
        {{ segment_signals__weighted_event_count('t.event_name', 't.event_at', lookback) }}
            as weighted_event_count
    from {{ ref('stg_segment__tracks') }} t
    inner join base b using (user_id)
    group by t.user_id
),

-- Percentile ranks for frequency and breadth (relative scoring)
with_ranks as (
    select
        b.user_id,
        b.days_since_last_seen,
        b.distinct_event_types,
        b.first_seen_at,
        wf.weighted_event_count,
        percent_rank() over (order by wf.weighted_event_count)     as freq_pct_rank,
        percent_rank() over (order by b.distinct_event_types)      as breadth_pct_rank
    from base b
    left join weighted_freq wf using (user_id)
),

-- Compute score components
scored as (
    select
        user_id,
        days_since_last_seen,
        first_seen_at,

        -- Recency: 0 days = 33, churn_days+ = 0, linear in between
        greatest(0,
            round(33 * (1 - least(days_since_last_seen, {{ churn_days }}) / {{ churn_days }}))
        )                       as recency_score,

        -- Frequency: percentile rank scaled to 0-33
        round(freq_pct_rank * 33)   as frequency_score,

        -- Breadth: percentile rank scaled to 0-34
        round(breadth_pct_rank * 34) as breadth_score

    from with_ranks
),

final as (
    select
        user_id,
        days_since_last_seen,
        first_seen_at,
        recency_score,
        frequency_score,
        breadth_score,
        recency_score + frequency_score + breadth_score as engagement_score,

        case
            -- New users override score-based tier
            when date_diff(current_date(), date(first_seen_at), day) <= 14
                then 'new'
            when recency_score + frequency_score + breadth_score >= 80
                then 'champion'
            when recency_score + frequency_score + breadth_score >= 60
                then 'active'
            when recency_score + frequency_score + breadth_score >= 40
                then 'at_risk'
            when days_since_last_seen >= {{ churn_days }}
                then 'churned'
            else 'dormant'
        end as lifecycle_tier

    from scored
)

select * from final
```

- [ ] **Step 3: Run build**

```bash
dbt build --select segment_signals__engagement_scores
```

Expected: table created, score in [0,100], lifecycle_tier in accepted values.

- [ ] **Step 4: Commit**

```bash
git add models/marts/analytics/
git commit -m "feat: segment_signals__engagement_scores — composite score and lifecycle tiers"
```

---

## Task 13: Mart — data_coverage

**Files:**
- Modify: `models/marts/analytics/_analytics__models.yml` (add data_coverage section)
- Create: `models/marts/analytics/segment_signals__data_coverage.sql`

- [ ] **Step 1: Add data_coverage to `_analytics__models.yml`**

```yaml
  - name: segment_signals__data_coverage
    description: >
      One row per day (past 90 days). Data quality health check for the Segment
      implementation. Surfaces gaps: low identification rate, missing UTMs,
      poor identity stitch rate, platform mix. Use before trusting engagement metrics.
    columns:
      - name: event_date
        description: "Calendar date. Primary key."
        tests:
          - not_null
          - unique
      - name: total_events
        description: "All track events on this date."
        tests:
          - not_null
      - name: pct_events_identified
        description: "Fraction of events with a resolved user_id. Low = identify() not firing."
        tests:
          - not_null
          - dbt_utils.accepted_range:
              min_value: 0
              max_value: 1
      - name: pct_events_with_utms
        description: "Fraction of events with utm_source. Exposed only — not used for attribution."
        tests:
          - dbt_utils.accepted_range:
              min_value: 0
              max_value: 1
      - name: identity_stitch_rate
        description: >
          Fraction of distinct anonymous_ids on this date that have a known user_id mapping.
          Low = users not logging in or identify() not called on login.
        tests:
          - dbt_utils.accepted_range:
              min_value: 0
              max_value: 1
      - name: has_pages_data
        description: "True if any page() events exist on this date. False = sessionisation uses tracks fallback."
      - name: platform_web_pct
        description: "Fraction of events from analytics.js."
      - name: platform_mobile_pct
        description: "Fraction of events from mobile SDK (analytics-ios, analytics-android)."
      - name: platform_server_pct
        description: "Fraction of events from server-side tracking."
```

- [ ] **Step 2: Write `segment_signals__data_coverage.sql`**

```sql
{{ config(materialized='table') }}

with tracks as (
    select * from {{ ref('stg_segment__tracks') }}
),

identities as (
    select * from {{ ref('int_segment_signals__identities') }}
),

pages as (
    select * from {{ ref('stg_segment__pages') }}
),

-- Resolve user_id via identity stitching
resolved as (
    select
        t.event_id,
        t.anonymous_id,
        coalesce(t.user_id, i.user_id)  as user_id,
        t.event_at,
        date(t.event_at)                as event_date,
        t.utm_source,
        t.platform
    from tracks t
    left join identities i on t.anonymous_id = i.anonymous_id
    where date(t.event_at) >= date_sub(current_date(), interval 90 day)
),

-- Pages data presence per day
pages_by_day as (
    select
        date(event_at)  as event_date,
        count(*) > 0    as has_pages_data
    from pages
    where date(event_at) >= date_sub(current_date(), interval 90 day)
    group by event_date
),

-- Identity stitch rate: anonymous_ids with a known mapping vs total
stitch_by_day as (
    select
        event_date,
        count(distinct anonymous_id)                                as distinct_anon_ids,
        count(distinct case when user_id is not null
                            then anonymous_id end)                  as stitched_anon_ids
    from resolved
    group by event_date
),

-- Main daily aggregation
daily as (
    select
        event_date,
        count(*)                                                        as total_events,

        -- Identification rate
        safe_divide(
            countif(user_id is not null),
            count(*)
        )                                                               as pct_events_identified,

        -- UTM coverage (exposed, not attribution)
        safe_divide(
            countif(utm_source is not null),
            count(*)
        )                                                               as pct_events_with_utms,

        -- Platform split
        safe_divide(
            countif(platform = 'analytics.js'),
            count(*)
        )                                                               as platform_web_pct,

        safe_divide(
            countif(platform in ('analytics-ios', 'analytics-android')),
            count(*)
        )                                                               as platform_mobile_pct,

        safe_divide(
            countif(platform = 'analytics-node'
                 or platform = 'analytics-python'
                 or platform like 'analytics-%server%'),
            count(*)
        )                                                               as platform_server_pct

    from resolved
    group by event_date
)

select
    d.event_date,
    d.total_events,
    d.pct_events_identified,
    d.pct_events_with_utms,
    coalesce(p.has_pages_data, false)   as has_pages_data,
    safe_divide(
        s.stitched_anon_ids,
        s.distinct_anon_ids
    )                                   as identity_stitch_rate,
    d.platform_web_pct,
    d.platform_mobile_pct,
    d.platform_server_pct
from daily d
left join pages_by_day p using (event_date)
left join stitch_by_day s using (event_date)
order by event_date desc
```

- [ ] **Step 3: Run build**

```bash
dbt build --select segment_signals__data_coverage
```

Expected: table created, pct columns in [0,1], no null event_dates.

- [ ] **Step 4: Run full project build as final integration check**

```bash
dbt build
```

Expected: all 10 models built, all tests green. Zero failures.

- [ ] **Step 5: Commit**

```bash
git add models/marts/analytics/
git commit -m "feat: segment_signals__data_coverage — data quality health model, complete v0.1"
```

---

## Task 14: Stubs and README

**Files:**
- Create: `models/marts/features/README.md`
- Create: `models/marts/activation/README.md`
- Create: `README.md`

- [ ] **Step 1: Create `models/marts/features/README.md`**

```markdown
# marts/features — v0.2 (not yet built)

Will contain rolling-window feature-store-ready models for ML pipelines:

- `segment_signals__behavioral_features` — one row per user per day,
  with 7d/30d/90d event counts per event type. Designed for BQML and Vertex AI inputs.

Until v0.2 ships, join `segment_signals__behavioral_metrics` to your own feature pipeline.
```

- [ ] **Step 2: Create `models/marts/activation/README.md`**

```markdown
# marts/activation — v0.3 (not yet built)

Will contain boolean segment-membership models for reverse ETL:

- `segment_signals__lifecycle_segments` — one row per user with boolean flags:
  is_champion, is_at_risk, is_churned, is_new. Designed for Census, Hightouch,
  or Segment Engage syncing.

Until v0.3 ships, use `segment_signals__engagement_scores.lifecycle_tier` directly.
```

- [ ] **Step 3: Create root `README.md`**

```markdown
# dbt-segment-signals

Transforms Segment warehouse data into customer behavioral signals.
Built for BigQuery. Zero attribution, zero opinions about your events.

## What it gives you

| Model | Description |
|-------|-------------|
| `segment_signals__behavioral_metrics` | One row per user — recency, frequency, sessions, breadth |
| `segment_signals__engagement_scores` | Score 0–100 + lifecycle tier (champion/active/at_risk/dormant/churned/new) |
| `segment_signals__data_coverage` | Daily data quality health check for your Segment implementation |

## Quick start

1. Add to `packages.yml`:
   ```yaml
   packages:
     - git: "https://github.com/YOUR_USERNAME/dbt-segment-signals"
       revision: main
   ```
2. Run `dbt deps`
3. Configure vars in `dbt_project.yml` (see Configuration below)
4. Run `dbt build --select segment_signals.*`
5. Check `segment_signals__data_coverage` first — it tells you how reliable your data is

## Configuration

```yaml
vars:
  segment_signals_schema: "segment"              # your Segment dataset schema
  segment_signals_tracks_table: "tracks"
  segment_signals_identifies_table: "identifies"
  segment_signals_pages_table: "pages"
  segment_signals_users_table: "users"
  segment_signals_session_inactivity_minutes: 30
  segment_signals_session_source: "pages"        # set to "tracks" for mobile-only apps
  segment_signals_engagement_lookback_days: 90
  segment_signals_churn_threshold_days: 60

  # Optional: weight specific events in engagement scoring
  # Leave empty for equal weighting across all events
  segment_signals_high_value_events: []          # e.g. ["order_completed"]
  segment_signals_medium_value_events: []
  segment_signals_low_value_events: []           # e.g. ["page_viewed"]
```

## Data quality caveats

- **Ad blockers**: web event counts understated ~20-40% for tech audiences
- **iOS ATT (iOS 14.5+)**: `utm_source` unreliable for ~75% of mobile users
- **Engagement scores**: designed for relative comparison between users, not absolutes
- **Anonymous sessions**: pre-login events stitched by best-available anonymous_id match

## What this package does not do

- Marketing attribution (first/last/multi-touch) — see dbt's guidance
- Revenue or LTV models (requires your event-specific properties)
- Individual event table logic (bring your own on top of behavioral_metrics)
```

- [ ] **Step 4: Final build and commit**

```bash
dbt build
git add models/marts/features/README.md \
        models/marts/activation/README.md \
        README.md
git commit -m "docs: v0.2 and v0.3 stubs, root README with quick start and caveats"
```

---

## Self-Review

**Spec coverage check:**
- ✅ 4 staging models (tracks, identifies, pages, users)
- ✅ 3 intermediate models (identities, sessions, event_metrics)
- ✅ 3 mart models (behavioral_metrics, engagement_scores, data_coverage)
- ✅ Configurable vars (all 10 vars from spec)
- ✅ Weighted event count macro
- ✅ Lifecycle tiers (new/champion/active/at_risk/dormant/churned)
- ✅ Data coverage columns (pct_identified, pct_utms, stitch_rate, has_pages, platform split)
- ✅ PII marking in schema.yml
- ✅ v0.2 / v0.3 stubs documented
- ✅ README with caveats
- ✅ Out-of-scope items not built (attribution, revenue, individual event tables)

**Placeholder scan:** None found.

**Type consistency:**
- `user_id` used consistently across all models
- `event_at` used in staging and intermediate (not `timestamp`)
- `session_id` consistent: `dbt_utils.generate_surrogate_key(['anonymous_id', 'session_number'])`
- `engagement_score` referenced correctly in engagement_scores model
- Macro name `segment_signals__weighted_event_count` consistent in Task 10 and Task 12
