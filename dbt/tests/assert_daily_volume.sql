-- A warning, not a blocker: after an outage the last 24 hours stay short of 72 for up to a day, and blocking would
-- freeze the hourly tables all that time (as after 16 Dec 2026). A real stop is caught by assert_fresh_data (2 hours).
{{ config(severity='warn') }}
-- Volume: at least 72 of the expected ~96 snapshots in the last 24 hours (75%).
select count(distinct fetched_at) as runs from {{ ref('stg_bikes') }}
where fetched_at >= now() - interval 24 hour
having count(distinct fetched_at) < 72
