{{ config(materialized='table', tags=['cf_municipal_finance_rt']) }}

/*
  ULB data-availability summary for the Real-Time Municipal Finance Dashboard.

  For each state and fiscal year, compares the number of active ULBs in
  cityfinance_prod.ulbs against the number of those ULBs that have at least one
  record in cf_prod.datacollections for that year. Counts only, no financial data.

  Only fiscal years that appear in datacollections are reported.
*/

WITH

-- active ULBs: the denominator
ulbs AS (
    SELECT "_id", "state"
    FROM {{ source('cityfinance_prod', 'ulbs') }}
    WHERE "isActive" = 'true'
),

states AS (
    SELECT "_id", name
    FROM {{ source('cityfinance_prod', 'states') }}
),

-- distinct ULB/year submissions: one row per pair, regardless of how many
-- records or line items the ULB pushed
submitted AS (
    SELECT DISTINCT "ulbId", "yearId"
    FROM {{ source('cf_municipal_finance_rt', 'datacollections') }}
),

-- only years that have any submission
years AS (
    SELECT y."_id", y.year
    FROM {{ source('cityfinance_prod', 'years') }} y
    WHERE y."_id" IN (SELECT "yearId" FROM submitted)
),

-- every active ULB x every reported year, flagged if data exists
ulb_year_grid AS (
    SELECT
        u."_id" AS ulb_id,
        u."state" AS state_id,
        y.year,
        (s."ulbId" IS NOT NULL) AS has_data
    FROM ulbs u
    CROSS JOIN years y
    LEFT JOIN submitted s
        ON s."ulbId" = u."_id"
       AND s."yearId" = y."_id"
)

SELECT
    st.name AS state,
    g.year AS year,
    COUNT(*) AS total_ulbs,
    COUNT(*) FILTER (WHERE g.has_data) AS ulbs_with_data,
    COUNT(*) FILTER (WHERE NOT g.has_data) AS ulbs_without_data,
    ROUND(100.0 * COUNT(*) FILTER (WHERE g.has_data) / NULLIF(COUNT(*), 0), 2) AS pct_ulbs_with_data,

    -- dbt model refresh time in IST, same format as sibling models
    to_char(now() AT TIME ZONE 'Asia/Kolkata',
            'FMMonth DD YYYY "at" HH12:MI am') AS "updated_at"

FROM ulb_year_grid g
LEFT JOIN states st
    ON g.state_id = st."_id"
GROUP BY st.name, g.year
