-- =============================================================================
-- 02_kpi_views.sql
-- Clinic Utilization, No-Show & Revenue Leakage Analytics - Core Analytical Views
-- -----------------------------------------------------------------------------
-- Target  : SQLite 3.35+ and PostgreSQL 13+ (100% ANSI SQL CTEs + Window Functions)
-- Purpose : Reusable semantic layer powering Executive KPIs, Clinic/Specialty
--           utilization scorecards, revenue leakage decomposition, and
--           leakage-free point-in-time patient history features.
--
-- Design Note (Avoiding Multi-Fact Fan-Out / Chasm Traps):
--   fact_appointments (appointment grain), fact_provider_capacity (doctor-day
--   grain), and fact_billing (bill grain) are ALWAYS pre-aggregated to their
--   shared conformed dimension grain in separate CTEs before joining.
-- =============================================================================

DROP VIEW IF EXISTS vw_patient_appointment_history;
DROP VIEW IF EXISTS vw_specialty_clinic_monthly;
DROP VIEW IF EXISTS vw_clinic_monthly_kpis;
DROP VIEW IF EXISTS vw_executive_monthly_kpis;

-- =============================================================================
-- 1. vw_executive_monthly_kpis
--    Grain: 1 row per historical calendar month (year_month)
--    Answers: Monthly Total Scheduled, Completed, No-Show Rate %, Same-Day
--             Cancellation Rate %, Provider Utilization Rate %, Monthly Revenue
--             Leakage ($), MoM deltas (LAG), 3-month rolling averages, and
--             cumulative leakage (SUM OVER).
-- =============================================================================
CREATE VIEW vw_executive_monthly_kpis AS
WITH monthly_appointments AS (
    SELECT
        dd.year_month,
        dd.month_start_date,
        COUNT(*)                                                    AS total_scheduled,
        SUM(fa.is_completed)                                        AS completed_visits,
        SUM(fa.is_no_show)                                          AS no_show_visits,
        SUM(fa.is_cancelled_same_day)                               AS same_day_cancels,
        SUM(fa.is_cancelled_advance)                                AS advance_cancels,
        ROUND(SUM(fa.lost_revenue), 2)                              AS slot_revenue_leakage,
        ROUND(SUM(CASE
            WHEN fa.is_no_show = 1 THEN fa.consult_fee ELSE 0
        END), 2)                                                    AS noshow_lost_revenue,
        ROUND(SUM(CASE
            WHEN fa.is_cancelled_same_day = 1 THEN fa.consult_fee ELSE 0
        END), 2)                                                    AS sameday_cancel_lost_revenue,
        SUM(CASE
            WHEN fa.billing_flag IN ('Unbilled', 'Billing Error (Quarantined)')
            THEN 1 ELSE 0
        END)                                                        AS unbilled_completed_visits,
        ROUND(SUM(CASE
            WHEN fa.billing_flag IN ('Unbilled', 'Billing Error (Quarantined)')
            THEN fa.consult_fee ELSE 0
        END), 2)                                                    AS unbilled_visit_leakage
    FROM fact_appointments fa
    JOIN dim_date dd ON dd.date_key = fa.appointment_date_key
    WHERE fa.is_scheduled = 0
      AND dd.is_history = 1
    GROUP BY dd.year_month, dd.month_start_date
),
monthly_capacity AS (
    SELECT
        dd.year_month,
        SUM(fpc.available_slots)                                    AS available_slot_capacity,
        ROUND(SUM(fpc.available_hours), 1)                          AS available_provider_hours,
        SUM(CASE WHEN fpc.day_status = 'Worked' THEN 1 ELSE 0 END)  AS worked_doctor_days
    FROM fact_provider_capacity fpc
    JOIN dim_date dd ON dd.date_key = fpc.date_key
    WHERE dd.is_history = 1
    GROUP BY dd.year_month
),
monthly_billing AS (
    SELECT
        dd.year_month,
        ROUND(SUM(CASE
            WHEN fb.bill_type = 'Visit' THEN fb.billed_amount ELSE 0
        END), 2)                                                    AS gross_visit_billed,
        ROUND(SUM(CASE
            WHEN fb.bill_type = 'Visit' AND fb.payment_status = 'Paid'
            THEN fb.billed_amount ELSE 0
        END), 2)                                                    AS paid_visit_revenue,
        ROUND(SUM(CASE
            WHEN fb.bill_type = 'No-Show Fee' AND fb.payment_status = 'Paid'
            THEN fb.billed_amount ELSE 0
        END), 2)                                                    AS noshow_fee_recovered,
        ROUND(SUM(fb.written_off_amount), 2)                        AS written_off_revenue,
        ROUND(SUM(fb.insurance_denied_amount), 2)                   AS payer_denied_revenue
    FROM fact_billing fb
    JOIN dim_date dd ON dd.date_key = fb.service_date_key
    WHERE dd.is_history = 1
    GROUP BY dd.year_month
),
combined AS (
    SELECT
        ma.year_month,
        ma.month_start_date,
        ma.total_scheduled,
        ma.completed_visits,
        ma.no_show_visits,
        ma.same_day_cancels,
        ma.advance_cancels,
        mc.available_slot_capacity,
        mc.available_provider_hours,
        mc.worked_doctor_days,
        ROUND(100.0 * ma.no_show_visits / NULLIF(ma.total_scheduled, 0), 2)             AS no_show_rate_pct,
        ROUND(100.0 * ma.no_show_visits
              / NULLIF(ma.total_scheduled - ma.advance_cancels, 0), 2)                  AS no_show_rate_net_pct,
        ROUND(100.0 * ma.same_day_cancels / NULLIF(ma.total_scheduled, 0), 2)           AS same_day_cancel_rate_pct,
        ROUND(100.0 * ma.completed_visits / NULLIF(mc.available_slot_capacity, 0), 2)   AS provider_utilization_pct,
        ROUND(100.0 * (ma.total_scheduled - ma.advance_cancels)
              / NULLIF(mc.available_slot_capacity, 0), 2)                               AS slot_booking_fill_pct,
        COALESCE(mb.gross_visit_billed, 0.0)                                            AS gross_visit_billed,
        COALESCE(mb.paid_visit_revenue, 0.0)                                            AS paid_visit_revenue,
        ma.noshow_lost_revenue,
        ma.sameday_cancel_lost_revenue,
        ma.slot_revenue_leakage,
        ma.unbilled_completed_visits,
        ma.unbilled_visit_leakage,
        ROUND(ma.slot_revenue_leakage + ma.unbilled_visit_leakage, 2)                   AS gross_revenue_leakage,
        COALESCE(mb.noshow_fee_recovered, 0.0)                                          AS noshow_fee_recovered,
        ROUND(ma.slot_revenue_leakage + ma.unbilled_visit_leakage
              - COALESCE(mb.noshow_fee_recovered, 0.0), 2)                              AS net_revenue_leakage,
        COALESCE(mb.written_off_revenue, 0.0)                                           AS written_off_revenue,
        COALESCE(mb.payer_denied_revenue, 0.0)                                          AS payer_denied_revenue
    FROM monthly_appointments ma
    LEFT JOIN monthly_capacity mc ON mc.year_month = ma.year_month
    LEFT JOIN monthly_billing  mb ON mb.year_month = ma.year_month
)
SELECT
    c.*,
    -- MoM comparisons via LAG()
    LAG(c.no_show_rate_pct) OVER (ORDER BY c.year_month)                                AS prev_month_no_show_rate_pct,
    ROUND(c.no_show_rate_pct
          - LAG(c.no_show_rate_pct) OVER (ORDER BY c.year_month), 2)                    AS mom_no_show_delta_pp,
    LAG(c.provider_utilization_pct) OVER (ORDER BY c.year_month)                        AS prev_month_utilization_pct,
    ROUND(c.provider_utilization_pct
          - LAG(c.provider_utilization_pct) OVER (ORDER BY c.year_month), 2)            AS mom_utilization_delta_pp,
    LAG(c.net_revenue_leakage) OVER (ORDER BY c.year_month)                             AS prev_month_net_leakage,
    ROUND(100.0 * (c.net_revenue_leakage
          - LAG(c.net_revenue_leakage) OVER (ORDER BY c.year_month))
          / NULLIF(LAG(c.net_revenue_leakage) OVER (ORDER BY c.year_month), 0), 2)      AS mom_net_leakage_change_pct,
    -- 3-month rolling weighted no-show rate & utilization
    ROUND(100.0 * SUM(c.no_show_visits) OVER (
              ORDER BY c.year_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
          ) / NULLIF(SUM(c.total_scheduled) OVER (
              ORDER BY c.year_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
          ), 0), 2)                                                                     AS rolling_3m_no_show_rate_pct,
    ROUND(100.0 * SUM(c.completed_visits) OVER (
              ORDER BY c.year_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
          ) / NULLIF(SUM(c.available_slot_capacity) OVER (
              ORDER BY c.year_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
          ), 0), 2)                                                                     AS rolling_3m_utilization_pct,
    -- Running cumulative leakage across the 18-month window
    ROUND(SUM(c.net_revenue_leakage) OVER (
              ORDER BY c.year_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ), 2)                                                                         AS cumulative_net_leakage
FROM combined c;


-- =============================================================================
-- 2. vw_clinic_monthly_kpis
--    Grain: 1 row per clinic x historical calendar month
--    Powers clinic trend lines, 3-month rolling no-show rates, and monthly ranks
-- =============================================================================
CREATE VIEW vw_clinic_monthly_kpis AS
WITH clinic_appts AS (
    SELECT
        dd.year_month,
        dd.month_start_date,
        fa.clinic_key,
        COUNT(*)                                                    AS total_scheduled,
        SUM(fa.is_completed)                                        AS completed_visits,
        SUM(fa.is_no_show)                                          AS no_show_visits,
        SUM(fa.is_cancelled_same_day)                               AS same_day_cancels,
        SUM(fa.is_cancelled_advance)                                AS advance_cancels,
        ROUND(SUM(fa.lost_revenue), 2)                              AS slot_revenue_leakage,
        ROUND(SUM(CASE
            WHEN fa.billing_flag IN ('Unbilled', 'Billing Error (Quarantined)')
            THEN fa.consult_fee ELSE 0
        END), 2)                                                    AS unbilled_visit_leakage
    FROM fact_appointments fa
    JOIN dim_date dd ON dd.date_key = fa.appointment_date_key
    WHERE fa.is_scheduled = 0
      AND dd.is_history = 1
    GROUP BY dd.year_month, dd.month_start_date, fa.clinic_key
),
clinic_cap AS (
    SELECT
        dd.year_month,
        fpc.clinic_key,
        SUM(fpc.available_slots)                                    AS available_slot_capacity
    FROM fact_provider_capacity fpc
    JOIN dim_date dd ON dd.date_key = fpc.date_key
    WHERE dd.is_history = 1
    GROUP BY dd.year_month, fpc.clinic_key
),
clinic_bills AS (
    SELECT
        dd.year_month,
        fb.clinic_key,
        ROUND(SUM(CASE
            WHEN fb.bill_type = 'Visit' THEN fb.billed_amount ELSE 0
        END), 2)                                                    AS gross_visit_billed,
        ROUND(SUM(CASE
            WHEN fb.bill_type = 'No-Show Fee' AND fb.payment_status = 'Paid'
            THEN fb.billed_amount ELSE 0
        END), 2)                                                    AS noshow_fee_recovered
    FROM fact_billing fb
    JOIN dim_date dd ON dd.date_key = fb.service_date_key
    WHERE dd.is_history = 1
    GROUP BY dd.year_month, fb.clinic_key
)
SELECT
    ca.year_month,
    ca.month_start_date,
    dc.clinic_id,
    dc.clinic_name,
    dc.city,
    ca.total_scheduled,
    ca.completed_visits,
    ca.no_show_visits,
    ca.same_day_cancels,
    ca.advance_cancels,
    cc.available_slot_capacity,
    ROUND(100.0 * ca.no_show_visits / NULLIF(ca.total_scheduled, 0), 2)                 AS no_show_rate_pct,
    ROUND(100.0 * ca.same_day_cancels / NULLIF(ca.total_scheduled, 0), 2)               AS same_day_cancel_rate_pct,
    ROUND(100.0 * ca.completed_visits / NULLIF(cc.available_slot_capacity, 0), 2)       AS provider_utilization_pct,
    COALESCE(cb.gross_visit_billed, 0.0)                                                AS gross_visit_billed,
    ca.slot_revenue_leakage,
    ca.unbilled_visit_leakage,
    COALESCE(cb.noshow_fee_recovered, 0.0)                                              AS noshow_fee_recovered,
    ROUND(ca.slot_revenue_leakage + ca.unbilled_visit_leakage
          - COALESCE(cb.noshow_fee_recovered, 0.0), 2)                                  AS net_revenue_leakage,
    ROUND(100.0 * SUM(ca.no_show_visits) OVER (
              PARTITION BY ca.clinic_key
              ORDER BY ca.year_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
          ) / NULLIF(SUM(ca.total_scheduled) OVER (
              PARTITION BY ca.clinic_key
              ORDER BY ca.year_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
          ), 0), 2)                                                                     AS rolling_3m_no_show_rate_pct,
    RANK() OVER (
        PARTITION BY ca.year_month
        ORDER BY 1.0 * ca.completed_visits / NULLIF(cc.available_slot_capacity, 0) DESC
    )                                                                                   AS monthly_utilization_rank
FROM clinic_appts ca
JOIN dim_clinics dc       ON dc.clinic_key = ca.clinic_key
LEFT JOIN clinic_cap cc   ON cc.year_month = ca.year_month AND cc.clinic_key = ca.clinic_key
LEFT JOIN clinic_bills cb ON cb.year_month = ca.year_month AND cb.clinic_key = ca.clinic_key;


-- =============================================================================
-- 3. vw_specialty_clinic_monthly
--    Grain: 1 row per historical month x clinic x specialty
--    Cleanly aligns appointment outcomes with specialty-level doctor capacity
-- =============================================================================
CREATE VIEW vw_specialty_clinic_monthly AS
WITH spec_appts AS (
    SELECT
        dd.year_month,
        fa.clinic_key,
        doc.specialty,
        COUNT(*)                                                    AS total_scheduled,
        SUM(fa.is_completed)                                        AS completed_visits,
        SUM(fa.is_no_show)                                          AS no_show_visits,
        SUM(fa.is_cancelled_same_day)                               AS same_day_cancels,
        SUM(fa.is_cancelled_advance)                                AS advance_cancels,
        ROUND(SUM(fa.lost_revenue), 2)                              AS slot_revenue_leakage,
        ROUND(SUM(CASE
            WHEN fa.billing_flag IN ('Unbilled', 'Billing Error (Quarantined)')
            THEN fa.consult_fee ELSE 0
        END), 2)                                                    AS unbilled_visit_leakage
    FROM fact_appointments fa
    JOIN dim_date dd     ON dd.date_key   = fa.appointment_date_key
    JOIN dim_doctors doc ON doc.doctor_key = fa.doctor_key
    WHERE fa.is_scheduled = 0
      AND dd.is_history = 1
    GROUP BY dd.year_month, fa.clinic_key, doc.specialty
),
spec_cap AS (
    SELECT
        dd.year_month,
        fpc.clinic_key,
        doc.specialty,
        SUM(fpc.available_slots)                                    AS available_slot_capacity,
        ROUND(SUM(fpc.available_slots * doc.cost_per_slot), 2)      AS provider_capacity_cost
    FROM fact_provider_capacity fpc
    JOIN dim_date dd     ON dd.date_key    = fpc.date_key
    JOIN dim_doctors doc ON doc.doctor_key = fpc.doctor_key
    WHERE dd.is_history = 1
    GROUP BY dd.year_month, fpc.clinic_key, doc.specialty
)
SELECT
    sa.year_month,
    dc.clinic_id,
    dc.clinic_name,
    sa.specialty,
    sa.total_scheduled,
    sa.completed_visits,
    sa.no_show_visits,
    sa.same_day_cancels,
    sa.advance_cancels,
    sc.available_slot_capacity,
    sc.provider_capacity_cost,
    ROUND(100.0 * sa.no_show_visits / NULLIF(sa.total_scheduled, 0), 2)                 AS no_show_rate_pct,
    ROUND(100.0 * sa.completed_visits / NULLIF(sc.available_slot_capacity, 0), 2)       AS provider_utilization_pct,
    sa.slot_revenue_leakage,
    sa.unbilled_visit_leakage,
    ROUND(sa.slot_revenue_leakage + sa.unbilled_visit_leakage, 2)                       AS gross_revenue_leakage
FROM spec_appts sa
JOIN dim_clinics dc   ON dc.clinic_key = sa.clinic_key
LEFT JOIN spec_cap sc ON sc.year_month = sa.year_month
                     AND sc.clinic_key = sa.clinic_key
                     AND sc.specialty  = sa.specialty;


-- =============================================================================
-- 4. vw_patient_appointment_history
--    Grain: 1 row per appointment (historical + forward-booked Scheduled)
--    Leakage Prevention:
--      Window frames use `ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING`
--      ordered strictly by (appointment_datetime, appointment_key) and count
--      ONLY resolved historical visits (`is_scheduled = 0`). The current
--      appointment's outcome NEVER enters any prior_* feature.
-- =============================================================================
CREATE VIEW vw_patient_appointment_history AS
WITH base AS (
    SELECT
        fa.appointment_key,
        fa.appointment_id,
        fa.patient_key,
        dp.patient_hash,
        dp.insurance_type,
        dp.gender,
        dp.distance_km,
        dp.distance_band,
        dp.sms_opt_in,
        fa.doctor_key,
        fa.clinic_key,
        fa.appointment_date_key,
        fa.appointment_datetime,
        fa.booking_timestamp,
        fa.appointment_type,
        fa.booking_channel,
        fa.sms_reminder_sent,
        fa.sms_reminder_status,
        fa.booking_lead_days,
        fa.lead_time_bucket,
        fa.lead_time_bucket_order,
        fa.day_of_week,
        fa.day_of_week_num,
        fa.slot_hour,
        fa.time_of_day_bucket,
        fa.patient_age_at_appt,
        fa.age_group_at_appt,
        fa.is_new_patient,
        fa.status,
        fa.is_completed,
        fa.is_no_show,
        fa.is_cancelled_same_day,
        fa.is_cancelled_advance,
        fa.is_scheduled,
        fa.consult_fee,
        fa.lost_revenue,
        ROW_NUMBER() OVER (
            PARTITION BY fa.patient_key
            ORDER BY fa.appointment_datetime, fa.appointment_key
        )                                                                               AS patient_appt_seq,
        COALESCE(SUM(CASE WHEN fa.is_scheduled = 0 THEN 1 ELSE 0 END) OVER (
            PARTITION BY fa.patient_key
            ORDER BY fa.appointment_datetime, fa.appointment_key
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ), 0)                                                                           AS prior_resolved_appts,
        COALESCE(SUM(fa.is_no_show) OVER (
            PARTITION BY fa.patient_key
            ORDER BY fa.appointment_datetime, fa.appointment_key
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ), 0)                                                                           AS prior_no_show_count,
        COALESCE(SUM(fa.is_completed) OVER (
            PARTITION BY fa.patient_key
            ORDER BY fa.appointment_datetime, fa.appointment_key
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ), 0)                                                                           AS prior_completed_count,
        COALESCE(SUM(fa.is_cancelled_same_day) OVER (
            PARTITION BY fa.patient_key
            ORDER BY fa.appointment_datetime, fa.appointment_key
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ), 0)                                                                           AS prior_sameday_cancel_count,
        LAG(fa.status) OVER (
            PARTITION BY fa.patient_key
            ORDER BY fa.appointment_datetime, fa.appointment_key
        )                                                                               AS prev_appointment_status,
        LAG(fa.appointment_datetime) OVER (
            PARTITION BY fa.patient_key
            ORDER BY fa.appointment_datetime, fa.appointment_key
        )                                                                               AS prev_appointment_datetime
    FROM fact_appointments fa
    JOIN dim_patients dp ON dp.patient_key = fa.patient_key
)
SELECT
    b.*,
    CASE
        WHEN b.prior_resolved_appts > 0
        THEN ROUND(1.0 * b.prior_no_show_count / b.prior_resolved_appts, 4)
        ELSE 0.0
    END                                                                                 AS prior_no_show_rate,
    CASE
        WHEN b.prev_appointment_status = 'No-Show' THEN 1 ELSE 0
    END                                                                                 AS prev_was_no_show,
    CASE
        WHEN b.prior_resolved_appts = 0 THEN '0 Prior Visits (First Seen)'
        WHEN b.prior_no_show_count  = 0 THEN '0 Prior No-Shows (Clean Returning)'
        WHEN b.prior_no_show_count  = 1 THEN '1 Prior No-Show'
        WHEN b.prior_no_show_count  = 2 THEN '2 Prior No-Shows'
        ELSE '3+ Prior No-Shows (Chronic)'
    END                                                                                 AS prior_noshow_cohort
FROM base b;
