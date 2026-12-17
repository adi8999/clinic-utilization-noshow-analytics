-- =============================================================================
-- 03_deep_dive_queries.sql
-- Clinic Utilization, No-Show & Revenue Leakage Analytics - Operational Deep Dives
-- -----------------------------------------------------------------------------
-- Target  : SQLite 3.35+ / PostgreSQL 13+ (requires 02_kpi_views.sql installed)
-- Purpose : Answers executive & operational root-cause questions using CTEs
--           and Window Functions (ROW_NUMBER, LAG, SUM OVER, AVG OVER, RANK).
-- =============================================================================


-- =============================================================================
-- QUERY 1: Executive Monthly KPI Scorecard & Revenue Leakage Trend
-- Question : How have provider utilization, no-show rate, same-day cancellations,
--            and net revenue leakage evolved month-over-month across the 18-month
--            operating window, and which months drove the worst leakage?
-- Windows  : LAG(), 3-month rolling SUM() OVER(), cumulative SUM() OVER(), RANK()
-- =============================================================================
SELECT
    year_month,
    total_scheduled,
    completed_visits,
    available_slot_capacity,
    provider_utilization_pct,
    no_show_rate_pct,
    mom_no_show_delta_pp,
    rolling_3m_no_show_rate_pct,
    same_day_cancel_rate_pct,
    slot_revenue_leakage,
    unbilled_visit_leakage,
    noshow_fee_recovered,
    net_revenue_leakage,
    ROUND(100.0 * net_revenue_leakage / SUM(net_revenue_leakage) OVER (), 2)    AS pct_of_total_18m_leakage,
    cumulative_net_leakage,
    RANK() OVER (ORDER BY net_revenue_leakage DESC)                             AS leakage_severity_rank
FROM vw_executive_monthly_kpis
ORDER BY year_month;


-- =============================================================================
-- QUERY 2A: Point-in-Time Prior No-Show Cohort Analysis (Zero Target Leakage)
-- Question : At the moment an appointment is upcoming, how strongly does a
--            patient's PRIOR no-show history (strictly before the current visit)
--            predict whether they miss the current appointment?
-- Windows  : ROW_NUMBER(), LAG(), SUM() OVER (ROWS UNBOUNDED PRECEDING TO 1 PRECEDING)
--            encapsulated in vw_patient_appointment_history, plus SUM() OVER () here.
-- =============================================================================
WITH cohort_outcomes AS (
    SELECT
        CASE prior_noshow_cohort
            WHEN '0 Prior Visits (First Seen)'        THEN 1
            WHEN '0 Prior No-Shows (Clean Returning)' THEN 2
            WHEN '1 Prior No-Show'                    THEN 3
            WHEN '2 Prior No-Shows'                   THEN 4
            ELSE 5
        END                                                                     AS cohort_order,
        prior_noshow_cohort,
        COUNT(*)                                                                AS scheduled_appointments,
        SUM(is_completed)                                                       AS completed_visits,
        SUM(is_no_show)                                                         AS no_show_visits,
        SUM(is_cancelled_same_day)                                              AS sameday_cancels,
        ROUND(100.0 * SUM(is_no_show) / COUNT(*), 2)                            AS current_appt_noshow_rate_pct,
        ROUND(100.0 * SUM(CASE WHEN prev_was_no_show = 1 AND is_no_show = 1 THEN 1 ELSE 0 END)
              / NULLIF(SUM(prev_was_no_show), 0), 2)                            AS noshow_rate_if_prev_was_noshow_pct,
        ROUND(SUM(lost_revenue), 2)                                             AS slot_revenue_leakage
    FROM vw_patient_appointment_history
    WHERE is_scheduled = 0
    GROUP BY prior_noshow_cohort
)
SELECT
    prior_noshow_cohort,
    scheduled_appointments,
    ROUND(100.0 * scheduled_appointments / SUM(scheduled_appointments) OVER (), 2) AS share_of_appts_pct,
    no_show_visits,
    current_appt_noshow_rate_pct,
    noshow_rate_if_prev_was_noshow_pct,
    ROUND(100.0 * no_show_visits / SUM(no_show_visits) OVER (), 2)                 AS share_of_noshows_pct,
    slot_revenue_leakage,
    ROUND(100.0 * slot_revenue_leakage / SUM(slot_revenue_leakage) OVER (), 2)     AS share_of_leakage_pct
FROM cohort_outcomes
ORDER BY cohort_order;


-- =============================================================================
-- QUERY 2B: Patient Repeat-Offender Pareto Concentration
-- Question : What share of active patients are repeat no-show offenders (2+ or 3+
--            no-shows), and how much of the group's total slot revenue leakage
--            is concentrated in that segment?
-- Windows  : SUM() OVER () for portfolio concentration shares
-- =============================================================================
WITH patient_lifetime AS (
    SELECT
        patient_key,
        COUNT(*)                                                                AS total_appts,
        SUM(is_no_show)                                                         AS lifetime_noshows,
        ROUND(SUM(lost_revenue), 2)                                             AS lifetime_lost_revenue
    FROM fact_appointments
    WHERE is_scheduled = 0
    GROUP BY patient_key
),
segmented AS (
    SELECT
        CASE
            WHEN lifetime_noshows = 0 THEN '1. Zero No-Shows'
            WHEN lifetime_noshows = 1 THEN '2. Single No-Show (1)'
            WHEN lifetime_noshows = 2 THEN '3. Repeat Offender (2)'
            ELSE                           '4. Chronic Offender (3+)'
        END                                                                     AS offender_segment,
        COUNT(*)                                                                AS patient_count,
        SUM(total_appts)                                                        AS total_appts,
        SUM(lifetime_noshows)                                                   AS total_noshows,
        ROUND(SUM(lifetime_lost_revenue), 2)                                    AS total_lost_revenue
    FROM patient_lifetime
    GROUP BY 1
)
SELECT
    offender_segment,
    patient_count,
    ROUND(100.0 * patient_count / SUM(patient_count) OVER (), 2)                AS pct_of_patients,
    total_appts,
    total_noshows,
    ROUND(100.0 * total_noshows / SUM(total_noshows) OVER (), 2)                AS pct_of_all_noshows,
    total_lost_revenue,
    ROUND(100.0 * total_lost_revenue / SUM(total_lost_revenue) OVER (), 2)      AS pct_of_lost_revenue
FROM segmented
ORDER BY offender_segment;


-- =============================================================================
-- QUERY 3A: Lead-Time x SMS Reminder x Booking Channel Impact Matrix
-- Question : How do booking lead time, SMS reminder delivery, and booking channel
--            interact to drive no-shows, and how many percentage points does an
--            SMS reminder shave off the no-show rate within the same lead-time
--            and channel cell?
-- Windows  : MAX() OVER (PARTITION BY lead_time_bucket, booking_channel) to
--            benchmark 'Not Sent' directly against 'Sent' in the same cell,
--            plus SUM() OVER () for share of total no-shows.
-- =============================================================================
WITH cell_stats AS (
    SELECT
        fa.lead_time_bucket_order,
        fa.lead_time_bucket,
        fa.booking_channel,
        fa.sms_reminder_status,
        COUNT(*)                                                                AS appointments,
        SUM(fa.is_no_show)                                                      AS no_shows,
        ROUND(100.0 * SUM(fa.is_no_show) / COUNT(*), 2)                         AS no_show_rate_pct,
        ROUND(SUM(fa.lost_revenue), 2)                                          AS lost_revenue
    FROM fact_appointments fa
    WHERE fa.is_scheduled = 0
      AND fa.booking_channel <> 'Unknown'
      AND fa.sms_reminder_status IN ('Sent', 'Not Sent')
    GROUP BY
        fa.lead_time_bucket_order,
        fa.lead_time_bucket,
        fa.booking_channel,
        fa.sms_reminder_status
    HAVING COUNT(*) >= 30
)
SELECT
    lead_time_bucket,
    booking_channel,
    sms_reminder_status,
    appointments,
    no_shows,
    no_show_rate_pct,
    ROUND(no_show_rate_pct - MAX(CASE
              WHEN sms_reminder_status = 'Sent' THEN no_show_rate_pct
          END) OVER (PARTITION BY lead_time_bucket, booking_channel), 2)        AS vs_sms_sent_delta_pp,
    lost_revenue,
    ROUND(100.0 * no_shows / SUM(no_shows) OVER (), 2)                          AS share_of_matrix_noshows_pct
FROM cell_stats
ORDER BY lead_time_bucket_order, booking_channel, sms_reminder_status;


-- =============================================================================
-- QUERY 3B: Day-of-Week x Time-of-Day Slot Vulnerability Heatmap
-- Question : Which weekday and time-of-day blocks experience the steepest
--            no-show and same-day cancellation leakage (e.g., Monday AM, Friday PM)?
-- Windows  : RANK() OVER (), AVG() OVER (), SUM() OVER ()
-- =============================================================================
WITH slot_cells AS (
    SELECT
        day_of_week_num,
        day_of_week,
        time_of_day_bucket,
        COUNT(*)                                                                AS scheduled_appts,
        SUM(is_no_show)                                                         AS no_shows,
        SUM(is_cancelled_same_day)                                              AS sameday_cancels,
        ROUND(100.0 * SUM(is_no_show) / COUNT(*), 2)                            AS no_show_rate_pct,
        ROUND(100.0 * SUM(is_no_show + is_cancelled_same_day) / COUNT(*), 2)    AS unfilled_slot_loss_pct,
        ROUND(SUM(lost_revenue), 2)                                             AS slot_revenue_leakage
    FROM fact_appointments
    WHERE is_scheduled = 0
    GROUP BY day_of_week_num, day_of_week, time_of_day_bucket
)
SELECT
    day_of_week,
    time_of_day_bucket,
    scheduled_appts,
    no_show_rate_pct,
    unfilled_slot_loss_pct,
    slot_revenue_leakage,
    ROUND(100.0 * slot_revenue_leakage / SUM(slot_revenue_leakage) OVER (), 2)  AS share_of_leakage_pct,
    RANK() OVER (ORDER BY no_show_rate_pct DESC)                                AS noshow_rate_rank
FROM slot_cells
ORDER BY day_of_week_num,
         CASE time_of_day_bucket
             WHEN 'Morning (8-12)'        THEN 1
             WHEN 'Afternoon (12-16)'     THEN 2
             ELSE 3
         END;


-- =============================================================================
-- QUERY 4A: Clinic & Specialty Benchmarking (Utilization & Lost Revenue Ranks)
-- Question : How do the 4 clinics and 6 specialties rank on provider utilization
--            and gross revenue leakage across the 18-month historical window?
-- Windows  : RANK() OVER (), SUM() OVER ()
-- =============================================================================
WITH clinic_totals AS (
    SELECT
        'Clinic'                                                                AS dimension_type,
        clinic_id || ' - ' || clinic_name                                       AS entity_name,
        SUM(total_scheduled)                                                    AS total_scheduled,
        SUM(completed_visits)                                                   AS completed_visits,
        SUM(no_show_visits)                                                     AS no_show_visits,
        SUM(available_slot_capacity)                                            AS available_slot_capacity,
        ROUND(100.0 * SUM(completed_visits)
              / NULLIF(SUM(available_slot_capacity), 0), 2)                     AS provider_utilization_pct,
        ROUND(100.0 * SUM(no_show_visits)
              / NULLIF(SUM(total_scheduled), 0), 2)                             AS no_show_rate_pct,
        ROUND(SUM(slot_revenue_leakage), 2)                                     AS slot_revenue_leakage,
        ROUND(SUM(unbilled_visit_leakage), 2)                                   AS unbilled_visit_leakage,
        ROUND(SUM(gross_revenue_leakage), 2)                                    AS gross_revenue_leakage
    FROM vw_specialty_clinic_monthly
    GROUP BY clinic_id, clinic_name
),
specialty_totals AS (
    SELECT
        'Specialty'                                                             AS dimension_type,
        specialty                                                               AS entity_name,
        SUM(total_scheduled)                                                    AS total_scheduled,
        SUM(completed_visits)                                                   AS completed_visits,
        SUM(no_show_visits)                                                     AS no_show_visits,
        SUM(available_slot_capacity)                                            AS available_slot_capacity,
        ROUND(100.0 * SUM(completed_visits)
              / NULLIF(SUM(available_slot_capacity), 0), 2)                     AS provider_utilization_pct,
        ROUND(100.0 * SUM(no_show_visits)
              / NULLIF(SUM(total_scheduled), 0), 2)                             AS no_show_rate_pct,
        ROUND(SUM(slot_revenue_leakage), 2)                                     AS slot_revenue_leakage,
        ROUND(SUM(unbilled_visit_leakage), 2)                                   AS unbilled_visit_leakage,
        ROUND(SUM(gross_revenue_leakage), 2)                                    AS gross_revenue_leakage
    FROM vw_specialty_clinic_monthly
    GROUP BY specialty
),
unioned AS (
    SELECT * FROM clinic_totals
    UNION ALL
    SELECT * FROM specialty_totals
)
SELECT
    dimension_type,
    entity_name,
    total_scheduled,
    completed_visits,
    available_slot_capacity,
    provider_utilization_pct,
    RANK() OVER (PARTITION BY dimension_type ORDER BY provider_utilization_pct DESC) AS utilization_rank,
    no_show_rate_pct,
    slot_revenue_leakage,
    unbilled_visit_leakage,
    gross_revenue_leakage,
    ROUND(100.0 * gross_revenue_leakage
          / SUM(gross_revenue_leakage) OVER (PARTITION BY dimension_type), 2)        AS share_of_group_leakage_pct,
    RANK() OVER (PARTITION BY dimension_type ORDER BY gross_revenue_leakage DESC)    AS leakage_rank
FROM unioned
ORDER BY dimension_type, leakage_rank;


-- =============================================================================
-- QUERY 4B: Doctor Scorecard & Within-Specialty Peer Benchmarking
-- Question : Which individual providers outperform or lag their specialty peers
--            on slot utilization and revenue leakage?
-- Windows  : RANK() OVER (PARTITION BY specialty), AVG() OVER (PARTITION BY specialty)
-- =============================================================================
WITH doc_appts AS (
    SELECT
        fa.doctor_key,
        COUNT(*)                                                                AS total_scheduled,
        SUM(fa.is_completed)                                                    AS completed_visits,
        SUM(fa.is_no_show)                                                      AS no_show_visits,
        ROUND(SUM(fa.lost_revenue), 2)                                          AS slot_revenue_leakage,
        ROUND(SUM(CASE
            WHEN fa.billing_flag IN ('Unbilled', 'Billing Error (Quarantined)')
            THEN fa.consult_fee ELSE 0
        END), 2)                                                                AS unbilled_visit_leakage
    FROM fact_appointments fa
    WHERE fa.is_scheduled = 0
    GROUP BY fa.doctor_key
),
doc_cap AS (
    SELECT
        fpc.doctor_key,
        SUM(fpc.available_slots)                                                AS available_slot_capacity
    FROM fact_provider_capacity fpc
    JOIN dim_date dd ON dd.date_key = fpc.date_key
    WHERE dd.is_history = 1
    GROUP BY fpc.doctor_key
),
doc_metrics AS (
    SELECT
        doc.doctor_id,
        doc.doctor_name,
        dc.clinic_id,
        doc.specialty,
        doc.consult_fee,
        da.total_scheduled,
        da.completed_visits,
        dcap.available_slot_capacity,
        ROUND(100.0 * da.completed_visits / NULLIF(dcap.available_slot_capacity, 0), 2) AS utilization_pct,
        ROUND(100.0 * da.no_show_visits / NULLIF(da.total_scheduled, 0), 2)             AS no_show_rate_pct,
        ROUND(da.slot_revenue_leakage + da.unbilled_visit_leakage, 2)                   AS gross_revenue_leakage
    FROM doc_appts da
    JOIN dim_doctors doc ON doc.doctor_key = da.doctor_key
    JOIN dim_clinics dc  ON dc.clinic_key  = doc.clinic_key
    JOIN doc_cap dcap    ON dcap.doctor_key = da.doctor_key
)
SELECT
    doctor_id,
    doctor_name,
    clinic_id,
    specialty,
    completed_visits,
    available_slot_capacity,
    utilization_pct,
    ROUND(utilization_pct - AVG(utilization_pct) OVER (PARTITION BY specialty), 2)      AS vs_specialty_avg_util_pp,
    no_show_rate_pct,
    gross_revenue_leakage,
    RANK() OVER (PARTITION BY specialty ORDER BY utilization_pct DESC)                  AS specialty_utilization_rank,
    RANK() OVER (ORDER BY gross_revenue_leakage DESC)                                   AS overall_leakage_rank
FROM doc_metrics
ORDER BY specialty, specialty_utilization_rank;


-- =============================================================================
-- QUERY 4C: 3-Month Rolling Average No-Show Trends by Specialty
-- Question : Are specialty no-show rates trending up or down once short-term
--            monthly noise and seasonal spikes are smoothed over a 3-month window?
-- Windows  : LAG(), SUM() OVER (PARTITION BY specialty ROWS 2 PRECEDING TO CURRENT)
-- =============================================================================
WITH spec_monthly AS (
    SELECT
        year_month,
        specialty,
        SUM(total_scheduled)                                                    AS total_scheduled,
        SUM(no_show_visits)                                                     AS no_show_visits,
        SUM(completed_visits)                                                   AS completed_visits,
        SUM(available_slot_capacity)                                            AS available_slot_capacity,
        ROUND(100.0 * SUM(no_show_visits) / NULLIF(SUM(total_scheduled), 0), 2) AS monthly_no_show_rate_pct,
        ROUND(100.0 * SUM(completed_visits)
              / NULLIF(SUM(available_slot_capacity), 0), 2)                     AS monthly_utilization_pct
    FROM vw_specialty_clinic_monthly
    GROUP BY year_month, specialty
)
SELECT
    specialty,
    year_month,
    total_scheduled,
    no_show_visits,
    monthly_no_show_rate_pct,
    ROUND(monthly_no_show_rate_pct - LAG(monthly_no_show_rate_pct) OVER (
              PARTITION BY specialty ORDER BY year_month
          ), 2)                                                                 AS mom_no_show_delta_pp,
    ROUND(100.0 * SUM(no_show_visits) OVER (
              PARTITION BY specialty
              ORDER BY year_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
          ) / NULLIF(SUM(total_scheduled) OVER (
              PARTITION BY specialty
              ORDER BY year_month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
          ), 0), 2)                                                             AS rolling_3m_no_show_rate_pct,
    monthly_utilization_pct
FROM spec_monthly
ORDER BY specialty, year_month;
