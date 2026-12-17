# Data Dictionary, KPI Formulas & BI Semantic Specification

**Project:** Clinic Utilization, Patient No-Show & Revenue Leakage Analytics  
**Warehouse Engine:** SQLite 3.35+ (`data/processed/clinic_ops.db`) — ANSI/PostgreSQL-portable DDL  
**Historical Extract Window:** `2025-06-01` through `2026-11-30` (18 full months, $n = 53,014$ historical appointments)  
**Forward-Booked Active Horizon:** `2026-12-01` through `2026-12-31` ($n = 1,221$ `Scheduled` appointments)

---

## 1. Executive KPI Definitions & Mathematical Formulas

All historical operational KPIs filter to **resolved historical appointments** (`fact_appointments.is_scheduled = 0` and `dim_date.is_history = 1`). Forward-booked appointments (`status = 'Scheduled'`) are excluded from historical rate denominators and scored separately for proactive operational intervention.

| KPI Name | Business Formula | SQL / Semantic Definition | Operational Interpretation |
|---|---|---|---|
| **Total Scheduled (Historical)** | $\text{Count of historical booked slots}$ | `COUNT(*) WHERE is_scheduled = 0` | Demand booked onto the schedule across all statuses (`Completed`, `No-Show`, `Cancelled_Same_Day`, `Cancelled_Advance`). |
| **No-Show Rate % (Headline)** | $\frac{\text{No-Show Visits}}{\text{Total Scheduled}} \times 100$ | `100.0 * SUM(is_no_show) / COUNT(*)` | Share of all historical scheduled appointments where the patient failed to arrive without cancelling. |
| **Net No-Show Rate % (Active Roster)** | $\frac{\text{No-Show Visits}}{\text{Total Scheduled} - \text{Advance Cancels}} \times 100$ | `100.0 * SUM(is_no_show) / NULLIF(COUNT(*) - SUM(is_cancelled_advance), 0)` | Share of active day-of-service roster (`Completed + No-Show + Cancelled_Same_Day`) lost to no-shows; matches the T-48h risk-model population. |
| **Same-Day Cancellation Rate %** | $\frac{\text{Same-Day Cancels}}{\text{Total Scheduled}} \times 100$ | `100.0 * SUM(is_cancelled_same_day) / COUNT(*)` | Late cancellations occurring too close to slot start to be reliably backfilled without a standby buffer. |
| **Provider Utilization Rate %** | $\frac{\text{Completed Visits}}{\text{Available Slot Capacity}} \times 100$ | `100.0 * SUM(fa.is_completed) / NULLIF(SUM(fpc.available_slots), 0)` | Productive clinical capacity utilization on worked provider days (pre-aggregated separately across `fact_appointments` and `fact_provider_capacity` to prevent multi-fact fan-out). |
| **Slot Revenue Leakage (\$)** | $\sum (\text{Consult Fee}_{\text{No-Show or Same-Day Cancel}})$ | `SUM(CASE WHEN is_no_show = 1 OR is_cancelled_same_day = 1 THEN consult_fee ELSE 0 END)` | Direct consultation fee value lost on perished appointment slots. Advance cancellations are assumed re-bookable and carry `\$0` slot loss. |
| **Unbilled Visit Leakage (\$)** | $\sum (\text{Consult Fee}_{\text{Completed without Valid Bill}})$ | `SUM(CASE WHEN billing_flag IN ('Unbilled', 'Billing Error (Quarantined)') THEN consult_fee ELSE 0 END)` | Revenue-cycle leakage on completed clinical encounters that either lacked a billing record or failed billing validation (`billed_amount <= 0`). |
| **Gross Revenue Leakage (\$)** | $\text{Slot Leakage} + \text{Unbilled Visit Leakage}$ | `slot_revenue_leakage + unbilled_visit_leakage` | Total pre-recovery operational + revenue-cycle leakage across the clinic group. |
| **Net Revenue Leakage (\$)** | $\text{Gross Leakage} - \text{Paid No-Show Fees}$ | `slot_revenue_leakage + unbilled_visit_leakage - noshow_fee_recovered` | Bottom-line unrecovered revenue loss after crediting collected `\$50` administrative no-show fees. |
| **Expected Revenue at Risk (\$)** | $p_{\text{no-show}} \times \text{Consult Fee}$ | `ROUND(no_show_risk_score * consult_fee, 2)` | Point-in-time expected dollar loss for an upcoming `Scheduled` appointment, used to rank coordinator outreach queues. |

---

## 2. Privacy, De-Identification & Leakage-Prevention Governance

1. **PII / PHI Removal:**
   - Raw `patient_id` and raw `dob` exist **only** in `data/raw/raw_patients.csv` and are stripped prior to warehouse loading and BI export.
   - `dim_patients.patient_hash` stores a 16-hex-character salted SHA-256 digest (`SHA-256(CLINIC_HASH_SALT || '|' || patient_id)[:16]`).
   - Age is represented via integer `age_at_snapshot`, `patient_age_at_appt`, and five-band `age_group` (`0-17`, `18-34`, `35-49`, `50-64`, `65+`).
2. **Zero Target Leakage Contract:**
   - Point-in-time patient history features (`prior_resolved_appts`, `prior_no_show_count`, `prior_no_show_rate`, `prev_was_no_show`) in `vw_patient_appointment_history` use `ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING` ordered strictly by `(appointment_datetime, appointment_key)` and count only resolved visits (`is_scheduled = 0`).
   - Post-outcome columns (`status`, `is_no_show`, `is_completed`, `lost_revenue`, `billing_flag`, `fact_billing.*`) are strictly excluded from the feature matrix in `scripts/03_stats_and_risk_model.py`.
   - Model evaluation uses an **out-of-time chronological holdout** (Train: `2025-06-01` to `2026-07-31`; Test: `2026-08-01` to `2026-11-30`), preventing future macro patterns or future patient visits from leaking backward.

---

## 3. Star Schema Table Grain & Column Reference

### 3.1 `dim_date`
- **Grain:** 1 row per calendar day from earliest booking date (`2025-02-04`) through forward schedule horizon (`2026-12-31`) — **696 rows**.
- **Primary Key:** `date_key` (`YYYYMMDD` smart integer key).

| Column | Type | Description |
|---|---|---|
| `date_key` | `INTEGER PK` | Smart date key (`20250601` = `2025-06-01`). |
| `full_date` | `TEXT` | ISO-8601 date (`YYYY-MM-DD`). |
| `year`, `quarter`, `month` | `INTEGER` | Calendar year, quarter (`1..4`), and month (`1..12`). |
| `month_name`, `year_month` | `TEXT` | Full month name (`June`) and sortable year-month (`2025-06`). |
| `month_start_date` | `TEXT` | First day of the month (`YYYY-MM-01`) for BI date-axis binding. |
| `week_of_year`, `day_of_month` | `INTEGER` | ISO week number (`1..53`) and day of month (`1..31`). |
| `day_of_week_num`, `day_name` | `INTEGER`, `TEXT` | `0 = Monday .. 6 = Sunday` and weekday name. |
| `is_weekend`, `is_federal_holiday` | `INTEGER` | `0/1` calendar indicators (US federal holidays). |
| `is_clinic_open` | `INTEGER` | `1` if clinics operated (or are scheduled open on future non-holiday weekdays). |
| `is_history` | `INTEGER` | `1` if `full_date <= '2026-11-30'` (extract snapshot), `0` for forward horizon. |

### 3.2 `dim_clinics`
- **Grain:** 1 row per medical clinic location — **4 rows**.
- **Primary Key:** `clinic_key` (natural key: `clinic_id` `C01..C04`).

| Column | Type | Description |
|---|---|---|
| `clinic_key` | `INTEGER PK` | Surrogate warehouse key (`1..4`). |
| `clinic_id` | `TEXT UNIQUE` | Source clinic identifier (`C01`–`C04`). |
| `clinic_name`, `city` | `TEXT` | Standardized clinic name and Austin-metro city. |
| `operating_hours_per_day` | `INTEGER` | Daily operating hours (`8`–`10` hrs/day). |
| `exam_rooms`, `doctor_count` | `INTEGER` | Physical exam room count and rostered physician count. |

### 3.3 `dim_doctors`
- **Grain:** 1 row per physician (SCD Type 1) — **26 rows** across 6 specialties.
- **Primary Key:** `doctor_key` (natural key: `doctor_id` `D001..D026`).

| Column | Type | Description |
|---|---|---|
| `doctor_key` | `INTEGER PK` | Surrogate doctor key (`1..26`). |
| `doctor_id`, `doctor_name` | `TEXT` | Source provider ID and standardized display name. |
| `specialty` | `TEXT` | `General Practice`, `Pediatrics`, `Dermatology`, `Obstetrics & Gynecology`, `Orthopedics`, or `Cardiology`. |
| `clinic_key` | `INTEGER FK` | Assigned clinic (`dim_clinics.clinic_key`). |
| `hourly_cost`, `consult_fee` | `NUMERIC(10,2)` | Provider fully-loaded hourly cost and standard consultation fee (USD). |
| `daily_slot_capacity` | `INTEGER` | Maximum standard appointment slots per worked day (`8`–`14`). |
| `working_days`, `working_days_per_week` | `TEXT`, `INTEGER` | Pipe-delimited rostered weekdays (`Mon|Wed|Thu`) and weekly day count (`2`–`4`). |
| `avg_slot_minutes`, `cost_per_slot` | `INTEGER`, `NUMERIC(10,2)` | Standard slot duration in minutes and provider labor cost per slot. |

### 3.4 `dim_patients`
- **Grain:** 1 row per unique, de-identified patient — **16,000 rows** (80 duplicate raw exports removed).
- **Primary Key:** `patient_key` (de-identified token: `patient_hash`).

| Column | Type | Description |
|---|---|---|
| `patient_key` | `INTEGER PK` | Warehouse surrogate key (`1..16000`). |
| `patient_hash` | `TEXT UNIQUE` | Salted SHA-256 pseudonym (16 hex chars); safe for BI tables. |
| `gender` | `TEXT` | Standardized `F`, `M`, or `Unknown`. |
| `age_at_snapshot`, `age_group` | `INTEGER`, `TEXT` | Age as of `2026-11-30` and band (`0-17`, `18-34`, `35-49`, `50-64`, `65+`). |
| `insurance_type` | `TEXT` | `Commercial`, `Medicare`, `Medicaid`, or `Self-Pay`. |
| `registration_date` | `TEXT` | ISO-8601 practice registration date (`YYYY-MM-DD`). |
| `distance_km`, `distance_band` | `REAL`, `TEXT` | Clinic travel distance in km and band (`<5 km`, `5-10 km`, `10-20 km`, `20-40 km`, `40+ km`). |
| `is_distance_imputed` | `INTEGER` | `1` when missing raw distance was imputed via home-clinic median (1,284 rows). |
| `sms_opt_in` | `INTEGER` | `1` if patient consented to SMS/WhatsApp reminders, else `0`. |
| `home_clinic_key` | `INTEGER FK` | Patient's modal visited clinic (`NULL` if patient had zero valid appointments). |

### 3.5 `fact_appointments`
- **Grain:** 1 row per unique, validated appointment — **54,235 rows** (53,014 historical + 1,221 upcoming `Scheduled`; 1,361 duplicates removed, 217 post-appointment booking anomalies quarantined).
- **Primary Key:** `appointment_key` (natural key: `appointment_id`).

| Column | Type | Description |
|---|---|---|
| `appointment_key` | `INTEGER PK` | Surrogate appointment key. |
| `appointment_id` | `TEXT UNIQUE` | Natural identifier (`APT0000001`..). |
| `patient_key`, `doctor_key`, `clinic_key` | `INTEGER FK` | Foreign keys to `dim_patients`, `dim_doctors`, and `dim_clinics`. |
| `appointment_date_key`, `booking_date_key` | `INTEGER FK` | Role-playing foreign keys to `dim_date.date_key`. |
| `booking_timestamp`, `appointment_datetime` | `TEXT` | ISO-8601 timestamps (`YYYY-MM-DD HH:MM:SS`); validated `booking_timestamp <= appointment_datetime`. |
| `slot_start_time`, `slot_hour` | `TEXT`, `INTEGER` | 24-hour slot start (`HH:MM`) and integer hour (`8..17`). |
| `appointment_type` | `TEXT` | `New Consultation`, `Follow-Up`, `Routine Check-Up`, `Procedure`, `Urgent Care`. |
| `booking_channel`, `is_channel_missing` | `TEXT`, `INTEGER` | `Phone`, `Online Portal`, `Mobile App`, `Referral`, `Walk-In`, or `Unknown` (`is_channel_missing = 1`). |
| `sms_reminder_sent`, `sms_reminder_status`, `is_sms_rule_imputed` | `INTEGER`, `TEXT`, `INTEGER` | `1/0/NULL`, label (`Sent`, `Not Sent`, `Unknown`), and audit flag for deterministic opt-out/same-day imputation. |
| `booking_lead_days`, `lead_time_bucket`, `lead_time_bucket_order` | `INTEGER`, `TEXT`, `INTEGER` | Calendar days between booking date and appointment date; buckets `Same-Day` (1), `1-3d` (2), `4-7d` (3), `8-14d` (4), `15+d` (5). |
| `day_of_week`, `day_of_week_num`, `time_of_day_bucket` | `TEXT`, `INTEGER`, `TEXT` | Weekday name, index (`0=Mon`), and slot block (`Morning (8-12)`, `Afternoon (12-16)`, `Late Afternoon (16+)`). |
| `patient_age_at_appt`, `age_group_at_appt`, `is_new_patient` | `INTEGER`, `TEXT`, `INTEGER` | Point-in-time patient age, age band, and new-patient flag (first visit within 120d of registration). |
| `status` | `TEXT` | `Completed`, `No-Show`, `Cancelled_Same_Day`, `Cancelled_Advance`, or `Scheduled`. |
| `is_completed`, `is_no_show`, `is_cancelled_same_day`, `is_cancelled_advance`, `is_scheduled` | `INTEGER` | Mutually exclusive `0/1` outcome indicators (post-event targets; never used as predictive inputs). |
| `consult_fee`, `lost_revenue` | `NUMERIC(10,2)` | Expected doctor consult fee and unfilled slot revenue loss (`consult_fee` on `No-Show` / `Cancelled_Same_Day`, else `0.00`). |
| `billing_flag` | `TEXT` | Reconciliation status vs. `fact_billing`: `Billed`, `Unbilled`, `Billing Error (Quarantined)`, `No-Show Fee Billed`, `No-Show Fee Not Billed`, `Not Billable`, `Not Yet Billable`. |

### 3.6 `fact_billing`
- **Grain:** 1 row per validated bill (1:1 with billed appointments) — **41,742 rows** (126 duplicates removed; 402 rows quarantined for `<= 0` amounts, orphan appointment IDs, or quarantined parent visits).
- **Primary Key:** `bill_key` (natural key: `bill_id`).

| Column | Type | Description |
|---|---|---|
| `bill_key`, `bill_id` | `INTEGER PK`, `TEXT` | Surrogate and natural bill identifiers (`B0000001`..). |
| `appointment_key` | `INTEGER FK UNIQUE` | Parent appointment (`fact_appointments.appointment_key`). |
| `patient_key`, `doctor_key`, `clinic_key`, `service_date_key` | `INTEGER FK` | Denormalized star-schema foreign keys for direct dimensional slicing. |
| `bill_type` | `TEXT` | `Visit` (completed clinical encounter) or `No-Show Fee` (`\$50.00` administrative fee). |
| `billed_amount`, `insurance_covered`, `patient_copay` | `NUMERIC(10,2)` | Validated positive gross charge, payer-covered amount, and patient responsibility. |
| `insurance_denied_amount` | `NUMERIC(10,2)` | Unreimbursed payer denial gap (`MAX(billed - covered - copay, 0)`). |
| `payment_status` | `TEXT` | `Paid`, `Pending`, `Partially Paid`, `Denied`, or `Written Off`. |
| `written_off_amount`, `is_pending` | `NUMERIC(10,2)`, `INTEGER` | Bad-debt write-off amount and open A/R flag. |

### 3.7 `fact_provider_capacity`
- **Grain:** 1 row per doctor × rostered weekday across `2025-06-01`..`2026-12-31` — **5,632 rows**.
- **Primary Key:** Composite `(doctor_key, date_key)`.
- **Purpose:** Periodic-snapshot capacity denominator ensuring provider utilization accounts accurately for holidays, leave/vacation blocks (`day_status = 'Absent/Leave'`), and varying weekly schedules.

---

## 4. BI Export Catalog (`data/exports/`) & Dashboard Field Mapping

| Export File | Grain & Row Count | Target Dashboard Page & Visuals |
|---|---|---|
| `bi_executive_monthly_kpis.csv` | `year_month` (18 rows) | **Page 1:** Top KPI Cards (MoM delta via `mom_*`), Monthly Revenue Leakage Waterfall/Trend (`slot_revenue_leakage`, `unbilled_visit_leakage`, `net_revenue_leakage`), 3M Rolling No-Show line. |
| `bi_clinic_specialty_monthly.csv` | `year_month × clinic_id × specialty` (378 rows) | **Page 1:** Clinic Utilization vs. No-Show Rate quadrant scatter/combo bar, Specialty Utilization & Leakage horizontal bar, Global Clinic/Specialty/Month slicers. |
| `bi_doctor_scorecard.csv` | `doctor_id` (26 rows) | **Page 1 / Tooltip Drill:** Within-specialty provider utilization benchmark and gross leakage ranking. |
| `bi_leadtime_sms_channel_cube.csv` | `clinic × specialty × lead_time_bucket × sms_reminder_status × channel × insurance` (3,358 rows) | **Page 2:** Lead-Time × SMS Reminder No-Show Heatmap (weighted rate = `SUM(no_show_visits) / SUM(scheduled_appointments)`). |
| `bi_day_time_slot_heatmap.csv` | `clinic × specialty × day_of_week × slot_hour` (504 rows) | **Page 2:** Day-of-Week × Hour-of-Day Slot Vulnerability Heatmap highlighting Monday AM and Friday PM hotspots. |
| `bi_upcoming_appointments_risk_worklist.csv` | `appointment_id` (1,221 upcoming `Scheduled` rows, de-identified via `patient_hash`) | **Page 2:** High-Risk Patient/Appointment Intervention Action Table sorted by `expected_revenue_at_risk DESC` with `recommended_action` and `overbook_buffer_eligible`. |
| `bi_roi_scenarios.csv` | `scenario` (3 rows: 20% / 25% / 30%) | **Page 2:** What-If Business Impact KPI Callout Banner (Monthly & Annual Net Recovered Revenue). |
| `bi_statistical_tests.csv` | `hypothesis_test` (8 rows) | **Page 2 / Info Tooltip:** Chi-Square $p$-values and Cramér's $V$ effect sizes backing root-cause visuals. |

> **Important Tableau / Power BI Aggregation Rule:** Never average pre-computed percentage columns across filtered slices. Always define dynamic weighted ratios in BI:
> - **DAX / Tableau No-Show Rate %:** `SUM([no_show_visits]) / SUM([scheduled_appointments])`
> - **DAX / Tableau Provider Utilization %:** `SUM([completed_visits]) / SUM([available_slot_capacity])`
