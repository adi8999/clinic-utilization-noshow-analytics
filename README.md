# Clinic Utilization, Patient No-Show & Revenue Leakage Analytics

**Live Interactive BI Data App:** [https://adi8999.github.io/clinic-utilization-noshow-analytics/dashboard.html](https://adi8999.github.io/clinic-utilization-noshow-analytics/dashboard.html) *(source: [`dashboard.html`](dashboard.html))*  
**Live Tableau Public 2-Page Workbook:** [https://public.tableau.com/app/profile/aditya.shukla2781/viz/ClinicUtilizationNo-ShowRevenueLeakageAnalytics/ExecutiveOverview](https://public.tableau.com/app/profile/aditya.shukla2781/viz/ClinicUtilizationNo-ShowRevenueLeakageAnalytics/ExecutiveOverview)*

End-to-end Healthcare Operations & Revenue-Cycle Analytics platform simulating an Austin-metro multi-specialty medical group (**4 clinics, 26 physicians, 6 specialties, 54,235 validated appointments** across an 18-month historical window plus a 31-day forward-booked schedule).

Built as a production-grade analytics engineering & decision-science portfolio repository: **messy multi-table source extracts → automated Python ETL & data-quality quarantine → relational SQLite/PostgreSQL Star Schema → ANSI SQL window-function semantic layer → statistical validation, leakage-free no-show risk scoring & Tableau/Power BI exports**.

---

## 1. Business Problem & Operational Context

Outpatient medical groups lose 15%–25% of scheduled clinical capacity to patient no-shows and late same-day cancellations while simultaneously leaking revenue through unbilled clinical encounters. Across this 4-clinic network (`2025-06-01` to `2026-11-30`, $n = 53,014$ historical scheduled visits):

- **17.19% headline no-show rate** (9,111 missed visits; **18.21%** of the active day-of-service roster excluding advance cancellations) and **3.28% same-day cancellation rate** (1,739 visits).
- **65.68% provider slot utilization** (39,178 completed visits out of 59,648 available rostered slots on worked doctor-days).
- **\$2,025,685 in 18-month net revenue leakage (\$112,538 / month)**:
  - **\$1,944,770** in perished slot value (`No-Show` + `Cancelled_Same_Day` consultation fees)
  - **+\$120,015** in revenue-cycle leakage across **671 completed visits** (477 never billed + 194 quarantined for invalid `<= \$0` billed amounts)
  - **-\$39,100** offset from collected \$50 administrative no-show fees.

Leadership needs to answer three operational questions:
1. **Where** is capacity and revenue leaking across clinics, specialties, providers, weekdays, and booking channels?
2. **Which** upcoming appointments on next month's schedule carry the highest expected dollar risk *before* the day of service (without target leakage)?
3. **How much** net monthly revenue and utilization can be recovered via targeted two-way WhatsApp/SMS outreach, live coordinator calls, and a capped session overbooking buffer?

---

## 2. End-to-End Architecture & Star Schema

### Pipeline Architecture

```mermaid
flowchart LR
    A["Phase 1: Raw Extract Simulator<br/>01_generate_raw_data.py<br/>5 messy CSVs (data/raw/)"] --> B["Phase 2: Automated ETL & DQ Audit<br/>02_etl_clean_and_load.py<br/>Dedupe + Quarantine + SHA-256 De-ID"]
    B --> C["Relational Star Schema<br/>01_schema_ddl.sql<br/>SQLite (clinic_ops.db)"]
    B --> Q["Quarantine & Audit Logs<br/>quarantine_records.csv (619 rows)<br/>dq_audit_report.md / .json"]
    C --> D["Phase 3: SQL Semantic Layer<br/>02_kpi_views.sql<br/>03_deep_dive_queries.sql"]
    D --> E["Phase 4: Stats, Risk Model & ROI<br/>03_stats_and_risk_model.py<br/>Chi-Square + Mann-Whitney + LogReg"]
    E --> F["Phase 5: BI Semantic Exports<br/>8 PII-Free CSVs (data/exports/)<br/>Tableau Public / Power BI"]
```

### Warehouse Star Schema (`sql/01_schema_ddl.sql`)

To eliminate multi-fact fan-out (chasm traps), appointment outcomes (`fact_appointments`), validated bills (`fact_billing`), and rostered provider slot availability (`fact_provider_capacity`) are modeled at their natural grains and pre-aggregated to shared conformed dimensions in CTEs before joining.

```mermaid
erDiagram
    dim_date ||--o{ fact_appointments : "appointment_date_key / booking_date_key"
    dim_clinics ||--o{ fact_appointments : "clinic_key"
    dim_doctors ||--o{ fact_appointments : "doctor_key"
    dim_patients ||--o{ fact_appointments : "patient_key"

    fact_appointments ||--o| fact_billing : "appointment_key (1:0..1)"
    dim_date ||--o{ fact_billing : "service_date_key"
    dim_clinics ||--o{ fact_billing : "clinic_key"
    dim_doctors ||--o{ fact_billing : "doctor_key"
    dim_patients ||--o{ fact_billing : "patient_key"

    dim_date ||--o{ fact_provider_capacity : "date_key"
    dim_doctors ||--o{ fact_provider_capacity : "doctor_key"
    dim_clinics ||--o{ fact_provider_capacity : "clinic_key"

    dim_clinics ||--o{ dim_doctors : "clinic_key"
    dim_clinics ||--o{ dim_patients : "home_clinic_key"

    dim_date {
        int date_key PK
        text full_date
        text year_month
        int day_of_week_num
        int is_federal_holiday
        int is_history
    }
    dim_clinics {
        int clinic_key PK
        text clinic_id
        text clinic_name
        text city
        int operating_hours_per_day
        int exam_rooms
    }
    dim_doctors {
        int doctor_key PK
        text doctor_id
        text specialty
        numeric hourly_cost
        numeric consult_fee
        int daily_slot_capacity
        text working_days
    }
    dim_patients {
        int patient_key PK
        text patient_hash
        text gender
        text age_group
        text insurance_type
        real distance_km
        int sms_opt_in
    }
    fact_appointments {
        int appointment_key PK
        text appointment_id
        int booking_lead_days
        text lead_time_bucket
        text sms_reminder_status
        text booking_channel
        text status
        int is_no_show
        int is_completed
        numeric lost_revenue
        text billing_flag
    }
    fact_billing {
        int bill_key PK
        text bill_id
        text bill_type
        numeric billed_amount
        numeric insurance_covered
        numeric patient_copay
        text payment_status
    }
    fact_provider_capacity {
        int doctor_key PK
        int date_key PK
        text day_status
        int available_slots
        real available_hours
    }
```

---

## 3. Key Quantified Findings

Every metric below is produced deterministically (`--seed 42`) by `scripts/01`–`03` and verified in `notebooks/eda_and_validation.ipynb`.

### 3.1 ETL Data-Quality Audit & Reconciliation (`data/processed/dq_audit_report.md`)
- **Deduplication:** Removed **1,361** duplicate appointment exports (968 exact + 393 recased/padded), **126** duplicate bills, and **80** duplicate patient records.
- **Quarantine (`quarantine_records.csv`, 619 rows):** Isolated **217** appointments where `booking_timestamp > appointment_datetime`, **194** completed-visit bills with `billed_amount <= 0`, **30** orphan bills referencing non-existent appointments, and **178** bills linked to quarantined parent visits (**9/9 exact reconciliation** with source manifest).
- **Standardization & Null Governance:** Unified 42,423 `DD/MM/YYYY` date strings, 2,707 12-hour slot times, 10,534 status variants, and 43,528 mixed boolean SMS flags; deterministically imputed 1,153 missing SMS flags (`sms_opt_in = 0` or `Same-Day`) while preserving 2,087 genuinely unknown cases as `'Unknown'`; stripped `dob` and hashed `patient_id` via salted SHA-256 (`patient_hash`).

### 3.2 Operational Root-Cause Signals (`sql/03_deep_dive_queries.sql` & `scipy.stats`)
- **Lead-Time Decay (Mann-Whitney $U = 2.18 \times 10^8$, $p < 10^{-16}$, Cramér's $V = 0.1535$):** No-show bookings have a median lead time of **10 days** (IQR 5–23d, mean 18.25d) vs. **7 days** (IQR 3–16d, mean 13.76d) for completed visits ($P(\text{Lead}_{\text{No-Show}} > \text{Lead}_{\text{Completed}}) = \mathbf{61.1\%}$). No-show rates climb from **3.91%** (`Same-Day`) to **14.41%** (`1-3d`), **18.58%** (`4-7d`), **19.50%** (`8-14d`), and **21.76%** (`15+d`).
- **SMS Reminder Gap ($\chi^2 = 269.51$, $p < 10^{-16}$ on eligible `lead >= 1d` visits):** Skipping an SMS reminder raises no-shows from **17.17% to 23.72% (+6.55 pp)**. Inside `15+d × Online Portal`, unreminded bookings hit **29.73%** vs. **21.80%** when reminded (**+7.93 pp**; \$89,460 lost in `Not Sent`).
- **Point-in-Time Repeat Offenders & Pareto Concentration (Zero Leakage):** Using strictly prior history (`1 PRECEDING`), subsequent no-show rates rise monotonically from **14.20%** (`0 Prior No-Shows, Clean Returning`) → **17.63%** (`1 Prior`) → **19.10%** (`2 Prior`) → **23.35%** (`3+ Prior Chronic`, jumping to **25.95%** when the immediately preceding visit was also a no-show). Across the patient panel, **15.50% of active patients** (2+ no-shows) drive **63.30% of all no-shows** and **57.70% of slot revenue leakage (\$1,122,225)**.
- **Weekday / Time-Block Hotspots:** **Friday Late Afternoon (16+)** (**23.76%** no-show; **27.57%** total unfilled slot loss) and **Friday Afternoon (12–16)** (**23.25%**) have the highest miss rates, while **Monday Morning (8–12)** (**21.62%** no-show) generates the single largest dollar leakage block (**\$254,665**, **13.09%** of network total). Mid-week **Wednesday** averages **14.88%–15.43%**.
- **Clinic & Specialty Confounding Resolved by Multivariable Regression:** In raw univariate tables, `Dermatology` (**21.40%** no-show, **57.82%** utilization) appears riskier than `General Practice` (**16.90%** no-show, **68.35%** utilization, #1 gross leakage at **\$596,250**). Multivariable Logistic Regression reveals Simpson's confounding: General Practice's raw rate is suppressed by walk-ins (`0.97%` no-show, $\text{OR} = 0.23\times$). Controlling for channel and lead time, **General Practice carries the highest intrinsic specialty odds ratio ($\text{OR} = 2.45\times$ vs. Cardiology)** ahead of Dermatology ($\text{OR} = 1.69\times$), while **SMS reminder delivery reduces no-show odds by 36.6% ($\text{OR} = 0.634\times$)**.

### 3.3 Out-of-Time No-Show Risk Model Performance (`scripts/03_stats_and_risk_model.py`)
Trained strictly on pre-appointment features from `2025-06-01`..`2026-07-31` ($n = 38,765$) and evaluated on the 4-month chronological holdout `2026-08-01`..`2026-11-30` ($n = 11,265$, active roster base rate = `17.79%`):
- **Out-of-Time ROC-AUC:** **0.7152** (Train: `0.7072` — zero overfitting) | **PR-AUC:** **0.3388** (**1.90×** baseline) | **Brier Score:** **0.1336**.
- **At Business-Optimized Cutoff $\tau^* = 0.22$ (`High Risk`):** Flags **32.05%** of active slots with **Precision = 31.30%** (**1.76× lift**), **Recall = 56.39%**, **Specificity = 73.22%**, **F2 = 0.486**.
- **Tier Calibration on Holdout:** `High Risk` predicted **31.41%** vs. actual **31.30%** (56.39% of all no-shows); `Medium Risk` (`0.15–0.22`) predicted **18.26%** vs. actual **17.61%** (23.85% of no-shows); `Low Risk` (`< 0.15`) predicted **8.35%** vs. actual **8.02%**.
- **Active December 2026 Worklist (`bi_upcoming_appointments_risk_worklist.csv`, $n = 1,221$):** Identifies **501 High-Risk** slots (\$33,009 expected revenue at risk; 349 eligible for session overbook buffering) and **318 Medium-Risk** slots (\$12,284 at risk).

---

## 4. Concrete Business Recommendations & Projected ROI

Simulating two coordinated scheduling interventions on the out-of-time holdout cohort (~1,145.5 targeted appointments/month capturing **64.7%** of all no-shows, plus ~169.2 qualifying provider sessions/month eligible for a capped 1-slot standby buffer, net of outreach costs and \$55 collision overtime penalties):

1. **Tiered Pre-Visit Confirmation & Auto-Waitlist Backfill (T-72h / T-48h):**
   - Eliminate the `Not Sent` gap for all `lead >= 1d` opted-in bookings; deploy two-way WhatsApp/SMS with 1-tap reschedule at T-48h for `High Risk` ($\ge 0.22$) and unreminded `Medium Risk` slots, escalating non-opted-in `High Risk` patients (`sms_opt_in = 0` or `2+` prior no-shows) to a live coordinator call (\$2.75/call).
2. **Controlled 1-Slot Session Overbooking Buffer on Peak High-Risk Blocks:**
   - Permit **at most 1 standby overbook slot per doctor-day**—restricted strictly to sessions with **$\ge 3$ remaining High-Risk appointments** (concentrated in Monday AM, Friday PM, Dermatology, OB/GYN, and high-volume GP clinics)—keeping provider overtime spill infrequent and explicitly budgeted.
3. **Same-Day EHR-to-Billing Charge-Capture Reconciliation:**
   - Automate end-of-day reconciliation using `fact_appointments.billing_flag` to catch unbilled completed encounters (477 visits) and non-positive charge errors (194 visits), closing **\$6,668/month (\$80,010/year)** in pure revenue-cycle leakage independent of patient attendance.

| No-Show Intervention Scenario | Recovered Visits / Mo | Gross Recovered / Mo | Outreach + Overtime Cost / Mo | **Net Recovered / Mo** | **Net Annualized ROI** | Projected Utilization | Net ROI Multiple |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Conservative (20% Reduction)** | 141.9 | \$24,504 | \$3,621 | **\$20,883 / mo** | **\$250,596 / yr** | **69.96%** (+4.28 pp) | **5.8×** |
| **Base Case (25% Reduction)** | 160.7 | \$27,768 | \$3,907 | **\$23,861 / mo** | **\$286,332 / yr** | **70.53%** (+4.85 pp) | **6.1×** |
| **Stretch (30% Reduction)** | 178.9 | \$30,926 | \$4,227 | **\$26,698 / mo** | **\$320,379 / yr** | **71.08%** (+5.40 pp) | **6.3×** |

*(Combining the Base-Case scheduling program **\$286.3K/yr** with automated charge-capture audit **\$80.0K/yr** yields **\$366.3K/yr** in total addressable net revenue recovery.)*

---

## 5. Two-Page BI Dashboard Blueprint (Tableau Public / Power BI)

All visuals bind directly to the 8 de-identified CSVs in `data/exports/` (field formulas and grain rules in [`docs/data_dictionary.md`](docs/data_dictionary.md)):

- **Page 1 — Executive Overview (`bi_executive_monthly_kpis.csv`, `bi_clinic_specialty_monthly.csv`, `bi_doctor_scorecard.csv`):**
  - *Top KPI Ribbon (5 Cards with MoM Delta):* Provider Utilization % (`65.68%`), Headline No-Show Rate % (`17.19%`), Same-Day Cancel Rate % (`3.28%`), Monthly Net Revenue Leakage (`\$112.5K/mo`), Unbilled Visit Leakage (`\$6.7K/mo`).
  - *Left Main:* Monthly Revenue Leakage Stacked Bar + 3M Rolling No-Show % Dual-Axis Line (highlighting Jul summer & Dec holiday slumps).
  - *Right Top:* Clinic Utilization % vs. No-Show Rate % Quadrant Scatter/Combo Bar (`C01`–`C04`, bubble size = `gross_revenue_leakage`).
  - *Right Bottom:* Specialty Utilization & Gross Leakage Horizontal Ranked Bar (`Dermatology` 57.8% util vs. `General Practice` \$596.3K gross leakage) with tooltip drill-through to individual doctors.
- **Page 2 — Operational Root-Cause & Action Plan (`bi_leadtime_sms_channel_cube.csv`, `bi_day_time_slot_heatmap.csv`, `bi_upcoming_appointments_risk_worklist.csv`, `bi_roi_scenarios.csv`):**
  - *Top Banner:* Interactive ROI Scenario Selector (`20% / 25% / 30%`) displaying Projected Monthly Net Recovery, Annual Recovery, and Utilization Lift.
  - *Left Middle:* Lead-Time Bucket × SMS Reminder Status Heatmap (slicers: Booking Channel, Insurance Type, Clinic, Specialty).
  - *Right Middle:* Day-of-Week × Slot-Hour Vulnerability Matrix calling out Monday 08:00–12:00 (\$254.7K loss) and Friday 12:00–17:00 (23.3%–23.8% no-show).
  - *Bottom Full-Width:* Operational Coordinator Worklist (`1,221` upcoming December `Scheduled` slots) filtered to `High Risk` / `Medium Risk`, ranked by `expected_revenue_at_risk DESC` with `patient_hash`, `prior_no_show_count`, `overbook_buffer_eligible`, and `recommended_action`.

---

## 6. Repository Structure & How to Reproduce Locally

```text
clinic-utilization-noshow-analytics/
├── data/
│   ├── raw/                        # Dirty multi-table CSVs + _generation_manifest.json
│   ├── processed/                  # Star-schema CSVs, clinic_ops.db, quarantine & audit reports
│   └── exports/                    # 8 PII-free BI tables for Tableau Public / Power BI
├── scripts/
│   ├── 01_generate_raw_data.py     # Seeded multi-table simulator with realistic DGP & messiness
│   ├── 02_etl_clean_and_load.py    # Repeatable cleaning, quarantine, SHA-256 de-ID & SQLite loader
│   └── 03_stats_and_risk_model.py  # Chi-Square, Mann-Whitney, chronological LogReg, ROI & BI exports
├── sql/
│   ├── 01_schema_ddl.sql           # Star Schema DDL (Facts + Dimensions + Indexes)
│   ├── 02_kpi_views.sql            # Executive KPIs, Utilization & Point-in-Time Patient History views
│   └── 03_deep_dive_queries.sql    # 8 CTE + Window-Function analytical queries
├── notebooks/
│   └── eda_and_validation.ipynb    # Executed audit, SQL reconciliation & calibration checks
├── docs/
│   └── data_dictionary.md          # Business definitions, exact formulas & table/column catalog
├── dashboard.html                  # Interactive 2-Page Executive & Operational BI Dashboard
├── requirements.txt
└── README.md
```

### Quickstart (macOS / Linux / Windows, Python 3.10+)

```bash
# 1. Create virtual environment & install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Set a custom patient hashing salt (optional; falls back to dev salt with warning)
export CLINIC_HASH_SALT="replace-with-secret-salt"

# 3. Run the full end-to-end pipeline (~22 seconds total)
python scripts/01_generate_raw_data.py
python scripts/02_etl_clean_and_load.py
python scripts/03_stats_and_risk_model.py

# 4. Run the deep-dive SQL analytical suite directly against SQLite
sqlite3 -header -column data/processed/clinic_ops.db < sql/03_deep_dive_queries.sql
```
