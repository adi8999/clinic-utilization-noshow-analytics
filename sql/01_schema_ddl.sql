-- =============================================================================
-- 01_schema_ddl.sql
-- Clinic Utilization, No-Show & Revenue Leakage Analytics - Star Schema DDL
-- -----------------------------------------------------------------------------
-- Target  : SQLite 3.35+ (primary). Portable to PostgreSQL by removing the
--           PRAGMA line (all types used are ANSI / Postgres compatible).
-- Executed: automatically by scripts/02_etl_clean_and_load.py on every run
--           (drop + recreate => fully repeatable, idempotent loads).
--
-- Model overview
--   Dimensions : dim_date, dim_clinics, dim_doctors, dim_patients
--   Facts      : fact_appointments      (grain: 1 row per unique appointment)
--                fact_billing           (grain: 1 row per valid bill)
--                fact_provider_capacity (grain: 1 row per doctor per rostered
--                                        weekday; periodic-snapshot fact that
--                                        supplies the utilisation denominator)
--
-- Conventions
--   *_key        integer surrogate keys (date_key = YYYYMMDD smart key)
--   *_id         natural/business keys from source systems
--   is_*         0/1 integer flags (SQLite has no native BOOLEAN)
--   money        NUMERIC(10,2), USD
--   dates        ISO-8601 TEXT ('YYYY-MM-DD', 'YYYY-MM-DD HH:MM:SS')
-- =============================================================================

PRAGMA foreign_keys = ON;

DROP TABLE IF EXISTS fact_billing;
DROP TABLE IF EXISTS fact_provider_capacity;
DROP TABLE IF EXISTS fact_appointments;
DROP TABLE IF EXISTS dim_patients;
DROP TABLE IF EXISTS dim_doctors;
DROP TABLE IF EXISTS dim_clinics;
DROP TABLE IF EXISTS dim_date;

-- -----------------------------------------------------------------------------
-- dim_date : calendar spine covering earliest booking -> latest appointment
-- -----------------------------------------------------------------------------
CREATE TABLE dim_date (
    date_key            INTEGER     PRIMARY KEY,          -- YYYYMMDD
    full_date           TEXT        NOT NULL UNIQUE,
    year                INTEGER     NOT NULL,
    quarter             INTEGER     NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month               INTEGER     NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name          TEXT        NOT NULL,
    year_month          TEXT        NOT NULL,             -- 'YYYY-MM'
    month_start_date    TEXT        NOT NULL,
    week_of_year        INTEGER     NOT NULL,             -- ISO week
    day_of_month        INTEGER     NOT NULL,
    day_of_week_num     INTEGER     NOT NULL CHECK (day_of_week_num BETWEEN 0 AND 6), -- 0 = Mon
    day_name            TEXT        NOT NULL,
    is_weekend          INTEGER     NOT NULL CHECK (is_weekend IN (0, 1)),
    is_federal_holiday  INTEGER     NOT NULL CHECK (is_federal_holiday IN (0, 1)),
    is_clinic_open      INTEGER     NOT NULL CHECK (is_clinic_open IN (0, 1)),  -- any clinic saw patients
    is_history          INTEGER     NOT NULL CHECK (is_history IN (0, 1))       -- <= extract snapshot
);

-- -----------------------------------------------------------------------------
-- dim_clinics
-- -----------------------------------------------------------------------------
CREATE TABLE dim_clinics (
    clinic_key              INTEGER PRIMARY KEY,
    clinic_id               TEXT    NOT NULL UNIQUE,
    clinic_name             TEXT    NOT NULL,
    city                    TEXT    NOT NULL,
    operating_hours_per_day INTEGER NOT NULL CHECK (operating_hours_per_day > 0),
    exam_rooms              INTEGER NOT NULL CHECK (exam_rooms > 0),
    doctor_count            INTEGER NOT NULL
);

-- -----------------------------------------------------------------------------
-- dim_doctors (SCD Type 1 - current attributes only)
-- -----------------------------------------------------------------------------
CREATE TABLE dim_doctors (
    doctor_key              INTEGER       PRIMARY KEY,
    doctor_id               TEXT          NOT NULL UNIQUE,
    doctor_name             TEXT          NOT NULL,
    specialty               TEXT          NOT NULL,
    clinic_key              INTEGER       NOT NULL REFERENCES dim_clinics (clinic_key),
    hourly_cost             NUMERIC(10,2) NOT NULL CHECK (hourly_cost > 0),
    consult_fee             NUMERIC(10,2) NOT NULL CHECK (consult_fee > 0),
    daily_slot_capacity     INTEGER       NOT NULL CHECK (daily_slot_capacity > 0),
    working_days            TEXT          NOT NULL,       -- e.g. 'Mon|Wed|Thu'
    working_days_per_week   INTEGER       NOT NULL CHECK (working_days_per_week BETWEEN 1 AND 5),
    avg_slot_minutes        INTEGER       NOT NULL,       -- clinic hours / capacity
    cost_per_slot           NUMERIC(10,2) NOT NULL        -- hourly_cost * slot hours
);

-- -----------------------------------------------------------------------------
-- dim_patients (de-identified: salted hash, no DOB, no raw patient_id)
-- -----------------------------------------------------------------------------
CREATE TABLE dim_patients (
    patient_key         INTEGER PRIMARY KEY,
    patient_hash        TEXT    NOT NULL UNIQUE,          -- SHA-256(salt || patient_id)[:16]
    gender              TEXT    NOT NULL CHECK (gender IN ('F', 'M', 'Unknown')),
    age_at_snapshot     INTEGER NOT NULL,
    age_group           TEXT    NOT NULL,
    insurance_type      TEXT    NOT NULL CHECK (insurance_type IN ('Commercial', 'Medicare', 'Medicaid', 'Self-Pay')),
    registration_date   TEXT    NOT NULL,
    distance_km         REAL    NOT NULL,
    distance_band       TEXT    NOT NULL,
    is_distance_imputed INTEGER NOT NULL CHECK (is_distance_imputed IN (0, 1)),
    sms_opt_in          INTEGER NOT NULL CHECK (sms_opt_in IN (0, 1)),
    home_clinic_key     INTEGER REFERENCES dim_clinics (clinic_key)  -- most-visited clinic
);

-- -----------------------------------------------------------------------------
-- fact_appointments : grain = one unique, validated appointment
-- Only attributes knowable BEFORE the visit are features; outcome columns are
-- status / is_* outcome flags / lost_revenue / billing_flag.
-- -----------------------------------------------------------------------------
CREATE TABLE fact_appointments (
    appointment_key         INTEGER       PRIMARY KEY,
    appointment_id          TEXT          NOT NULL UNIQUE,
    patient_key             INTEGER       NOT NULL REFERENCES dim_patients (patient_key),
    doctor_key              INTEGER       NOT NULL REFERENCES dim_doctors (doctor_key),
    clinic_key              INTEGER       NOT NULL REFERENCES dim_clinics (clinic_key),
    appointment_date_key    INTEGER       NOT NULL REFERENCES dim_date (date_key),
    booking_date_key        INTEGER       NOT NULL REFERENCES dim_date (date_key),
    booking_timestamp       TEXT          NOT NULL,
    appointment_datetime    TEXT          NOT NULL,
    slot_start_time         TEXT          NOT NULL,       -- 'HH:MM' 24h
    appointment_type        TEXT          NOT NULL,
    booking_channel         TEXT          NOT NULL,       -- 'Unknown' when missing at source
    is_channel_missing      INTEGER       NOT NULL CHECK (is_channel_missing IN (0, 1)),
    sms_reminder_sent       INTEGER       CHECK (sms_reminder_sent IN (0, 1)),  -- NULL = unknown
    sms_reminder_status     TEXT          NOT NULL CHECK (sms_reminder_status IN ('Sent', 'Not Sent', 'Unknown')),
    is_sms_rule_imputed     INTEGER       NOT NULL CHECK (is_sms_rule_imputed IN (0, 1)),
    booking_lead_days       INTEGER       NOT NULL CHECK (booking_lead_days >= 0),
    lead_time_bucket        TEXT          NOT NULL,
    lead_time_bucket_order  INTEGER       NOT NULL,
    day_of_week             TEXT          NOT NULL,
    day_of_week_num         INTEGER       NOT NULL,
    slot_hour               INTEGER       NOT NULL,
    time_of_day_bucket      TEXT          NOT NULL,
    patient_age_at_appt     INTEGER       NOT NULL,
    age_group_at_appt       TEXT          NOT NULL,
    is_new_patient          INTEGER       NOT NULL CHECK (is_new_patient IN (0, 1)),
    status                  TEXT          NOT NULL CHECK (status IN ('Completed', 'No-Show', 'Cancelled_Same_Day', 'Cancelled_Advance', 'Scheduled')),
    is_completed            INTEGER       NOT NULL CHECK (is_completed IN (0, 1)),
    is_no_show              INTEGER       NOT NULL CHECK (is_no_show IN (0, 1)),
    is_cancelled_same_day   INTEGER       NOT NULL CHECK (is_cancelled_same_day IN (0, 1)),
    is_cancelled_advance    INTEGER       NOT NULL CHECK (is_cancelled_advance IN (0, 1)),
    is_scheduled            INTEGER       NOT NULL CHECK (is_scheduled IN (0, 1)),
    consult_fee             NUMERIC(10,2) NOT NULL,       -- expected slot revenue
    lost_revenue            NUMERIC(10,2) NOT NULL CHECK (lost_revenue >= 0),
    billing_flag            TEXT          NOT NULL
);

-- -----------------------------------------------------------------------------
-- fact_billing : grain = one valid bill (visit bill or no-show fee)
-- -----------------------------------------------------------------------------
CREATE TABLE fact_billing (
    bill_key                INTEGER       PRIMARY KEY,
    bill_id                 TEXT          NOT NULL UNIQUE,
    appointment_key         INTEGER       NOT NULL UNIQUE REFERENCES fact_appointments (appointment_key),
    patient_key             INTEGER       NOT NULL REFERENCES dim_patients (patient_key),
    doctor_key              INTEGER       NOT NULL REFERENCES dim_doctors (doctor_key),
    clinic_key              INTEGER       NOT NULL REFERENCES dim_clinics (clinic_key),
    service_date_key        INTEGER       NOT NULL REFERENCES dim_date (date_key),
    bill_type               TEXT          NOT NULL CHECK (bill_type IN ('Visit', 'No-Show Fee')),
    billed_amount           NUMERIC(10,2) NOT NULL CHECK (billed_amount > 0),
    insurance_covered       NUMERIC(10,2) NOT NULL CHECK (insurance_covered >= 0),
    patient_copay           NUMERIC(10,2) NOT NULL CHECK (patient_copay >= 0),
    insurance_denied_amount NUMERIC(10,2) NOT NULL CHECK (insurance_denied_amount >= 0),
    payment_status          TEXT          NOT NULL CHECK (payment_status IN ('Paid', 'Pending', 'Partially Paid', 'Denied', 'Written Off')),
    written_off_amount      NUMERIC(10,2) NOT NULL CHECK (written_off_amount >= 0),
    is_pending              INTEGER       NOT NULL CHECK (is_pending IN (0, 1))
);

-- -----------------------------------------------------------------------------
-- fact_provider_capacity : grain = doctor x rostered weekday
--   day_status: Worked | Absent/Leave | Clinic Closed | Future
--   available_slots = daily_slot_capacity on Worked (history) / Future days
-- -----------------------------------------------------------------------------
CREATE TABLE fact_provider_capacity (
    doctor_key          INTEGER NOT NULL REFERENCES dim_doctors (doctor_key),
    date_key            INTEGER NOT NULL REFERENCES dim_date (date_key),
    clinic_key          INTEGER NOT NULL REFERENCES dim_clinics (clinic_key),
    day_status          TEXT    NOT NULL CHECK (day_status IN ('Worked', 'Absent/Leave', 'Clinic Closed', 'Future')),
    available_slots     INTEGER NOT NULL CHECK (available_slots >= 0),
    available_hours     REAL    NOT NULL CHECK (available_hours >= 0),
    PRIMARY KEY (doctor_key, date_key)
);

-- -----------------------------------------------------------------------------
-- Indexes: FK join paths + the most common analytical filters
-- -----------------------------------------------------------------------------
CREATE INDEX ix_fa_appt_date     ON fact_appointments (appointment_date_key);
CREATE INDEX ix_fa_patient_dt    ON fact_appointments (patient_key, appointment_datetime);  -- prior-history windows
CREATE INDEX ix_fa_doctor_date   ON fact_appointments (doctor_key, appointment_date_key);
CREATE INDEX ix_fa_clinic_date   ON fact_appointments (clinic_key, appointment_date_key);
CREATE INDEX ix_fa_status        ON fact_appointments (status);
CREATE INDEX ix_fa_lead_sms_chan ON fact_appointments (lead_time_bucket, sms_reminder_status, booking_channel);
CREATE INDEX ix_fb_service_date  ON fact_billing (service_date_key);
CREATE INDEX ix_fb_clinic        ON fact_billing (clinic_key);
CREATE INDEX ix_fb_status        ON fact_billing (payment_status);
CREATE INDEX ix_fpc_date         ON fact_provider_capacity (date_key);
CREATE INDEX ix_fpc_clinic_date  ON fact_provider_capacity (clinic_key, date_key);
CREATE INDEX ix_dd_year_month    ON dim_date (year_month);
CREATE INDEX ix_doc_clinic       ON dim_doctors (clinic_key);
