#!/usr/bin/env python3
"""
02_etl_clean_and_load.py
========================

Phase 2 - Automated ETL, data-quality audit and star-schema load.

Pipeline (fully repeatable - the SQLite DB is rebuilt on every run):

    EXTRACT    read raw CSVs as text (no silent type coercion)
    STANDARDISE trim / re-case / map categorical variants, parse mixed date
               and time formats, coerce numerics ('$1,234.00' -> 1234.0)
    DEDUPLICATE exact + normalised duplicates; conflicting duplicates are
               quarantined
    VALIDATE   referential integrity, logical anomalies, status/date
               consistency -> failing rows go to quarantine_records.csv
    IMPUTE     rule-based (never fabricate outcomes); every imputation flagged
    ENGINEER   lead time, buckets, day/time features, outcome flags,
               lost revenue, new-patient flag, billing reconciliation
    ANONYMISE  salted SHA-256 patient hash, DOB -> age / age_group
    LOAD       sql/01_schema_ddl.sql -> data/processed/clinic_ops.db
    AUDIT      data/processed/dq_audit_report.{json,md}; optional
               reconciliation against data/raw/_generation_manifest.json

Usage
-----
    python scripts/02_etl_clean_and_load.py [--snapshot-date 2026-11-30]

The hashing salt is read from the CLINIC_HASH_SALT environment variable
(a development default is used, with a warning, if it is not set).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd
from pandas.tseries.holiday import USFederalHolidayCalendar

# ---------------------------------------------------------------------------
# Paths & configuration
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
DDL_PATH = PROJECT_ROOT / "sql" / "01_schema_ddl.sql"
VIEWS_PATH = PROJECT_ROOT / "sql" / "02_kpi_views.sql"
DB_PATH = PROCESSED_DIR / "clinic_ops.db"

DEFAULT_SNAPSHOT = "2026-11-30"          # extract date of the source system
DEV_SALT = "dev-only-salt-change-me"
NEW_PATIENT_WINDOW_DAYS = 120            # registration -> first visit
MONEY_TOLERANCE = 0.02

CANONICAL = {
    "status": {
        "completed": "Completed", "complete": "Completed",
        "noshow": "No-Show",
        "cancelledsameday": "Cancelled_Same_Day",
        "cancelledadvance": "Cancelled_Advance",
        "scheduled": "Scheduled", "booked": "Scheduled",
    },
    "insurance": {"commercial": "Commercial", "medicare": "Medicare",
                  "medicaid": "Medicaid", "selfpay": "Self-Pay"},
    "channel": {"phone": "Phone", "onlineportal": "Online Portal",
                "mobileapp": "Mobile App", "referral": "Referral",
                "walkin": "Walk-In"},
    "payment": {"paid": "Paid", "pending": "Pending",
                "partiallypaid": "Partially Paid", "denied": "Denied",
                "writtenoff": "Written Off"},
    "gender": {"f": "F", "female": "F", "m": "M", "male": "M",
               "u": "Unknown", "unknown": "Unknown"},
    "specialty": {"generalpractice": "General Practice",
                  "pediatrics": "Pediatrics", "dermatology": "Dermatology",
                  "obstetricsgynecology": "Obstetrics & Gynecology",
                  "orthopedics": "Orthopedics", "cardiology": "Cardiology"},
    "appointment_type": {"newconsultation": "New Consultation",
                         "followup": "Follow-Up",
                         "routinecheckup": "Routine Check-Up",
                         "procedure": "Procedure", "urgentcare": "Urgent Care"},
}
BOOL_MAP = {"yes": 1, "y": 1, "1": 1, "true": 1, "t": 1,
            "no": 0, "n": 0, "0": 0, "false": 0, "f": 0}

LEAD_BUCKETS = [(0, 0, "Same-Day", 1), (1, 3, "1-3d", 2), (4, 7, "4-7d", 3),
                (8, 14, "8-14d", 4), (15, 10_000, "15+d", 5)]
AGE_BUCKETS = [(0, 17, "0-17"), (18, 34, "18-34"), (35, 49, "35-49"),
               (50, 64, "50-64"), (65, 200, "65+")]
DISTANCE_BUCKETS = [(0, 5, "<5 km"), (5, 10, "5-10 km"), (10, 20, "10-20 km"),
                    (20, 40, "20-40 km"), (40, 10_000, "40+ km")]
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday",
             "Saturday", "Sunday"]

log = logging.getLogger("etl")


# ---------------------------------------------------------------------------
# Audit container
# ---------------------------------------------------------------------------
@dataclass
class Audit:
    """Collects data-quality metrics and quarantined records."""

    tables: dict = field(default_factory=dict)
    fixes: dict = field(default_factory=dict)
    imputations: dict = field(default_factory=dict)
    quarantine_reasons: dict = field(default_factory=dict)
    integrity: dict = field(default_factory=dict)
    quarantine_frames: list = field(default_factory=list)

    def table(self, name: str, **metrics: int) -> None:
        self.tables.setdefault(name, {}).update({k: int(v) for k, v in metrics.items()})

    def fix(self, key: str, n: int) -> None:
        self.fixes[key] = self.fixes.get(key, 0) + int(n)

    def impute(self, key: str, n: int) -> None:
        self.imputations[key] = self.imputations.get(key, 0) + int(n)

    def quarantine(self, source: str, raw: pd.DataFrame, id_col: str,
                   reasons: pd.Series) -> None:
        """Store rows with a non-empty reason string; count each reason."""
        mask = reasons.str.len() > 0
        if not mask.any():
            return
        for reason_list in reasons[mask].str.split(";"):
            for r in reason_list:
                key = f"{source}:{r}"
                self.quarantine_reasons[key] = self.quarantine_reasons.get(key, 0) + 1
        q = raw.loc[mask]
        self.quarantine_frames.append(pd.DataFrame({
            "source_table": source,
            "record_id": q[id_col].astype(str).str.strip().to_numpy(),
            "reasons": reasons[mask].to_numpy(),
            "raw_record": q.apply(lambda r: json.dumps(r.dropna().to_dict()), axis=1).to_numpy(),
        }))


# ---------------------------------------------------------------------------
# Generic cleaning helpers
# ---------------------------------------------------------------------------
def clean_text(s: pd.Series) -> pd.Series:
    """Trim and collapse whitespace; empty strings become NA."""
    out = s.astype("string").str.strip().str.replace(r"\s+", " ", regex=True)
    return out.mask(out == "")


def canon_key(s: pd.Series) -> pd.Series:
    """Lower-case and strip non-alphanumerics: 'No_Show ' -> 'noshow', '1 ' -> '1'."""
    return s.astype("string").str.lower().str.replace(r"[^a-z0-9]", "", regex=True)


def map_canonical(s: pd.Series, mapping: dict) -> tuple[pd.Series, int]:
    """Map variants to canonical labels; return series + #raw values modified."""
    raw_str = s.astype("string")
    cleaned = clean_text(s)
    mapped = canon_key(cleaned).map(mapping).astype("string")
    changed = int((raw_str.notna() & mapped.notna() & (raw_str != mapped)).sum())
    return mapped, changed


def parse_mixed_dates(s: pd.Series, iso_fmt: str, slash_fmt: str) -> tuple[pd.Series, int]:
    """Parse ISO and DD/MM/YYYY strings explicitly (no ambiguous inference)."""
    s = clean_text(s)
    is_slash = s.str.contains("/", na=False)
    iso = pd.to_datetime(s.where(~is_slash), format=iso_fmt, errors="coerce")
    slash = pd.to_datetime(s.where(is_slash), format=slash_fmt, errors="coerce")
    return iso.fillna(slash), int(is_slash.sum())


def parse_slot_time(s: pd.Series) -> tuple[pd.Series, int]:
    """Normalise 'HH:MM' and 'HH:MM AM/PM' to 24h 'HH:MM'."""
    s = clean_text(s).str.upper()
    t24 = pd.to_datetime(s, format="%H:%M", errors="coerce")
    t12 = pd.to_datetime(s, format="%I:%M %p", errors="coerce")
    t = t24.fillna(t12)
    return t.dt.strftime("%H:%M").astype("string"), int((t24.isna() & t12.notna()).sum())


def parse_money(s: pd.Series) -> tuple[pd.Series, int]:
    """'$1,234.50' -> 1234.5; returns values + #text-formatted entries."""
    txt = clean_text(s)
    had_symbols = txt.str.contains(r"[$,]", na=False)
    num = pd.to_numeric(txt.str.replace(r"[$,]", "", regex=True), errors="coerce")
    return num.astype(float), int(had_symbols.sum())


def band(values: pd.Series, buckets: list[tuple]) -> pd.Series:
    """Assign inclusive-range labels (lo <= v <= hi, or lo <= v < hi for floats)."""
    out = pd.Series(pd.NA, index=values.index, dtype="string")
    for lo, hi, label, *_ in buckets:
        out[(values >= lo) & (values <= hi) & out.isna()] = label
    return out


def distance_band(km: pd.Series) -> pd.Series:
    out = pd.Series(pd.NA, index=km.index, dtype="string")
    for lo, hi, label in DISTANCE_BUCKETS:
        out[(km >= lo) & (km < hi)] = label
    return out


def years_between(start: pd.Series, end: pd.Series | pd.Timestamp) -> pd.Series:
    """Completed years between two dates (exact birthday logic)."""
    end = pd.Series(end, index=start.index) if isinstance(end, pd.Timestamp) else end
    years = end.dt.year - start.dt.year
    before_bday = (end.dt.month < start.dt.month) | \
        ((end.dt.month == start.dt.month) & (end.dt.day < start.dt.day))
    return (years - before_bday.astype(int)).astype(int)


def join_reasons(checks: dict[str, pd.Series], index: pd.Index) -> pd.Series:
    """Combine boolean check masks into ';'-separated reason strings."""
    reasons = pd.Series("", index=index, dtype=object)
    for name, mask in checks.items():
        mask = mask.fillna(False).astype(bool)
        reasons[mask] = reasons[mask] + np.where(reasons[mask] == "", "", ";") + name
    return reasons.astype(str)


def dedupe(raw: pd.DataFrame, norm: pd.DataFrame, key: str,
           audit: Audit, table: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Drop exact & normalised duplicates; quarantine conflicting ones."""
    exact = raw.duplicated(keep="first")
    norm_dup = norm.duplicated(keep="first")
    keep = ~norm_dup
    raw, norm = raw.loc[keep], norm.loc[keep]
    conflict = norm[key].duplicated(keep="first")
    audit.quarantine(table, raw, key,
                     join_reasons({"conflicting_duplicate_key": conflict}, raw.index))
    audit.table(table, exact_duplicates_removed=exact.sum(),
                normalised_duplicates_removed=(norm_dup & ~exact).sum(),
                conflicting_duplicates_quarantined=conflict.sum())
    return raw.loc[~conflict], norm.loc[~conflict]


# ---------------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------------
def extract() -> dict[str, pd.DataFrame]:
    """Read every raw CSV as text so no value is silently coerced."""
    names = ["clinics", "doctors", "patients", "appointments", "billing"]
    raw = {}
    for name in names:
        path = RAW_DIR / f"raw_{name}.csv"
        raw[name] = pd.read_csv(path, dtype=str, keep_default_na=True)
        log.info("Extracted %-14s %8s rows", name, f"{len(raw[name]):,}")
    return raw


# ---------------------------------------------------------------------------
# Transform - dimensions
# ---------------------------------------------------------------------------
def clean_clinics(raw: pd.DataFrame, audit: Audit) -> pd.DataFrame:
    c = pd.DataFrame({
        "clinic_id": clean_text(raw["clinic_id"]).str.upper(),
        "clinic_name": clean_text(raw["clinic_name"]),
        "city": clean_text(raw["city"]).str.title(),
        "operating_hours_per_day": pd.to_numeric(raw["operating_hours_per_day"]).astype(int),
        "exam_rooms": pd.to_numeric(raw["exam_rooms"]).astype(int),
    })
    audit.fix("clinics_text_trimmed_or_recased",
              ((raw["clinic_name"] != c["clinic_name"]) | (raw["city"] != c["city"])).sum())
    _, c = dedupe(raw, c, "clinic_id", audit, "clinics")
    audit.table("clinics", raw_rows=len(raw), final_rows=len(c))
    return c.reset_index(drop=True)


def clean_doctors(raw: pd.DataFrame, clinics: pd.DataFrame, audit: Audit) -> pd.DataFrame:
    specialty, n_spec = map_canonical(raw["specialty"], CANONICAL["specialty"])
    fee, n_fee_txt = parse_money(raw["consult_fee"])
    d = pd.DataFrame({
        "doctor_id": clean_text(raw["doctor_id"]).str.upper(),
        "doctor_name": clean_text(raw["doctor_name"]),
        "specialty": specialty,
        "clinic_id": clean_text(raw["clinic_id"]).str.upper(),
        "hourly_cost": parse_money(raw["hourly_cost"])[0],
        "consult_fee": fee,
        "daily_slot_capacity": pd.to_numeric(raw["daily_slot_capacity"], errors="coerce"),
        "working_days": clean_text(raw["working_days"]),
    })
    audit.fix("doctor_specialty_standardised", n_spec)
    audit.fix("doctor_name_whitespace_trimmed", (raw["doctor_name"] != d["doctor_name"]).sum())
    audit.fix("doctor_consult_fee_text_parsed", n_fee_txt)
    raw, d = dedupe(raw, d, "doctor_id", audit, "doctors")

    checks = {
        "unknown_specialty": d["specialty"].isna(),
        "unknown_clinic": ~d["clinic_id"].isin(clinics["clinic_id"]),
        "invalid_fee_or_cost": ~(d["consult_fee"] > 0) | ~(d["hourly_cost"] > 0),
        "invalid_capacity": ~(d["daily_slot_capacity"] > 0),
    }
    reasons = join_reasons(checks, d.index)
    audit.quarantine("doctors", raw, "doctor_id", reasons)
    d = d.loc[reasons == ""].copy()

    hours = d["clinic_id"].map(clinics.set_index("clinic_id")["operating_hours_per_day"])
    d["daily_slot_capacity"] = d["daily_slot_capacity"].astype(int)
    d["working_days_per_week"] = d["working_days"].str.split("|").str.len()
    d["avg_slot_minutes"] = (hours * 60 // d["daily_slot_capacity"] // 5 * 5).astype(int)
    d["cost_per_slot"] = (d["hourly_cost"] * d["avg_slot_minutes"] / 60).round(2)
    audit.table("doctors", raw_rows=len(raw), final_rows=len(d))
    return d.reset_index(drop=True)


def clean_patients(raw: pd.DataFrame, snapshot: pd.Timestamp,
                   audit: Audit) -> pd.DataFrame:
    n_raw = len(raw)
    dob, n_dob_slash = parse_mixed_dates(raw["dob"], "%Y-%m-%d", "%d/%m/%Y")
    reg, n_reg_slash = parse_mixed_dates(raw["registration_date"], "%Y-%m-%d", "%d/%m/%Y")
    insurance, n_ins = map_canonical(raw["insurance_type"], CANONICAL["insurance"])
    gender, n_gen = map_canonical(raw["gender"], CANONICAL["gender"])
    opt_in = canon_key(clean_text(raw["sms_opt_in"])).map(BOOL_MAP)
    p = pd.DataFrame({
        "patient_id": clean_text(raw["patient_id"]).str.upper(),
        "dob": dob, "gender": gender, "insurance_type": insurance,
        "registration_date": reg,
        "distance_km": pd.to_numeric(raw["distance_km"], errors="coerce"),
        "sms_opt_in": opt_in,
    })
    audit.fix("patient_dates_ddmmyyyy_parsed", n_dob_slash + n_reg_slash)
    audit.fix("patient_insurance_standardised", n_ins)
    audit.fix("patient_gender_standardised", n_gen)
    raw, p = dedupe(raw, p, "patient_id", audit, "patients")

    n_gender_unknown = int(p["gender"].isna().sum())
    p["gender"] = p["gender"].fillna("Unknown")
    audit.impute("patient_gender_missing_set_unknown", n_gender_unknown)

    checks = {
        "unparseable_dob": p["dob"].isna(),
        "unparseable_registration_date": p["registration_date"].isna(),
        "dob_in_future": p["dob"] > snapshot,
        "registration_before_dob": p["registration_date"] < p["dob"],
        "unknown_insurance_type": p["insurance_type"].isna(),
        "invalid_sms_opt_in": p["sms_opt_in"].isna(),
        "negative_distance": p["distance_km"] < 0,
    }
    reasons = join_reasons(checks, p.index)
    audit.quarantine("patients", raw, "patient_id", reasons)
    p = p.loc[reasons == ""].copy()
    p["sms_opt_in"] = p["sms_opt_in"].astype(int)
    audit.table("patients", raw_rows=n_raw, final_rows=len(p))
    return p.reset_index(drop=True)


# ---------------------------------------------------------------------------
# Transform - appointments
# ---------------------------------------------------------------------------
def clean_appointments(raw: pd.DataFrame, patients: pd.DataFrame,
                       doctors: pd.DataFrame, snapshot: pd.Timestamp,
                       audit: Audit) -> pd.DataFrame:
    n_raw = len(raw)
    appt_date, _ = parse_mixed_dates(raw["appointment_date"], "%Y-%m-%d", "%d/%m/%Y")
    book_ts, _ = parse_mixed_dates(raw["booking_timestamp"],
                                   "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M")
    slot_time, _ = parse_slot_time(raw["slot_start_time"])
    status, _ = map_canonical(raw["status"], CANONICAL["status"])
    channel, _ = map_canonical(raw["booking_channel"], CANONICAL["channel"])
    appt_type, _ = map_canonical(raw["appointment_type"], CANONICAL["appointment_type"])
    sms_raw = clean_text(raw["sms_reminder_sent"])
    sms = canon_key(sms_raw).map(BOOL_MAP)
    doctor_id = clean_text(raw["doctor_id"]).str.upper()

    a = pd.DataFrame({
        "appointment_id": clean_text(raw["appointment_id"]).str.upper(),
        "patient_id": clean_text(raw["patient_id"]).str.upper(),
        "doctor_id": doctor_id,
        "clinic_id": clean_text(raw["clinic_id"]).str.upper(),
        "booking_timestamp": book_ts, "appointment_date": appt_date,
        "slot_start_time": slot_time, "appointment_type": appt_type,
        "booking_channel": channel, "sms_reminder_sent": sms, "status": status,
    })

    raw, a = dedupe(raw, a, "appointment_id", audit, "appointments")

    # Count standardisation fixes on deduplicated records so duplicate rows
    # do not inflate fix metrics.
    dedup_sms_raw = sms_raw.loc[a.index]
    n_ad = int(clean_text(raw["appointment_date"]).str.contains("/", na=False).sum())
    n_bt = int(clean_text(raw["booking_timestamp"]).str.contains("/", na=False).sum())
    _, n_12h = parse_slot_time(raw["slot_start_time"])
    audit.fix("appointment_dates_ddmmyyyy_parsed", n_ad + n_bt)
    audit.fix("appointment_slot_time_12h_converted", n_12h)
    audit.fix("appointment_status_standardised",
              (raw["status"].astype("string") != a["status"]).fillna(False).sum())
    audit.fix("appointment_channel_standardised",
              (raw["booking_channel"].notna()
               & (raw["booking_channel"].astype("string") != a["booking_channel"])).sum())
    audit.fix("appointment_type_whitespace_trimmed",
              (raw["appointment_type"].astype("string") != a["appointment_type"]).fillna(False).sum())
    audit.fix("appointment_doctor_id_repaired",
              (raw["doctor_id"].astype("string") != a["doctor_id"]).fillna(False).sum())
    audit.fix("appointment_sms_flag_encodings_unified",
              (dedup_sms_raw.notna() & ~dedup_sms_raw.isin(["1", "0"])).sum())

    a["appointment_datetime"] = a["appointment_date"] + pd.to_timedelta(
        a["slot_start_time"].fillna("00:00").astype(str) + ":00")
    doc_clinic = a["doctor_id"].map(doctors.set_index("doctor_id")["clinic_id"])
    is_future = a["appointment_date"] > snapshot
    checks = {
        "unparseable_appointment_date": a["appointment_date"].isna(),
        "unparseable_booking_timestamp": a["booking_timestamp"].isna(),
        "unparseable_slot_time": a["slot_start_time"].isna(),
        "unknown_status": a["status"].isna(),
        "unknown_appointment_type": a["appointment_type"].isna(),
        "unknown_patient_id": ~a["patient_id"].isin(patients["patient_id"]),
        "unknown_doctor_id": doc_clinic.isna(),
        "clinic_doctor_mismatch": doc_clinic.notna() & (doc_clinic != a["clinic_id"]),
        "booking_after_appointment": a["booking_timestamp"] > a["appointment_datetime"],
        "status_date_inconsistent": (is_future & (a["status"] != "Scheduled"))
        | (~is_future & (a["status"] == "Scheduled")),
        "invalid_sms_flag_value": dedup_sms_raw.notna() & a["sms_reminder_sent"].isna(),
    }
    reasons = join_reasons(checks, a.index)
    audit.quarantine("appointments", raw, "appointment_id", reasons)
    a = a.loc[reasons == ""].copy()
    audit.table("appointments", raw_rows=n_raw, final_rows=len(a))
    return a.reset_index(drop=True)


def engineer_appointment_features(a: pd.DataFrame, patients: pd.DataFrame,
                                  doctors: pd.DataFrame, audit: Audit) -> pd.DataFrame:
    """Operational features; only pre-appointment information is used."""
    a = a.copy()
    pat = patients.set_index("patient_id")

    # Lead time & buckets
    a["booking_lead_days"] = (a["appointment_date"]
                              - a["booking_timestamp"].dt.normalize()).dt.days.astype(int)
    a["lead_time_bucket"] = band(a["booking_lead_days"], LEAD_BUCKETS)
    a["lead_time_bucket_order"] = a["lead_time_bucket"].map(
        {lbl: o for *_, lbl, o in LEAD_BUCKETS}).astype(int)

    # Day / time features
    a["day_of_week_num"] = a["appointment_datetime"].dt.dayofweek
    a["day_of_week"] = a["day_of_week_num"].map(dict(enumerate(DAY_NAMES)))
    a["slot_hour"] = a["appointment_datetime"].dt.hour
    a["time_of_day_bucket"] = np.select(
        [a["slot_hour"] < 12, a["slot_hour"] < 16],
        ["Morning (8-12)", "Afternoon (12-16)"], "Late Afternoon (16+)")

    # SMS reminder: deterministic rule-based imputation, otherwise Unknown.
    opt_in = a["patient_id"].map(pat["sms_opt_in"])
    missing = a["sms_reminder_sent"].isna()
    rule_zero = missing & ((opt_in == 0) | (a["booking_lead_days"] == 0))
    a.loc[rule_zero, "sms_reminder_sent"] = 0
    a["is_sms_rule_imputed"] = rule_zero.astype(int)
    a["sms_reminder_status"] = np.select(
        [a["sms_reminder_sent"] == 1, a["sms_reminder_sent"] == 0],
        ["Sent", "Not Sent"], "Unknown")
    audit.impute("sms_reminder_rule_imputed_not_sent", rule_zero.sum())
    audit.impute("sms_reminder_left_unknown", (missing & ~rule_zero).sum())

    # Booking channel: keep missingness explicit.
    a["is_channel_missing"] = a["booking_channel"].isna().astype(int)
    a["booking_channel"] = a["booking_channel"].fillna("Unknown")
    audit.impute("booking_channel_missing_set_unknown", a["is_channel_missing"].sum())

    # Patient age at appointment (from DOB, which is then dropped)
    a["patient_age_at_appt"] = years_between(a["patient_id"].map(pat["dob"]),
                                             a["appointment_date"])
    a["age_group_at_appt"] = band(a["patient_age_at_appt"], AGE_BUCKETS)

    # New patient: first appointment in the data AND recently registered.
    a = a.sort_values(["appointment_datetime", "appointment_id"]).reset_index(drop=True)
    first_seen = a.groupby("patient_id").cumcount() == 0
    days_since_reg = (a["appointment_date"]
                      - a["patient_id"].map(pat["registration_date"])).dt.days
    a["is_new_patient"] = (first_seen & days_since_reg.between(0, NEW_PATIENT_WINDOW_DAYS)).astype(int)

    # Outcome flags (targets - never used as features)
    for flag, value in [("is_completed", "Completed"), ("is_no_show", "No-Show"),
                        ("is_cancelled_same_day", "Cancelled_Same_Day"),
                        ("is_cancelled_advance", "Cancelled_Advance"),
                        ("is_scheduled", "Scheduled")]:
        a[flag] = (a["status"] == value).astype(int)

    # Revenue at risk: an unfilled no-show / same-day-cancel slot loses the fee.
    # Advance cancellations are assumed re-bookable, so carry no loss.
    a["consult_fee"] = a["doctor_id"].map(doctors.set_index("doctor_id")["consult_fee"])
    a["lost_revenue"] = np.where(a["is_no_show"] | a["is_cancelled_same_day"],
                                 a["consult_fee"], 0.0).round(2)
    a["sms_reminder_sent"] = a["sms_reminder_sent"].astype("Int64")
    return a


# ---------------------------------------------------------------------------
# Transform - billing
# ---------------------------------------------------------------------------
def clean_billing(raw: pd.DataFrame, appts: pd.DataFrame, raw_appt_ids: set,
                  audit: Audit) -> pd.DataFrame:
    n_raw = len(raw)
    billed, _ = parse_money(raw["billed_amount"])
    covered, _ = parse_money(raw["insurance_covered"])
    copay, _ = parse_money(raw["patient_copay"])
    pay_status, n_pay = map_canonical(raw["payment_status"], CANONICAL["payment"])
    b = pd.DataFrame({
        "bill_id": clean_text(raw["bill_id"]).str.upper(),
        "appointment_id": clean_text(raw["appointment_id"]).str.upper(),
        "billed_amount": billed, "insurance_covered": covered,
        "patient_copay": copay, "payment_status": pay_status,
    })
    audit.fix("billing_payment_status_standardised", n_pay)
    raw, b = dedupe(raw, b, "bill_id", audit, "billing")

    status = b["appointment_id"].map(appts.set_index("appointment_id")["status"])
    is_known_appt = b["appointment_id"].isin(raw_appt_ids)
    in_clean = status.notna()
    multi = in_clean & b["appointment_id"].duplicated(keep=False)
    checks = {
        "orphan_bill_unknown_appointment": ~is_known_appt,
        "parent_appointment_quarantined": is_known_appt & ~in_clean,
        "bill_for_non_billable_status": in_clean & ~status.isin(["Completed", "No-Show"]),
        "non_positive_billed_amount": is_known_appt & ~(b["billed_amount"] > 0),
        "negative_covered_or_copay": is_known_appt & ((b["insurance_covered"] < 0) | (b["patient_copay"] < 0)),
        "amounts_exceed_billed": is_known_appt & ((b["insurance_covered"] + b["patient_copay"])
        > b["billed_amount"] + MONEY_TOLERANCE),
        "unknown_payment_status": b["payment_status"].isna(),
        "multiple_bills_per_appointment": multi,
    }
    reasons = join_reasons(checks, b.index)
    audit.quarantine("billing", raw, "bill_id", reasons)
    quarantined_bill_appts = set(b.loc[reasons != "", "appointment_id"])
    b = b.loc[reasons == ""].copy()

    b["bill_type"] = np.where(status[b.index] == "Completed", "Visit", "No-Show Fee")
    b["insurance_denied_amount"] = (b["billed_amount"] - b["insurance_covered"]
                                    - b["patient_copay"]).clip(lower=0).round(2)
    b["written_off_amount"] = np.where(b["payment_status"] == "Written Off",
                                       b["billed_amount"], 0.0)
    b["is_pending"] = (b["payment_status"] == "Pending").astype(int)
    audit.table("billing", raw_rows=n_raw, final_rows=len(b))
    b.attrs["quarantined_bill_appts"] = quarantined_bill_appts
    return b.reset_index(drop=True)


def add_billing_flag(appts: pd.DataFrame, bills: pd.DataFrame) -> pd.DataFrame:
    """Reconcile appointments against billing (unbilled visits = leakage)."""
    a = appts.copy()
    billed_ids = set(bills["appointment_id"])
    bad_ids = bills.attrs["quarantined_bill_appts"]
    has_bill = a["appointment_id"].isin(billed_ids)
    bad_bill = a["appointment_id"].isin(bad_ids)
    a["billing_flag"] = np.select(
        [(a["status"] == "Completed") & has_bill,
         (a["status"] == "Completed") & bad_bill,
         a["status"] == "Completed",
         (a["status"] == "No-Show") & has_bill,
         a["status"] == "No-Show",
         a["status"] == "Scheduled"],
        ["Billed", "Billing Error (Quarantined)", "Unbilled",
         "No-Show Fee Billed", "No-Show Fee Not Billed", "Not Yet Billable"],
        "Not Billable")
    return a


# ---------------------------------------------------------------------------
# Star-schema builders
# ---------------------------------------------------------------------------
def build_dim_date(start: pd.Timestamp, end: pd.Timestamp, snapshot: pd.Timestamp,
                   appts: pd.DataFrame) -> pd.DataFrame:
    dates = pd.date_range(start.normalize(), end.normalize(), freq="D")
    holidays = USFederalHolidayCalendar().holidays(start=dates.min(), end=dates.max())
    open_days = set(appts.loc[appts["status"] != "Scheduled", "appointment_date"])
    future_open = (dates > snapshot) & (dates.dayofweek < 5) & ~dates.isin(holidays)
    return pd.DataFrame({
        "date_key": dates.strftime("%Y%m%d").astype(int),
        "full_date": dates.strftime("%Y-%m-%d"),
        "year": dates.year, "quarter": dates.quarter, "month": dates.month,
        "month_name": dates.strftime("%B"), "year_month": dates.strftime("%Y-%m"),
        "month_start_date": dates.to_period("M").start_time.strftime("%Y-%m-%d"),
        "week_of_year": dates.isocalendar().week.to_numpy().astype(int),
        "day_of_month": dates.day, "day_of_week_num": dates.dayofweek,
        "day_name": dates.strftime("%A"),
        "is_weekend": (dates.dayofweek >= 5).astype(int),
        "is_federal_holiday": dates.isin(holidays).astype(int),
        "is_clinic_open": (dates.isin(list(open_days)) | future_open).astype(int),
        "is_history": (dates <= snapshot).astype(int),
    })


def build_capacity(doctors: pd.DataFrame, clinics: pd.DataFrame, dim_date: pd.DataFrame,
                   appts: pd.DataFrame, snapshot: pd.Timestamp) -> pd.DataFrame:
    """Doctor x rostered-weekday capacity (utilisation denominator)."""
    hist_appts = appts.loc[appts["status"] != "Scheduled"]
    present = set(zip(hist_appts["doctor_id"], hist_appts["appointment_date"]))
    clinic_open = set(zip(hist_appts["clinic_id"], hist_appts["appointment_date"]))
    first_day = appts["appointment_date"].min()
    cal = dim_date.assign(full_date=pd.to_datetime(dim_date["full_date"]))
    cal = cal.loc[(cal["full_date"] >= first_day) & (cal["is_weekend"] == 0)]
    hours = clinics.set_index("clinic_id")["operating_hours_per_day"]

    frames = []
    for doc in doctors.itertuples(index=False):
        rostered = [WEEKDAYS.index(d) for d in doc.working_days.split("|")]
        days = cal.loc[cal["day_of_week_num"].isin(rostered)]
        dts = days["full_date"]
        is_future = (dts > snapshot).to_numpy()
        worked = np.array([(doc.doctor_id, d) in present for d in dts])
        c_open = np.array([(doc.clinic_id, d) in clinic_open for d in dts])
        fut_open = days["is_clinic_open"].to_numpy() == 1
        status = np.select([is_future & fut_open, is_future, worked, c_open],
                           ["Future", "Clinic Closed", "Worked", "Absent/Leave"],
                           "Clinic Closed")
        avail = np.isin(status, ["Worked", "Future"])
        frames.append(pd.DataFrame({
            "doctor_id": doc.doctor_id, "clinic_id": doc.clinic_id,
            "date_key": days["date_key"].to_numpy(), "day_status": status,
            "available_slots": np.where(avail, doc.daily_slot_capacity, 0),
            "available_hours": np.where(avail, float(hours[doc.clinic_id]), 0.0),
        }))
    return pd.concat(frames, ignore_index=True)


def anonymise_patients(patients: pd.DataFrame, appts: pd.DataFrame,
                       snapshot: pd.Timestamp, salt: str,
                       audit: Audit) -> pd.DataFrame:
    """Salted hash IDs, DOB -> age bands, impute distance by home clinic."""
    p = patients.copy()
    home = (appts.groupby("patient_id")["clinic_id"]
            .agg(lambda s: s.value_counts().index[0]))
    p["home_clinic_id"] = p["patient_id"].map(home)
    missing = p["distance_km"].isna()
    clinic_median = p.groupby("home_clinic_id")["distance_km"].transform("median")
    p["distance_km"] = p["distance_km"].fillna(clinic_median).fillna(p["distance_km"].median())
    p["is_distance_imputed"] = missing.astype(int)
    audit.impute("patient_distance_imputed_home_clinic_median", missing.sum())

    p["patient_hash"] = p["patient_id"].map(
        lambda pid: hashlib.sha256(f"{salt}|{pid}".encode()).hexdigest()[:16])
    p["age_at_snapshot"] = years_between(p["dob"], snapshot)
    p["age_group"] = band(p["age_at_snapshot"], AGE_BUCKETS)
    p["distance_band"] = distance_band(p["distance_km"])
    return p


def assemble_star(clinics, doctors, patients, appts, bills, capacity, dim_date):
    """Attach surrogate keys and select final columns per DDL."""
    clinics = clinics.copy()
    clinics.insert(0, "clinic_key", range(1, len(clinics) + 1))
    clinics["doctor_count"] = clinics["clinic_id"].map(
        doctors["clinic_id"].value_counts()).fillna(0).astype(int)
    ck = clinics.set_index("clinic_id")["clinic_key"]

    doctors = doctors.copy()
    doctors.insert(0, "doctor_key", range(1, len(doctors) + 1))
    doctors["clinic_key"] = doctors["clinic_id"].map(ck)
    dk = doctors.set_index("doctor_id")["doctor_key"]

    patients = patients.sort_values("patient_id").reset_index(drop=True)
    patients.insert(0, "patient_key", range(1, len(patients) + 1))
    patients["home_clinic_key"] = patients["home_clinic_id"].map(ck).astype("Int64")
    pk = patients.set_index("patient_id")["patient_key"]

    appts = appts.copy()
    appts.insert(0, "appointment_key", range(1, len(appts) + 1))
    appts["patient_key"] = appts["patient_id"].map(pk)
    appts["doctor_key"] = appts["doctor_id"].map(dk)
    appts["clinic_key"] = appts["clinic_id"].map(ck)
    appts["appointment_date_key"] = appts["appointment_date"].dt.strftime("%Y%m%d").astype(int)
    appts["booking_date_key"] = appts["booking_timestamp"].dt.strftime("%Y%m%d").astype(int)
    appts["booking_timestamp"] = appts["booking_timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")
    appts["appointment_datetime"] = appts["appointment_datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    ak = appts.set_index("appointment_id")

    bills = bills.copy()
    bills.insert(0, "bill_key", range(1, len(bills) + 1))
    for col in ["appointment_key", "patient_key", "doctor_key", "clinic_key"]:
        bills[col] = bills["appointment_id"].map(ak[col])
    bills["service_date_key"] = bills["appointment_id"].map(ak["appointment_date_key"])

    capacity = capacity.copy()
    capacity["doctor_key"] = capacity["doctor_id"].map(dk)
    capacity["clinic_key"] = capacity["clinic_id"].map(ck)

    patients["registration_date"] = patients["registration_date"].dt.strftime("%Y-%m-%d")

    cols = {
        "dim_date": list(dim_date.columns),
        "dim_clinics": ["clinic_key", "clinic_id", "clinic_name", "city",
                        "operating_hours_per_day", "exam_rooms", "doctor_count"],
        "dim_doctors": ["doctor_key", "doctor_id", "doctor_name", "specialty",
                        "clinic_key", "hourly_cost", "consult_fee",
                        "daily_slot_capacity", "working_days",
                        "working_days_per_week", "avg_slot_minutes", "cost_per_slot"],
        "dim_patients": ["patient_key", "patient_hash", "gender", "age_at_snapshot",
                         "age_group", "insurance_type", "registration_date",
                         "distance_km", "distance_band", "is_distance_imputed",
                         "sms_opt_in", "home_clinic_key"],
        "fact_appointments": [
            "appointment_key", "appointment_id", "patient_key", "doctor_key",
            "clinic_key", "appointment_date_key", "booking_date_key",
            "booking_timestamp", "appointment_datetime", "slot_start_time",
            "appointment_type", "booking_channel", "is_channel_missing",
            "sms_reminder_sent", "sms_reminder_status", "is_sms_rule_imputed",
            "booking_lead_days", "lead_time_bucket", "lead_time_bucket_order",
            "day_of_week", "day_of_week_num", "slot_hour", "time_of_day_bucket",
            "patient_age_at_appt", "age_group_at_appt", "is_new_patient",
            "status", "is_completed", "is_no_show", "is_cancelled_same_day",
            "is_cancelled_advance", "is_scheduled", "consult_fee",
            "lost_revenue", "billing_flag"],
        "fact_billing": [
            "bill_key", "bill_id", "appointment_key", "patient_key", "doctor_key",
            "clinic_key", "service_date_key", "bill_type", "billed_amount",
            "insurance_covered", "patient_copay", "insurance_denied_amount",
            "payment_status", "written_off_amount", "is_pending"],
        "fact_provider_capacity": ["doctor_key", "date_key", "clinic_key",
                                   "day_status", "available_slots", "available_hours"],
    }
    frames = {"dim_date": dim_date, "dim_clinics": clinics, "dim_doctors": doctors,
              "dim_patients": patients, "fact_appointments": appts,
              "fact_billing": bills, "fact_provider_capacity": capacity}
    return {name: frames[name][c].reset_index(drop=True) for name, c in cols.items()}


# ---------------------------------------------------------------------------
# Load & verify
# ---------------------------------------------------------------------------
LOAD_ORDER = ["dim_date", "dim_clinics", "dim_doctors", "dim_patients",
              "fact_appointments", "fact_billing", "fact_provider_capacity"]


def load_sqlite(star: dict[str, pd.DataFrame], audit: Audit) -> None:
    if DB_PATH.exists():
        DB_PATH.unlink()
    with sqlite3.connect(DB_PATH) as con:
        con.executescript(DDL_PATH.read_text())
        con.execute("PRAGMA foreign_keys = ON;")
        for name in LOAD_ORDER:
            star[name].to_sql(name, con, if_exists="append", index=False, chunksize=5_000)
        if VIEWS_PATH.exists():
            con.executescript(VIEWS_PATH.read_text())
        con.commit()
        fk_violations = con.execute("PRAGMA foreign_key_check;").fetchall()
        integrity = con.execute("PRAGMA integrity_check;").fetchone()[0]
        db_counts = {n: con.execute(f"SELECT COUNT(*) FROM {n}").fetchone()[0]
                     for n in LOAD_ORDER}
        con.execute("ANALYZE;")
    mismatched = {n: (len(star[n]), db_counts[n]) for n in LOAD_ORDER
                  if len(star[n]) != db_counts[n]}
    audit.integrity.update({
        "sqlite_integrity_check": integrity,
        "foreign_key_violations": len(fk_violations),
        "row_count_mismatches_df_vs_db": len(mismatched),
        "db_row_counts": db_counts,
    })
    if fk_violations or mismatched or integrity != "ok":
        raise RuntimeError(f"Load verification failed: fk={fk_violations[:5]} "
                           f"mismatch={mismatched} integrity={integrity}")
    log.info("Loaded %s (integrity=%s, FK violations=0)", DB_PATH.name, integrity)


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------
def reconcile_with_manifest(audit: Audit) -> dict | None:
    """Compare what the ETL detected with what the generator injected."""
    path = RAW_DIR / "_generation_manifest.json"
    if not path.exists():
        return None
    injected = json.loads(path.read_text())["injected_issues"]
    q = audit.quarantine_reasons
    pairs = {
        "patient_rows_duplicated": audit.tables["patients"]["exact_duplicates_removed"],
        "patient_distance_nulls":
            audit.imputations.get("patient_distance_imputed_home_clinic_median", 0),
        "appointment_rows_duplicated":
            audit.tables["appointments"]["exact_duplicates_removed"]
            + audit.tables["appointments"]["normalised_duplicates_removed"],
        "appointment_booking_after_appt_anomalies":
            q.get("appointments:booking_after_appointment", 0),
        "appointment_slot_time_12h_format": audit.fixes.get("appointment_slot_time_12h_converted", 0),
        "appointment_doctor_id_malformed": audit.fixes.get("appointment_doctor_id_repaired", 0),
        "billing_rows_duplicated":
            audit.tables["billing"]["exact_duplicates_removed"]
            + audit.tables["billing"]["normalised_duplicates_removed"],
        "billing_orphan_rows": q.get("billing:orphan_bill_unknown_appointment", 0),
        "billing_nonpositive_amount_on_completed": q.get("billing:non_positive_billed_amount", 0),
    }
    return {k: {"injected": injected.get(k), "detected": int(v),
                "match": injected.get(k) == int(v)} for k, v in pairs.items()}


def write_reports(audit: Audit, star: dict, recon: dict | None,
                  snapshot: pd.Timestamp) -> None:
    fa = star["fact_appointments"]
    hist = fa.loc[fa["is_scheduled"] == 0]
    headline = {
        "historical_appointments": int(len(hist)),
        "scheduled_future_appointments": int(fa["is_scheduled"].sum()),
        "no_show_rate_all_scheduled": round(float(hist["is_no_show"].mean()), 4),
        "same_day_cancel_rate": round(float(hist["is_cancelled_same_day"].mean()), 4),
        "lost_revenue_total": round(float(hist["lost_revenue"].sum()), 2),
        "billing_flag_counts": fa["billing_flag"].value_counts().to_dict(),
    }
    report = {
        "snapshot_date": str(snapshot.date()),
        "tables": audit.tables, "standardisation_fixes": audit.fixes,
        "imputations": audit.imputations,
        "quarantine_reason_counts": audit.quarantine_reasons,
        "load_verification": audit.integrity,
        "post_load_headline": headline,
        "manifest_reconciliation": recon,
    }
    (PROCESSED_DIR / "dq_audit_report.json").write_text(json.dumps(report, indent=2, default=str))

    md = ["# Data Quality Audit Report", "",
          f"Snapshot date: **{snapshot.date()}**  |  Generated by `02_etl_clean_and_load.py`", "",
          "## Row counts", "",
          "| Table | Raw rows | Exact dups | Normalised dups | Conflicting dups | Final rows | Retained |",
          "|---|---:|---:|---:|---:|---:|---:|"]
    for t, m in audit.tables.items():
        md.append(f"| {t} | {m.get('raw_rows', 0):,} | {m.get('exact_duplicates_removed', 0):,} | "
                  f"{m.get('normalised_duplicates_removed', 0):,} | "
                  f"{m.get('conflicting_duplicates_quarantined', 0):,} | {m.get('final_rows', 0):,} | "
                  f"{m.get('final_rows', 0) / max(m.get('raw_rows', 1), 1):.1%} |")
    for title, d in [("Quarantined records (by reason)", audit.quarantine_reasons),
                     ("Standardisation fixes", audit.fixes),
                     ("Imputations / null handling", audit.imputations)]:
        md += ["", f"## {title}", "", "| Item | Count |", "|---|---:|"]
        md += [f"| `{k}` | {v:,} |" for k, v in d.items()] or ["| (none) | 0 |"]
    md += ["", "## Load verification", "",
           f"- SQLite integrity check: **{audit.integrity['sqlite_integrity_check']}**",
           f"- Foreign-key violations: **{audit.integrity['foreign_key_violations']}**",
           f"- DataFrame vs DB row-count mismatches: "
           f"**{audit.integrity['row_count_mismatches_df_vs_db']}**", "",
           "| Table | Rows in DB |", "|---|---:|"]
    md += [f"| {k} | {v:,} |" for k, v in audit.integrity["db_row_counts"].items()]
    if recon:
        md += ["", "## Reconciliation vs. generator manifest", "",
               "| Injected issue | Injected | Detected | Match |", "|---|---:|---:|:---:|"]
        md += [f"| `{k}` | {v['injected']:,} | {v['detected']:,} | {'✅' if v['match'] else '❌'} |"
               for k, v in recon.items()]
    (PROCESSED_DIR / "dq_audit_report.md").write_text("\n".join(md) + "\n")


def print_console_summary(audit: Audit, recon: dict | None, star: dict) -> None:
    line = "=" * 78
    print(f"\n{line}\nDATA QUALITY AUDIT REPORT\n{line}")
    print(f"{'table':<14}{'raw':>9}{'exact dup':>11}{'norm dup':>10}{'final':>9}{'kept':>8}")
    for t, m in audit.tables.items():
        print(f"{t:<14}{m.get('raw_rows', 0):>9,}{m.get('exact_duplicates_removed', 0):>11,}"
              f"{m.get('normalised_duplicates_removed', 0):>10,}{m.get('final_rows', 0):>9,}"
              f"{m.get('final_rows', 0) / max(m.get('raw_rows', 1), 1):>8.1%}")
    for title, d in [("QUARANTINED (by reason)", audit.quarantine_reasons),
                     ("STANDARDISATION FIXES", audit.fixes),
                     ("IMPUTATIONS / NULL HANDLING", audit.imputations)]:
        print(f"\n{title}")
        for k, v in d.items():
            print(f"  {k:<58}{v:>9,}")
    if recon:
        print("\nRECONCILIATION vs GENERATOR MANIFEST")
        for k, v in recon.items():
            print(f"  {k:<48}{v['injected']:>8,}{v['detected']:>8,}  "
                  f"{'OK' if v['match'] else 'MISMATCH'}")
    print("\nSTAR SCHEMA LOADED")
    for k, v in audit.integrity["db_row_counts"].items():
        print(f"  {k:<26}{v:>9,}")
    fa = star["fact_appointments"]
    hist = fa.loc[fa["is_scheduled"] == 0]
    print(f"\nPOST-LOAD HEADLINE (historical, n={len(hist):,})")
    print(f"  No-show rate (all scheduled)      {hist['is_no_show'].mean():.1%}")
    print(f"  Same-day cancellation rate        {hist['is_cancelled_same_day'].mean():.1%}")
    print(f"  Lost revenue (no-show + same-day) ${hist['lost_revenue'].sum():,.0f}")
    print("  Billing reconciliation:")
    for k, v in fa["billing_flag"].value_counts().items():
        print(f"    {k:<32}{v:>8,}")
    print(f"\nOutputs written to {PROCESSED_DIR}")


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Clean raw data and load the star schema.")
    parser.add_argument("--snapshot-date", default=DEFAULT_SNAPSHOT,
                        help="Source extract date; appointments after it must be 'Scheduled'.")
    return parser.parse_args()


def main() -> None:
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[logging.StreamHandler(),
                  logging.FileHandler(PROCESSED_DIR / "etl_run.log", mode="w")])
    args = parse_args()
    snapshot = pd.Timestamp(args.snapshot_date)
    salt = os.environ.get("CLINIC_HASH_SALT")
    if not salt:
        log.warning("CLINIC_HASH_SALT not set - using development salt.")
        salt = DEV_SALT
    audit = Audit()

    raw = extract()
    log.info("Transforming dimensions")
    clinics = clean_clinics(raw["clinics"], audit)
    doctors = clean_doctors(raw["doctors"], clinics, audit)
    patients = clean_patients(raw["patients"], snapshot, audit)

    log.info("Transforming appointments")
    appts = clean_appointments(raw["appointments"], patients, doctors, snapshot, audit)
    appts = engineer_appointment_features(appts, patients, doctors, audit)

    log.info("Transforming billing")
    raw_appt_ids = set(clean_text(raw["appointments"]["appointment_id"]).str.upper())
    bills = clean_billing(raw["billing"], appts, raw_appt_ids, audit)
    appts = add_billing_flag(appts, bills)

    log.info("Building star schema")
    patients = anonymise_patients(patients, appts, snapshot, salt, audit)
    dim_date = build_dim_date(appts["booking_timestamp"].min(),
                              appts["appointment_date"].max(), snapshot, appts)
    capacity = build_capacity(doctors, clinics, dim_date, appts, snapshot)
    star = assemble_star(clinics, doctors, patients, appts, bills, capacity, dim_date)

    log.info("Loading SQLite")
    load_sqlite(star, audit)
    for name, df in star.items():
        df.to_csv(PROCESSED_DIR / f"{name}.csv", index=False)
    quarantine = (pd.concat(audit.quarantine_frames, ignore_index=True)
                  if audit.quarantine_frames else
                  pd.DataFrame(columns=["source_table", "record_id", "reasons", "raw_record"]))
    quarantine.to_csv(PROCESSED_DIR / "quarantine_records.csv", index=False)
    log.info("Quarantined %s records -> quarantine_records.csv", f"{len(quarantine):,}")

    recon = reconcile_with_manifest(audit)
    write_reports(audit, star, recon, snapshot)
    print_console_summary(audit, recon, star)


if __name__ == "__main__":
    main()
